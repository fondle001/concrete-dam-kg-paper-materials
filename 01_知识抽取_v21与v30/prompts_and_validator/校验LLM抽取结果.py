from __future__ import annotations

import argparse
import copy
import json
import re
from pathlib import Path
from typing import Any


SCHEMA_VERSION = "dam-safety-agent-schema/2.0.0"
CLAIM_TYPES = {
    "defect_fact", "monitoring_anomaly", "safety_state", "treatment_record",
    "inspection_record", "operation_condition", "risk_hypothesis", "engineering_fact", "unknown",
}
EVENT_TYPES = {"DefectEvent", "SafetyState", "InspectionEvent", "TreatmentEvent", "MonitoringAnomaly", "Hypothesis"}
ALLOWED_RELATIONS = {
    "REFERS_TO_STATION", "ASSERTS_DEFECT", "ASSERTS_STATE", "ASSERTS_ANOMALY",
    "ASSERTS_TREATMENT", "INSTANCE_OF", "LOCATED_AT", "DETECTED_IN", "TREATS",
}
SOURCE_QUALITIES = {"usable", "mixed", "ocr_noise", "parse_error", "no_text"}
CERTAINTIES = {"certain", "probable", "possible", "uncertain", "unknown"}
EPISTEMIC_STATUSES = {"observed", "reported", "inferred", "hypothetical", "unknown"}
ENTITY_TYPES = {
    "HydropowerStation", "EngineeringAsset", "StructureUnit", "MonitoringPoint", "DefectType", "MonitoringAnomalyType",
    "MonitoringIndicator", "OperationCondition", "TreatmentType", "Organization", "Unknown",
}
LINK_STATUSES = {"linked", "candidate", "new", "ambiguous", "unresolved"}
EVIDENCE_LEVELS = {"R1_text_direct"}
INVALID_SOURCE = re.compile(r"解析错误|OCR未识别到文本|OCR识别错误|File is not a zip file", re.I)
ACTION_STATUSES = {"not_applicable", "recommended", "planned", "in_progress", "completed", "cancelled", "unknown"}
IMPLEMENTATION_EVIDENCE = re.compile(
    r"已\s*(?:经\s*)?(?:基本\s*)?(?:完成|实施|开展|进行|进了|处理|处置|修复|加固|封堵|更换|落实|封闭|作必要|投入|搬迁|如前述)|"
    r"(?:正在|处于).{0,8}(?:实施|开展|进行|处理|处置|修复|加固|封堵|更换)|"
    r"(?:完成|实施|开展|进行|处理|处置|修复|加固|封堵|更换)(?:了|过|后|完毕|完成)|"
    r"(?:自\s*\d{4}年.{0,8}进行|进行了|进行过|采取|布设|设置了|增设|重新安装|堵住|基本堵住|更换各类|完成.{0,12}迁建|"
    r"远程维护|现场维护|内设排水孔排水).{0,24}(?:处理|灌浆|封堵|加固|修补|维护|更换|迁建|测压管|渗漏|初值|帷幕|排水孔|搬迁|设备|台站)?"
)
ENDPOINT_RULES = {
    "REFERS_TO_STATION": ({"AtomicClaim"}, {"HydropowerStation"}),
    "ASSERTS_DEFECT": ({"AtomicClaim"}, {"DefectEvent"}),
    "ASSERTS_STATE": ({"AtomicClaim"}, {"SafetyState"}),
    "ASSERTS_ANOMALY": ({"AtomicClaim"}, {"MonitoringAnomaly"}),
    "ASSERTS_TREATMENT": ({"AtomicClaim"}, {"TreatmentEvent"}),
    "INSTANCE_OF": ({"DefectEvent", "MonitoringAnomaly"}, {"DefectType", "MonitoringAnomalyType"}),
    "LOCATED_AT": ({"DefectEvent", "InspectionEvent", "TreatmentEvent", "MonitoringAnomaly"}, {"StructureUnit"}),
    "DETECTED_IN": ({"DefectEvent"}, {"InspectionEvent"}),
    "TREATS": ({"TreatmentEvent"}, {"DefectEvent"}),
}
OBJECT_ERROR = re.compile(r"^(claims|entity_mentions|event_candidates|relation_candidates|new_term_candidates)\[(\d+)\]")


def repair_unique_spans(payload: dict[str, Any], source_text: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """按原文完全匹配机械修复字符区间；不改写文本和语义。"""
    if not isinstance(payload, dict):
        return payload, []
    repaired = copy.deepcopy(payload)
    repairs: list[dict[str, Any]] = []
    for collection, id_field in [("claims", "local_id"), ("entity_mentions", "mention_id")]:
        for item in repaired.get(collection) or []:
            if not isinstance(item, dict) or not isinstance(item.get("text"), str) or not item["text"]:
                continue
            span = item.get("span")
            current_ok = (
                isinstance(span, dict)
                and isinstance(span.get("start"), int)
                and isinstance(span.get("end"), int)
                and 0 <= span["start"] < span["end"] <= len(source_text)
                and source_text[span["start"]:span["end"]] == item["text"]
            )
            if current_ok:
                continue
            starts: list[int] = []
            offset = 0
            while True:
                found = source_text.find(item["text"], offset)
                if found < 0:
                    break
                starts.append(found)
                offset = found + 1
            method = ""
            selected_start: int | None = None
            if len(starts) == 1:
                selected_start = starts[0]
                method = "unique_exact_match"
            elif starts and isinstance(span, dict) and isinstance(span.get("start"), int):
                distances = sorted((abs(candidate - span["start"]), candidate) for candidate in starts)
                if distances[0][0] <= 24 and (len(distances) == 1 or distances[0][0] < distances[1][0]):
                    selected_start = distances[0][1]
                    method = "nearest_exact_match"
            if selected_start is not None:
                old_span = item.get("span")
                item["span"] = {"start": selected_start, "end": selected_start + len(item["text"])}
                repairs.append({
                    "collection": collection,
                    "id": item.get(id_field),
                    "old_span": old_span,
                    "new_span": item["span"],
                    "method": method,
                    "exact_match_count": len(starts),
                })
    return repaired, repairs


def repair_local_ids(payload: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """在局部对象ID全局无歧义时，按集合顺序规范成 c/m/e/r 编号并同步引用。"""
    if not isinstance(payload, dict):
        return payload, []
    repaired = copy.deepcopy(payload)
    object_specs = [("claims", "local_id", "c"), ("entity_mentions", "mention_id", "m"), ("event_candidates", "local_id", "e")]
    old_ids: list[str] = []
    for collection, field, _prefix in object_specs:
        items = repaired.get(collection)
        if not isinstance(items, list):
            return repaired, []
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get(field), str) or not item[field]:
                return repaired, []
            old_ids.append(item[field])
    if len(old_ids) != len(set(old_ids)):
        return repaired, []

    id_map: dict[str, str] = {}
    changes: list[dict[str, Any]] = []
    for collection, field, prefix in object_specs:
        for index, item in enumerate(repaired.get(collection) or [], start=1):
            old_id = item[field]
            new_id = f"{prefix}{index}"
            id_map[old_id] = new_id
            item[field] = new_id
            if old_id != new_id:
                changes.append({"collection": collection, "old_id": old_id, "new_id": new_id, "method": "canonical_local_id"})

    for event in repaired.get("event_candidates") or []:
        event["claim_ids"] = [id_map.get(value, value) for value in event.get("claim_ids") or []]
        event["mention_ids"] = [id_map.get(value, value) for value in event.get("mention_ids") or []]
    for relation in repaired.get("relation_candidates") or []:
        relation["source_ref"] = id_map.get(relation.get("source_ref"), relation.get("source_ref"))
        relation["target_ref"] = id_map.get(relation.get("target_ref"), relation.get("target_ref"))
        relation["evidence_claim_ids"] = [id_map.get(value, value) for value in relation.get("evidence_claim_ids") or []]
    for term in repaired.get("new_term_candidates") or []:
        term["evidence_claim_ids"] = [id_map.get(value, value) for value in term.get("evidence_claim_ids") or []]
    for index, relation in enumerate(repaired.get("relation_candidates") or [], start=1):
        old_id = relation.get("local_id")
        new_id = f"r{index}"
        relation["local_id"] = new_id
        if old_id != new_id:
            changes.append({"collection": "relation_candidates", "old_id": old_id, "new_id": new_id, "method": "canonical_local_id"})
    return repaired, changes


def repair_reversed_relation_endpoints(payload: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """仅在端点类型恰好完全反向时交换端点，不改变关系类型和事实含义。"""
    if not isinstance(payload, dict):
        return payload, []
    repaired = copy.deepcopy(payload)
    claim_ids = {item.get("local_id") for item in repaired.get("claims") or [] if isinstance(item, dict)}
    mention_types = {item.get("mention_id"): item.get("entity_type") for item in repaired.get("entity_mentions") or [] if isinstance(item, dict)}
    event_types = {item.get("local_id"): item.get("event_type") for item in repaired.get("event_candidates") or [] if isinstance(item, dict)}

    def ref_type(ref: Any) -> Any:
        return "AtomicClaim" if ref in claim_ids else event_types.get(ref) or mention_types.get(ref)

    changes: list[dict[str, Any]] = []
    for relation in repaired.get("relation_candidates") or []:
        if not isinstance(relation, dict):
            continue
        allowed = ENDPOINT_RULES.get(str(relation.get("relation_type")))
        if not allowed:
            continue
        source_ref, target_ref = relation.get("source_ref"), relation.get("target_ref")
        source_type, target_type = ref_type(source_ref), ref_type(target_ref)
        forward_ok = source_type in allowed[0] and target_type in allowed[1]
        reverse_ok = target_type in allowed[0] and source_type in allowed[1]
        if not forward_ok and reverse_ok:
            relation["source_ref"], relation["target_ref"] = target_ref, source_ref
            changes.append({
                "collection": "relation_candidates",
                "id": relation.get("local_id"),
                "old_source_ref": source_ref,
                "old_target_ref": target_ref,
                "new_source_ref": target_ref,
                "new_target_ref": source_ref,
                "method": "reverse_exact_endpoint_types",
            })
    return repaired, changes


def quarantine_invalid_objects(
    payload: dict[str, Any],
    source_text: str | None = None,
    expected_run_id: str | None = None,
    expected_segment_id: str | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    """保留可独立验证的对象，只隔离明确报错对象及其依赖；不猜改类型或事实。"""
    if not isinstance(payload, dict):
        return payload, [], ["JSON根值必须是对象"]
    current = copy.deepcopy(payload)
    quarantined: list[dict[str, Any]] = []

    def quarantine(collection: str, item: Any, reasons: list[str], method: str) -> None:
        id_field = "mention_id" if collection == "entity_mentions" else "local_id"
        quarantined.append({
            "collection": collection,
            "object_id": item.get(id_field) if isinstance(item, dict) else None,
            "method": method,
            "reasons": reasons,
            "object": item,
        })

    for _round in range(12):
        errors = validate(current, source_text, expected_run_id, expected_segment_id)
        if not errors:
            return current, quarantined, []
        targets: dict[str, dict[int, list[str]]] = {}
        for error in errors:
            match = OBJECT_ERROR.match(error)
            if match:
                targets.setdefault(match.group(1), {}).setdefault(int(match.group(2)), []).append(error)
        if not targets:
            return current, quarantined, errors

        removed_claim_ids: set[str] = set()
        removed_mention_ids: set[str] = set()
        removed_event_ids: set[str] = set()
        for collection, indexed_reasons in targets.items():
            items = current.get(collection)
            if not isinstance(items, list):
                continue
            for index in sorted(indexed_reasons, reverse=True):
                if index >= len(items):
                    continue
                item = items.pop(index)
                quarantine(collection, item, indexed_reasons[index], "object_validation_error")
                if isinstance(item, dict):
                    if collection == "claims":
                        removed_claim_ids.add(str(item.get("local_id") or ""))
                    elif collection == "entity_mentions":
                        removed_mention_ids.add(str(item.get("mention_id") or ""))
                    elif collection == "event_candidates":
                        removed_event_ids.add(str(item.get("local_id") or ""))

        if removed_claim_ids:
            kept_events = []
            for event in current.get("event_candidates") or []:
                if removed_claim_ids & set(event.get("claim_ids") or []):
                    quarantine("event_candidates", event, ["支持主张已被隔离"], "dependency_quarantine")
                    removed_event_ids.add(str(event.get("local_id") or ""))
                else:
                    kept_events.append(event)
            current["event_candidates"] = kept_events

        if removed_mention_ids:
            for event in current.get("event_candidates") or []:
                event["mention_ids"] = [value for value in event.get("mention_ids") or [] if value not in removed_mention_ids]

        valid_claim_ids = {item.get("local_id") for item in current.get("claims") or [] if isinstance(item, dict)}
        valid_mention_ids = {item.get("mention_id") for item in current.get("entity_mentions") or [] if isinstance(item, dict)}
        valid_event_ids = {item.get("local_id") for item in current.get("event_candidates") or [] if isinstance(item, dict)}
        valid_refs = valid_claim_ids | valid_mention_ids | valid_event_ids

        kept_relations = []
        for relation in current.get("relation_candidates") or []:
            evidence_ids = relation.get("evidence_claim_ids") or []
            dependency_broken = (
                relation.get("source_ref") not in valid_refs
                or relation.get("target_ref") not in valid_refs
                or not evidence_ids
                or any(value not in valid_claim_ids for value in evidence_ids)
                or relation.get("source_ref") in removed_event_ids
                or relation.get("target_ref") in removed_event_ids
            )
            if dependency_broken:
                quarantine("relation_candidates", relation, ["引用对象或证据已被隔离"], "dependency_quarantine")
            else:
                kept_relations.append(relation)
        current["relation_candidates"] = kept_relations

        kept_terms = []
        for term in current.get("new_term_candidates") or []:
            evidence_ids = term.get("evidence_claim_ids") or []
            if not evidence_ids or any(value not in valid_claim_ids for value in evidence_ids):
                quarantine("new_term_candidates", term, ["术语证据主张已被隔离"], "dependency_quarantine")
            else:
                kept_terms.append(term)
        current["new_term_candidates"] = kept_terms

    return current, quarantined, validate(current, source_text, expected_run_id, expected_segment_id)


def _ids(items: list[dict[str, Any]], field: str) -> list[str]:
    return [str(item.get(field) or "") for item in items if isinstance(item, dict)]


def validate(
    payload: dict[str, Any],
    source_text: str | None = None,
    expected_run_id: str | None = None,
    expected_segment_id: str | None = None,
) -> list[str]:
    errors: list[str] = []
    if not isinstance(payload, dict):
        return ["JSON根值必须是对象"]
    required_root = {
        "schema_version", "run_id", "segment_id", "source_quality", "claims", "entity_mentions",
        "event_candidates", "relation_candidates", "new_term_candidates", "warnings",
    }
    missing = required_root - payload.keys()
    if missing:
        errors.append(f"根对象缺少字段: {', '.join(sorted(missing))}")
        return errors
    if payload.get("schema_version") != SCHEMA_VERSION:
        errors.append("模式版本不匹配")
    if expected_run_id is not None and payload.get("run_id") != expected_run_id:
        errors.append("run_id 与本次请求不一致")
    if expected_segment_id is not None and payload.get("segment_id") != expected_segment_id:
        errors.append("segment_id 与本次请求不一致")
    if payload.get("source_quality") not in SOURCE_QUALITIES:
        errors.append("source_quality 非法")
    extra_root = set(payload) - required_root
    if extra_root:
        errors.append(f"根对象包含未定义字段: {', '.join(sorted(extra_root))}")
    for key in ["claims", "entity_mentions", "event_candidates", "relation_candidates", "new_term_candidates", "warnings"]:
        if not isinstance(payload.get(key), list):
            errors.append(f"{key} 必须是数组")
    if errors:
        return errors

    claim_ids = _ids(payload["claims"], "local_id")
    mention_ids = _ids(payload["entity_mentions"], "mention_id")
    event_ids = _ids(payload["event_candidates"], "local_id")
    all_refs = set(claim_ids + mention_ids + event_ids)
    if len(claim_ids) != len(set(claim_ids)):
        errors.append("claim local_id 重复")
    if len(mention_ids) != len(set(mention_ids)):
        errors.append("mention_id 重复")
    if len(event_ids) != len(set(event_ids)):
        errors.append("event local_id 重复")
    if len(claim_ids + mention_ids + event_ids) != len(all_refs):
        errors.append("claims、entity_mentions、event_candidates 的局部ID不得跨集合重复")

    for index, claim in enumerate(payload["claims"]):
        prefix = f"claims[{index}]"
        if not isinstance(claim, dict):
            errors.append(f"{prefix} 必须是对象")
            continue
        if not re.fullmatch(r"c\d+", str(claim.get("local_id") or "")):
            errors.append(f"{prefix}.local_id 格式错误")
        if claim.get("claim_type") not in CLAIM_TYPES:
            errors.append(f"{prefix}.claim_type 非法")
        if claim.get("polarity") not in {"positive", "negative"}:
            errors.append(f"{prefix}.polarity 必须是 positive 或 negative")
        if claim.get("certainty") not in {"certain", "probable", "possible", "uncertain", "unknown"}:
            errors.append(f"{prefix}.certainty 非法")
        if claim.get("epistemic_status") not in EPISTEMIC_STATUSES:
            errors.append(f"{prefix}.epistemic_status 非法")
        if not isinstance(claim.get("time_expressions"), list):
            errors.append(f"{prefix}.time_expressions 必须是数组")
        confidence = claim.get("confidence")
        if not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            errors.append(f"{prefix}.confidence 必须在0到1之间")
        span = claim.get("span") or {}
        if not isinstance(span, dict):
            errors.append(f"{prefix}.span 必须是包含start/end的对象")
            continue
        start, end = span.get("start"), span.get("end")
        if not isinstance(start, int) or not isinstance(end, int) or start < 0 or end <= start:
            errors.append(f"{prefix}.span 无效")
        elif source_text is not None:
            if end > len(source_text) or source_text[start:end] != claim.get("text"):
                errors.append(f"{prefix} 文本与原文字符区间不一致")

    for index, mention in enumerate(payload["entity_mentions"]):
        prefix = f"entity_mentions[{index}]"
        if not isinstance(mention, dict):
            errors.append(f"{prefix} 必须是对象")
            continue
        if not re.fullmatch(r"m\d+", str(mention.get("mention_id") or "")):
            errors.append(f"{prefix}.mention_id 格式错误")
        if mention.get("entity_type") not in ENTITY_TYPES:
            errors.append(f"{prefix}.entity_type 非法")
        if mention.get("link_status") not in LINK_STATUSES:
            errors.append(f"{prefix}.link_status 非法")
        if mention.get("link_status") == "linked" and not mention.get("canonical_id"):
            errors.append(f"{prefix} 已链接但缺canonical_id")
        confidence = mention.get("confidence")
        if not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            errors.append(f"{prefix}.confidence 必须在0到1之间")
        span = mention.get("span") or {}
        if not isinstance(span, dict):
            errors.append(f"{prefix}.span 必须是包含start/end的对象")
            continue
        start, end = span.get("start"), span.get("end")
        if not isinstance(start, int) or not isinstance(end, int) or start < 0 or end <= start:
            errors.append(f"{prefix}.span 无效")
        elif source_text is not None:
            if end > len(source_text) or source_text[start:end] != mention.get("text"):
                errors.append(f"{prefix} 文本与原文字符区间不一致")

    claims_by_id = {item.get("local_id"): item for item in payload["claims"] if isinstance(item, dict)}
    mentions_by_id = {item.get("mention_id"): item for item in payload["entity_mentions"] if isinstance(item, dict)}
    mention_types = {item.get("mention_id"): item.get("entity_type") for item in payload["entity_mentions"] if isinstance(item, dict)}
    event_types = {item.get("local_id"): item.get("event_type") for item in payload["event_candidates"] if isinstance(item, dict)}
    events_by_id = {item.get("local_id"): item for item in payload["event_candidates"] if isinstance(item, dict)}
    for index, event in enumerate(payload["event_candidates"]):
        prefix = f"event_candidates[{index}]"
        if not isinstance(event, dict):
            errors.append(f"{prefix} 必须是对象")
            continue
        if event.get("event_type") not in EVENT_TYPES:
            errors.append(f"{prefix}.event_type 非法")
        if not re.fullmatch(r"e\d+", str(event.get("local_id") or "")):
            errors.append(f"{prefix}.local_id 格式错误")
        if event.get("assertion_status") != "candidate":
            errors.append(f"{prefix} 只能为candidate")
        ids = event.get("claim_ids") or []
        if not ids or any(item not in claims_by_id for item in ids):
            errors.append(f"{prefix}.claim_ids 引用不存在的主张")
        if any(item not in set(mention_ids) for item in event.get("mention_ids") or []):
            errors.append(f"{prefix}.mention_ids 引用不存在的实体")
        attributes = event.get("attributes")
        if not isinstance(attributes, dict):
            errors.append(f"{prefix}.attributes 必须是对象")
            action_status = None
        else:
            action_status = attributes.get("action_status")
            if action_status not in ACTION_STATUSES:
                errors.append(f"{prefix}.attributes.action_status 非法或缺失")
        confidence = event.get("confidence")
        if not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            errors.append(f"{prefix}.confidence 必须在0到1之间")
        if event.get("event_type") == "DefectEvent":
            supporting = [claims_by_id[item] for item in ids if item in claims_by_id]
            if any(item.get("polarity") == "negative" for item in supporting):
                errors.append(f"{prefix} 不得由否定主张生成DefectEvent")
            if any(item.get("certainty") in {"possible", "uncertain"} or item.get("epistemic_status") == "hypothetical" for item in supporting):
                errors.append(f"{prefix} 不确定主张应生成Hypothesis而非DefectEvent")
        if event.get("event_type") == "TreatmentEvent":
            supporting = [claims_by_id[item] for item in ids if item in claims_by_id]
            if action_status not in {"in_progress", "completed"}:
                errors.append(f"{prefix} TreatmentEvent 只接受 in_progress 或 completed")
            if any(item.get("polarity") != "positive" or item.get("certainty") != "certain" for item in supporting):
                errors.append(f"{prefix} TreatmentEvent 必须由肯定且确定的主张支持")
            if not any(IMPLEMENTATION_EVIDENCE.search(str(item.get("text") or "")) for item in supporting):
                errors.append(f"{prefix} 缺少明确的处置实施证据")
        elif action_status != "not_applicable":
            errors.append(f"{prefix} 非TreatmentEvent的action_status必须为not_applicable")

    for index, relation in enumerate(payload["relation_candidates"]):
        prefix = f"relation_candidates[{index}]"
        if not isinstance(relation, dict):
            errors.append(f"{prefix} 必须是对象")
            continue
        if relation.get("relation_type") not in ALLOWED_RELATIONS:
            errors.append(f"{prefix}.relation_type 不允许由LLM输出")
        if not re.fullmatch(r"r\d+", str(relation.get("local_id") or "")):
            errors.append(f"{prefix}.local_id 格式错误")
        if relation.get("assertion_status") != "candidate":
            errors.append(f"{prefix} 只能为candidate")
        if relation.get("source_ref") not in all_refs or relation.get("target_ref") not in all_refs:
            errors.append(f"{prefix} 引用了不存在的局部对象")
        evidence_ids = relation.get("evidence_claim_ids") or []
        if not evidence_ids:
            errors.append(f"{prefix} 至少需要一条证据主张")
        if any(item not in claims_by_id for item in evidence_ids):
            errors.append(f"{prefix} 证据主张不存在")
        if relation.get("evidence_level") not in EVIDENCE_LEVELS:
            errors.append(f"{prefix}.evidence_level 非法")
        confidence = relation.get("confidence")
        if not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            errors.append(f"{prefix}.confidence 必须在0到1之间")
        source_ref, target_ref = relation.get("source_ref"), relation.get("target_ref")
        source_type = "AtomicClaim" if source_ref in claims_by_id else event_types.get(source_ref) or mention_types.get(source_ref)
        target_type = "AtomicClaim" if target_ref in claims_by_id else event_types.get(target_ref) or mention_types.get(target_ref)
        relation_type = str(relation.get("relation_type"))
        allowed_endpoints = ENDPOINT_RULES.get(relation_type)
        if allowed_endpoints and (source_type not in allowed_endpoints[0] or target_type not in allowed_endpoints[1]):
            errors.append(f"{prefix} 端点类型错误: {source_type} -{relation.get('relation_type')}-> {target_type}")
            continue

        if relation_type.startswith("ASSERTS_"):
            target_event = events_by_id.get(target_ref) or {}
            if source_ref not in target_event.get("claim_ids", []) or source_ref not in evidence_ids:
                errors.append(f"{prefix} ASSERTS关系的源主张必须属于目标事件且同时作为证据")
        elif relation_type == "REFERS_TO_STATION":
            if source_ref not in evidence_ids:
                errors.append(f"{prefix} REFERS_TO_STATION的源主张必须同时作为证据")
        elif relation_type in {"INSTANCE_OF", "LOCATED_AT"}:
            source_event = events_by_id.get(source_ref) or {}
            if relation_type == "INSTANCE_OF" and (source_type, target_type) not in {
                ("DefectEvent", "DefectType"), ("MonitoringAnomaly", "MonitoringAnomalyType")
            }:
                errors.append(f"{prefix} INSTANCE_OF 必须是同类配对：缺陷事件到缺陷类型，或监测异常到监测异常类型")
            if target_ref not in source_event.get("mention_ids", []):
                errors.append(f"{prefix} 目标实体必须属于源事件的mention_ids")
            if not evidence_ids or any(value not in source_event.get("claim_ids", []) for value in evidence_ids):
                errors.append(f"{prefix} 证据主张必须属于源事件")
            target_mention = mentions_by_id.get(target_ref) or {}
            target_span = target_mention.get("span") or {}
            contained = any(
                isinstance(target_span.get("start"), int)
                and isinstance(target_span.get("end"), int)
                and isinstance((claims_by_id.get(value) or {}).get("span"), dict)
                and (claims_by_id[value]["span"].get("start") or 0) <= target_span["start"]
                and target_span["end"] <= (claims_by_id[value]["span"].get("end") or -1)
                for value in evidence_ids if value in claims_by_id
            )
            if not contained:
                errors.append(f"{prefix} 目标实体字符区间必须落在关系证据主张内")
        elif relation_type in {"DETECTED_IN", "TREATS"}:
            source_event = events_by_id.get(source_ref) or {}
            target_event = events_by_id.get(target_ref) or {}
            shared = set(source_event.get("claim_ids") or []) & set(target_event.get("claim_ids") or []) & set(evidence_ids)
            if not shared:
                errors.append(f"{prefix} 跨事件直接关系需要两个事件共享的明示证据主张")

    for index, term in enumerate(payload["new_term_candidates"]):
        prefix = f"new_term_candidates[{index}]"
        if not isinstance(term, dict):
            errors.append(f"{prefix} 必须是对象")
            continue
        required = {"text", "proposed_type", "definition_from_context", "evidence_claim_ids", "confidence"}
        missing_term = required - term.keys()
        if missing_term:
            errors.append(f"{prefix} 缺少字段: {', '.join(sorted(missing_term))}")
        if any(item not in claims_by_id for item in term.get("evidence_claim_ids") or []):
            errors.append(f"{prefix} 证据主张不存在")
        confidence = term.get("confidence")
        if not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
            errors.append(f"{prefix}.confidence 必须在0到1之间")

    if payload.get("source_quality") in {"parse_error", "no_text"} and any(
        payload[key] for key in ["claims", "entity_mentions", "event_candidates", "relation_candidates"]
    ):
        errors.append("不可用源文本必须输出空候选数组")
    if source_text is not None and INVALID_SOURCE.search(source_text) and payload.get("source_quality") == "usable":
        errors.append("原文含解析/OCR错误，source_quality不得为usable")
    return errors


def main() -> None:
    parser = argparse.ArgumentParser(description="校验LLM抽取JSON的跨字段和工程安全约束")
    parser.add_argument("payload", type=Path)
    parser.add_argument("--source-text", type=Path)
    args = parser.parse_args()
    payload = json.loads(args.payload.read_text(encoding="utf-8"))
    source_text = args.source_text.read_text(encoding="utf-8") if args.source_text else None
    errors = validate(payload, source_text)
    print(json.dumps({"valid": not errors, "error_count": len(errors), "errors": errors}, ensure_ascii=False, indent=2))
    raise SystemExit(0 if not errors else 1)


if __name__ == "__main__":
    main()
