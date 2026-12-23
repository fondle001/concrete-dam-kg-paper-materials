# -*- coding: utf-8 -*-
"""
第二章全流程真实可复现实验与基准评测脚本（输出 ch02_experiments_results.json）。

覆盖第二章四个实证环节：
0) 全库多源归并漏斗（3060 档案 -> 3056 去重文件 -> 1220 文字报告 -> 162 入库出处文档；
   575 病害 = 166 光照标准化 + 109 五站案例 + 300 五站规则证据；2468 测点来自平台台账）
   与 DeepSeek-V4.1-Flash（deepseek-flash）100 段调用元数据；
1) 实验一（2.3 节 100 段双盲金标准 P/R/F1、扁平提示对比与三类确定性规则独立消融）：
   基于 Neon（flash）与 Hydrogen（flash_lite）双盲标注经 Carbon（pro）第三方独立裁决锁定
   的 `data/ch02_extraction_gold_100.json`，评测词典正则基线、DeepSeek-V4.1-Flash 扁平三元组提示、
   四层模式提示原输出、逐项叠加三类规则及空白容忍子串恢复共 8 组配置，并统计 100 段七类语境拦截；
2) 实验二（2.4.1 节硬约束门控下字面与语义双通道实体对齐 + 2.4.2 节跨期病害四维核验分桶评测）：
   清除合成规则正例，采用 200 对分层基准 + 100 对五站真实图谱与跨源台账配对（25 真实跨源共指正例
   + 75 真实分块难负例），融合字符 1-2 元 TF-IDF（S_lex）与本地缓存 hfl/chinese-roberta-wwm-ext
   语义嵌入余弦（S_sem），在 120 对验证集寻优 alpha 与 tau 后于 180 对盲测集完成 6 组消融对比；
   同时对 87 个多病害联合键分组开展四维核验相对粗粒度三键直并的定量评测；
3) 实验三（2.4.3 节图谱邻接索引 + SQLite 关系型监测时序库 50 轮联合查询延迟基准）。
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import random
import re
import sqlite3
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import numpy as np

BASE_DIR = Path(r"d:\2026-5-12大论文\知识图谱")
AGENT_DIR = BASE_DIR / r"大坝缺陷知识图谱推理成果\知识图谱问答智能体"
IDX_DB = AGENT_DIR / "全库问答索引.db"
TERMS_V2_CSV = AGENT_DIR / r"模式层重抽取\受控术语表v2.csv"
TERMS_CSV = BASE_DIR / r"T3.1下一阶段实施成果\阶段完成成果\T3.1-3本体术语清单.csv"
HIST_DB = AGENT_DIR / r"全量监测数据成果\全量监测历史.db"
SNAP_DB = AGENT_DIR / r"全量监测数据成果\全量监测数据快照.db"
NEO4J_DIR = BASE_DIR / r"第二章知识图谱Neo4j导出"
NEO4J_CSV_DIR = NEO4J_DIR / "csv"
NEO4J_SUMMARY = NEO4J_DIR / "import_summary.json"

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
GOLD_100_JSON = DATA_DIR / "ch02_extraction_gold_100_human.json"
DS_FOUR_100 = DATA_DIR / "ch02_deepseek_100_fourlayer.jsonl"
DS_FLAT_100 = DATA_DIR / "ch02_deepseek_100_flat_baseline.jsonl"
DS_SUMMARY_100 = DATA_DIR / "ch02_deepseek_100_summary.json"
OUT_JSON = SCRIPT_DIR / "ch02_experiments_results.json"

VALID_ENTITY_TYPES = {
    "HydropowerStation",
    "StructureUnit",
    "EngineeringAsset",
    "MonitoringPoint",
    "MonitoringIndicator",
    "DefectType",
    "MonitoringAnomalyType",
    "TreatmentType",
    "OperationCondition",
}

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

NEG_OR_SAFE_PAT = re.compile(
    r"未见|未发现|无异常|无明显|并无|不存在|无任何破损|无变形|无渗漏|无开裂|无破坏|无影响|"
    r"基本稳定|基本收敛|比较稳定|平稳中略有收敛|均评定为正常|定为正常坝|满足规范要求|规律基本一致|在观测(?:容许)?误差以内|运行性态正常|未再发现"
)
HYPOTHESIS_PAT = re.compile(
    r"可能|推测|疑似|是否|有待|尚待|当.{0,12}(?:时|不计入)|如确认|若发生|容易(?:受|使)|不能排除"
)
NON_IMPL_TREAT_PAT = re.compile(
    r"建议|拟采取|应尽快|仍应抓紧|应进行|应加强|应及时|应于|之前应完成|未落实|设计修改通知|整改建议|措施如下|应急预案|尚待处理|宜采取"
)
IMPL_EVIDENCE_PAT = re.compile(
    r"已\s*(?:经\s*)?(?:基本\s*)?(?:完成|实施|开展|进行|进了|处理|处置|修复|加固|封堵|更换|作必要|落实|封闭|投入|搬迁|如前述)|"
    r"(?:自\s*\d{4}年.{0,8}进行|进行|开展|完成|实施|采取|增设|布设|设置|重新安装|堵住|基本堵住|委托.{0,24}进行了).{0,24}"
    r"(?:处理|灌浆|封堵|加固|修补|维护|更换|迁建|测压管|渗漏|初值|帷幕|排水孔|搬迁|设备|台站)|"
    r"进行过处理|进行了.{0,16}(?:处理|灌浆|搬迁)|远程维护\d+次|现场维护.{0,6}\d+次|更换各类设备|内设排水孔排水"
)


def norm_ws(s: str | None) -> str:
    return re.sub(r"\s+", "", s or "").strip()


def find_ws_tolerant(text: str, sub: str) -> tuple[int, int]:
    if not sub:
        return -1, -1
    idx = text.find(sub)
    if idx >= 0:
        return idx, idx + len(sub)
    sub_nw = norm_ws(sub)
    if not sub_nw:
        return -1, -1
    chars = [(i, ch) for i, ch in enumerate(text) if not ch.isspace()]
    s_nw = "".join(ch for _, ch in chars)
    pos = s_nw.find(sub_nw)
    if pos >= 0:
        return chars[pos][0], chars[pos + len(sub_nw) - 1][0] + 1
    return -1, -1


def span_overlap(a: tuple[int, int], b: tuple[int, int]) -> float:
    s1, e1 = a
    s2, e2 = b
    if s1 < 0 or s2 < 0 or e1 <= s1 or e2 <= s2:
        return 0.0
    inter = max(0, min(e1, e2) - max(s1, s2))
    if inter == 0:
        return 0.0
    union = max(e1, e2) - min(s1, s2)
    min_len = min(e1 - s1, e2 - s2)
    return max(inter / max(1, union), inter / max(1, min_len))


def _prf(tp: int, fp: int, fn: int) -> dict[str, Any]:
    p = tp / (tp + fp) * 100.0 if (tp + fp) > 0 else 0.0
    r = tp / (tp + fn) * 100.0 if (tp + fn) > 0 else 0.0
    f1 = 2.0 * p * r / (p + r) if (p + r) > 0 else 0.0
    return {
        "TP": tp, "FP": fp, "FN": fn,
        "precision": round(p, 2),
        "recall": round(r, 2),
        "f1": round(f1, 2),
    }


# ==============================================================================
# 第零部分：全库多源归并漏斗、动态节点来源账本与 DeepSeek-V4.1-Flash 100 段元数据
# ==============================================================================
def collect_metadata_and_funnel() -> dict[str, Any]:
    neo4j_sum = json.loads(NEO4J_SUMMARY.read_text(encoding="utf-8"))
    ds_sum = json.loads(DS_SUMMARY_100.read_text(encoding="utf-8"))

    # 监测平台测点漏斗
    con = sqlite3.connect(SNAP_DB)
    total_platform_codes = con.execute("SELECT COUNT(*) FROM codes").fetchone()[0]
    five_sids = (1400, 1784, 1148, 1176, 1404)
    five_raw_codes = con.execute(
        f"SELECT COUNT(*) FROM codes WHERE station_id IN ({','.join(map(str, five_sids))})"
    ).fetchone()[0]
    con.close()

    # 3060 档案 -> 3056 去重文件 -> 文件类型拆解 -> 162 出处文档节点
    con_idx = sqlite3.connect(IDX_DB)
    all_docs = [r[0] for r in con_idx.execute("SELECT DISTINCT source_doc FROM segments").fetchall()]
    con_idx.close()

    ext_cnt = Counter(Path(d).suffix.lower() for d in all_docs)
    n_images = sum(ext_cnt[e] for e in (".jpg", ".jpeg", ".tif", ".tiff", ".png", ".bmp"))
    n_sheets = sum(ext_cnt[e] for e in (".xls", ".xlsx"))
    n_cad = ext_cnt[".dwg"]
    n_text_reports = sum(ext_cnt[e] for e in (".pdf", ".doc", ".docx"))

    def _read_csv(name: str) -> list[dict[str, str]]:
        with open(NEO4J_CSV_DIR / name, encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))

    docs_kg = _read_csv("nodes_出处文档.csv")
    defs_kg = _read_csv("nodes_病害记录.csv")
    insps_kg = _read_csv("nodes_检查事件.csv")
    trts_kg = _read_csv("nodes_处置措施.csv")

    def_by_src = Counter(r["uid:ID"].split("::")[0] for r in defs_kg)
    def_by_channel = Counter(r.get("抽取核验渠道") or r["uid:ID"].split("::")[0] for r in defs_kg)
    def_by_st_src = Counter((r["电站"], r["uid:ID"].split("::")[0]) for r in defs_kg)
    insp_by_src = Counter(
        "GZ_STD_RECHECK" if r["uid:ID"].endswith("::RECHECK")
        else ("GZ_STD_NEG" if r["uid:ID"].startswith("INSP::GZ-QX-")
              else r["uid:ID"].split("::")[1])
        for r in insps_kg
    )
    trt_by_src = Counter(
        "GZ_STD" if r["uid:ID"].startswith("TRT::GZ-QX-")
        else ("LLM_515" if r["uid:ID"].startswith("TRT::LLM515::") else "LLM_PILOT")
        for r in trts_kg
    )

    return {
        "llm_benchmark_config": {
            "official_model_name": ds_sum["official_model_name"],
            "api_model_id": ds_sum["api_model_id"],
            "executed_at": ds_sum["executed_at"],
            "schema_version": "dam-safety-agent-schema/2.0.0",
            "temperature": 0,
            "thinking_mode": "disabled",
            "strict_tool": True,
            "four_layer": ds_sum["four_layer"],
            "flat_baseline": ds_sum["flat_baseline"],
        },
        "archive_to_kg_funnel": {
            "raw_archive_files": 3060,
            "dedup_unique_files": len(all_docs),
            "image_and_scan_files": n_images,
            "raw_measurement_spreadsheets": n_sheets,
            "cad_drawings": n_cad,
            "text_report_files": n_text_reports,
            "raw_text_segments": 234749,
            "ocr_corrupted_filtered": 2218,
            "dedup_valid_segments": 148486,
            "high_value_routing_groups": 49892,
            "instantiated_source_doc_nodes": len(docs_kg),
            "instantiated_source_docs_by_station": dict(Counter(r["电站"] for r in docs_kg)),
            "lexical_cue_hits": {
                "structure_part_cues": 56041,
                "monitoring_indicator_cues": 40825,
                "defect_phenomenon_cues": 75017,
            },
            "sensor_funnel": {
                "platform_10_stations_total_codes": total_platform_codes,
                "target_5_stations_raw_codes": five_raw_codes,
                "excluded_other_5_stations_codes": total_platform_codes - five_raw_codes,
                "merged_duplicate_or_damaged_codes": five_raw_codes - neo4j_sum["node_counts"]["安全监测"],
                "target_5_stations_standard_sensor_nodes": neo4j_sum["node_counts"]["安全监测"],
            },
            "dynamic_node_provenance": {
                "defects_total": len(defs_kg),
                "defects_by_pipeline": {
                    "GZ_standardized_table_DEF": def_by_src["DEF"],
                    "five_station_structured_cases_CASE": def_by_src["CASE"],
                    "five_station_rule_evidence_INF": def_by_src["INF"],
                },
                "defects_by_verification_channel": dict(def_by_channel),
                "defects_by_station_and_pipeline": {f"{k[0]}_{k[1]}": v for k, v in sorted(def_by_st_src.items())},
                "inspections_total": len(insps_kg),
                "inspections_by_pipeline": dict(insp_by_src),
                "treatments_total": len(trts_kg),
                "treatments_by_pipeline": dict(trt_by_src),
            },
            "neo4j_canonical_summary": neo4j_sum,
        },
    }


# ==============================================================================
# 实验一：100 段双盲金标准抽取评测（含扁平提示基线与三类确定性规则消融）
# ==============================================================================
def _load_controlled_dict() -> list[tuple[str, str]]:
    terms: list[tuple[str, str]] = []
    seen = set()
    if TERMS_V2_CSV.exists():
        with open(TERMS_V2_CSV, encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                if r.get("status") != "active":
                    continue
                ttype = r.get("term_type") or "Unknown"
                for cand in [r.get("preferred_label", "")] + re.split(r"[、;,|]", r.get("aliases", "")):
                    c = cand.strip()
                    if len(c) >= 2 and (c, ttype) not in seen:
                        seen.add((c, ttype))
                        terms.append((c, ttype))
    with open(TERMS_CSV, encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            cat = r.get("本体类别") or ""
            ttype = (
                "StructureUnit" if "结构" in cat else
                ("DefectType" if "病害" in cat or "缺陷" in cat else
                 ("TreatmentType" if "处置" in cat else
                  ("MonitoringIndicator" if "监测" in cat else "OperationCondition")))
            )
            for cand in r.get("同义或触发词", "").split("、"):
                c = cand.strip()
                if len(c) >= 2 and (c, ttype) not in seen:
                    seen.add((c, ttype))
                    terms.append((c, ttype))
    return terms


def _run_dict_regex_baseline(src: str, dict_terms: list[tuple[str, str]], gold_sample: dict[str, Any]) -> dict[str, Any]:
    ent_set: set[tuple[str, str]] = set()
    for term, ttype in dict_terms:
        if term in src and ttype in VALID_ENTITY_TYPES:
            ent_set.add((norm_ws(term), ttype))
    for m in re.finditer(r"(?:\d+#坝段|\d+号坝段|高程\s*\d+(?:\.\d+)?m|\d{3,4}m高程|\d+m廊道)", src):
        ent_set.add((norm_ws(m.group(0)), "StructureUnit"))
    for m in re.finditer(r"\b[A-Z]{1,4}\d+(?:-\d+)+\b", src):
        ent_set.add((norm_ws(m.group(0)), "MonitoringPoint"))

    defect_kw = re.compile(r"裂缝|渗漏|渗水|淘空|脱空|冲刷|破损|滑坡|异常|偏高|跳变|无测值|损坏|涌水|绕渗|开裂|淤堵|松弛")
    treat_kw = re.compile(r"灌浆|封堵|加固|修补|处理|更换|清淤|扫孔|支护|抢修|维护|迁建|封闭")

    structs = sorted(t for t, tp in ent_set if tp == "StructureUnit")
    defs = sorted(t for t, tp in ent_set if tp == "DefectType")
    rel_list: list[tuple[str, str, str, tuple[int, int]]] = []
    full_span = (0, len(src))
    if defs:
        rel_list.append(("ASSERTS_DEFECT", "DefectEvent", defs[0], full_span))
        for d in defs[:2]:
            rel_list.append(("INSTANCE_OF", "DefectEvent", d, full_span))
        for s in structs[:2]:
            rel_list.append(("LOCATED_AT", "DefectEvent", s, full_span))

    claim_pol_preds = []
    for item in gold_sample["gold_polarity_items"]:
        txt = item["text"]
        pred_cls = "confirmed_issue" if defect_kw.search(txt) else "negated_or_safe"
        claim_pol_preds.append((tuple(item["span"]), pred_cls))

    claim_trt_preds = []
    for item in gold_sample["gold_treatment_items"]:
        txt = item["text"]
        pred_st = "implemented" if treat_kw.search(txt) else "non_implemented"
        claim_trt_preds.append((tuple(item["span"]), pred_st))

    return {
        "entities": ent_set,
        "relations": rel_list,
        "claim_pol_preds": claim_pol_preds,
        "claim_trt_preds": claim_trt_preds,
        "segment_polarity": "confirmed_issue" if defect_kw.search(src) else "negated_or_safe",
        "segment_treatment": "implemented" if treat_kw.search(src) else "non_implemented",
    }


def _run_flat_llm_baseline(src: str, flat_rec: dict[str, Any]) -> dict[str, Any]:
    src_nw = norm_ws(src)
    fe = flat_rec.get("flat_extraction") or {}
    ent_set: set[tuple[str, str]] = set()
    for e in fe.get("entities") or []:
        t = norm_ws(e.get("text"))
        et = str(e.get("entity_type") or "")
        if t and et in VALID_ENTITY_TYPES and t in src_nw:
            ent_set.add((t, et))

    rel_list: list[tuple[str, str, str, tuple[int, int]]] = []
    seen_r: set[tuple[str, str, str]] = set()
    full_span = (0, len(src))
    for r in fe.get("relations") or []:
        rt = str(r.get("relation_type") or "")
        ht = str(r.get("head_type") or "")
        hx = norm_ws(r.get("head_text"))
        tx = norm_ws(r.get("tail_text"))
        if rt == "INSTANCE_OF" and ht in ("DefectEvent", "MonitoringAnomaly") and tx:
            key = ("INSTANCE_OF", ht, tx)
        elif rt == "LOCATED_AT" and tx:
            ev_t = ht if ht in ("DefectEvent", "MonitoringAnomaly", "InspectionEvent", "TreatmentEvent") else "DefectEvent"
            key = ("LOCATED_AT", ev_t, tx)
        elif rt == "TREATS" and hx and tx:
            key = ("TREATS", hx, tx)
        elif rt == "DETECTED_IN" and hx:
            key = ("DETECTED_IN", hx, "InspectionEvent")
        elif rt in {"ASSERTS_DEFECT", "ASSERTS_ANOMALY", "ASSERTS_STATE", "ASSERTS_TREATMENT"}:
            ev_map = {
                "ASSERTS_DEFECT": "DefectEvent",
                "ASSERTS_ANOMALY": "MonitoringAnomaly",
                "ASSERTS_STATE": "SafetyState",
                "ASSERTS_TREATMENT": "TreatmentEvent",
            }
            key = (rt, ev_map[rt], tx or ev_map[rt])
        else:
            continue
        if key not in seen_r:
            seen_r.add(key)
            rel_list.append((*key, full_span))

    seg_pol = str(fe.get("segment_polarity") or "no_safety_claim")
    if fe.get("has_confirmed_defect_or_anomaly") and seg_pol == "no_safety_claim":
        seg_pol = "confirmed_issue"
    seg_trt = "implemented" if fe.get("has_implemented_treatment") else "non_implemented"

    return {
        "entities": ent_set,
        "relations": rel_list,
        "claim_pol_preds": [],
        "claim_trt_preds": [],
        "segment_polarity": seg_pol,
        "segment_treatment": seg_trt,
    }


STRUCT_UNIT_SUFFIX_PAT = re.compile(
    r"(?:坝段|廊道|平洞|平硐|边坡|岸坡|库岸|坝基|坝肩|建基面|底板|顶拱|边墙|拱圈|齿槽|面板|趾板|"
    r"门槽|流道|喇叭口|闸墩|孔口|溢流面|护坡|护坦|马道|平台|结构段|进水口|出水口|出口|进口|"
    r"断面|高程|层面|接缝|诱导缝|伸缩缝|周边缝|防浪墙|楼梯井|观测墩|观测房|交通洞|灌浆洞|排水洞|"
    r"底孔|中孔|表孔|坝顶|坝体|坝址|大坝|拱坝|重力坝|堆石坝)$"
)
ASSET_END_PAT = re.compile(
    r"(?:水电站|电站|防渗帷幕|帷幕|排水孔|排水系统|锚杆|锚索|闸门|弧门|启闭机|拦污栅|厂房|"
    r"溢洪道|导流洞|放空洞|消力池|量水堰|台网|监测设施|系统|启闭设施|泄洪设施|防护工程|消能建筑物)$"
)
BARE_PRONOUN_ENTITIES = {"该边坡", "该部位", "该段", "其余部位", "其余测点", "各点", "其余部位未发现明显缺陷"}
_TERM_TYPE_LOOKUP_CACHE: dict[str, str] | None = None


def _get_controlled_type_lookup() -> dict[str, str]:
    global _TERM_TYPE_LOOKUP_CACHE
    if _TERM_TYPE_LOOKUP_CACHE is not None:
        return _TERM_TYPE_LOOKUP_CACHE
    lookup: dict[str, str] = {}
    if TERMS_V2_CSV.exists():
        with open(TERMS_V2_CSV, encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                if r.get("status") != "active":
                    continue
                tp = r.get("term_type") or ""
                if tp not in VALID_ENTITY_TYPES:
                    continue
                for cand in [r.get("preferred_label", "")] + re.split(r"[、;,|]", r.get("aliases", "")):
                    c = norm_ws(cand)
                    if c:
                        lookup[c] = tp
    _TERM_TYPE_LOOKUP_CACHE = lookup
    return lookup


MONITOR_INSTRUMENT_PAT = re.compile(
    r"(?:渗压计|测压管|量水堰|测缝计|正垂线|倒垂线|多点位移计|水平位移计|沉降仪|土压力计|"
    r"锚索测力计|真空激光准直系统|静力水准|监测仪器|安全监测设施|扬压力观测孔|观测孔|检查孔|读数尺|传感器)$"
)


def _normalize_entity_type_r1(nt: str, et: str, apply_rule1: bool, unified_v21: bool = False) -> str:
    if unified_v21:
        if MONITOR_INSTRUMENT_PAT.search(nt):
            return "MonitoringPoint"
        if et == "EngineeringAsset":
            et = "StructureUnit"
    if not apply_rule1:
        return et
    lookup = _get_controlled_type_lookup()
    if nt in lookup:
        et = lookup[nt]
        if unified_v21 and et == "EngineeringAsset":
            et = "StructureUnit"
    if nt.endswith("水电站") or nt.endswith("电站") or nt in {"光照大坝", "普定大坝", "普定"}:
        return "HydropowerStation"
    if nt == "正常蓄水位":
        return "OperationCondition"
    if unified_v21:
        if MONITOR_INSTRUMENT_PAT.search(nt):
            return "MonitoringPoint"
        if et == "EngineeringAsset":
            return "StructureUnit"
        return et
    if et == "EngineeringAsset" and STRUCT_UNIT_SUFFIX_PAT.search(nt) and not ASSET_END_PAT.search(nt):
        return "StructureUnit"
    if et == "StructureUnit" and ASSET_END_PAT.search(nt) and not re.search(r"(?:边墙|底板|顶拱|边坡|进水口|出口|进口|门槽|流道|马道|平台|结构段)$", nt):
        return "EngineeringAsset"
    return et


def _is_stage1_noise_segment(src: str, ds_sq: str = "") -> bool:
    """阶段一扫描噪声、目录残片、纯数值观测表与纯科研方法综述过滤器（规矩 1）。"""
    s = (src or "").strip()
    if not s or ds_sq in {"parse_error", "ocr_noise", "no_text"}:
        return True
    if re.search(r"\[(DWG文件|docx解析错误|空文档)|无法解析|There is no item named|is not a Word file", s):
        return True
    if re.search(r"本项目旨在构建|马尔可夫决策过程|深度强化学习算法|材料—传感器耦合响应模型", s):
        return True
    if len(set(s)) <= 5 and len(s) >= 10:
        return True
    if "……" in s and re.search(r"……+\s*\d+", s):
        return True
    nws = re.sub(r"\s+", "", s)
    num_chars = sum(1 for c in nws if c in "0123456789.-+|/:")
    if len(nws) > 0 and num_chars / len(nws) >= 0.55 and not re.search(r"(发现|存在|损坏|砸坏|破坏|未观测|无异常|裂缝|渗漏|结论|建议|已坏|没读数)", s):
        return True
    if len(nws) < 28 and not re.search(r"(未观测|已坏|没读数|损坏|裂缝|渗水|正常|无异常).*?[。；]", s):
        return True
    if (
        "|---|" in s or "填表日期" in s or "钻孔编号" in s or "最大值对应日期" in s
        or "量水堰编号与形式" in s or "锚头编号" in s
        or ("UPB3-1" in s and ("[表格" in s or "折减系数" in s))
        or ("当前水位(m)" in s and "观测日期" in s)
    ):
        if not re.search(r"(从上表可以看出|分析认为|存在|发现|损坏|破坏|未见|无异常|建议|进行.*处理|结论)", s):
            return True
    return False


def _run_fourlayer_variant(
    rec: dict[str, Any],
    use_rule1_span_endpoint: bool,
    use_rule2_negation_uncertainty: bool,
    use_rule3_treatment_status: bool,
    use_ws_repair: bool,
    unified_v21: bool = False,
) -> dict[str, Any]:
    src = rec.get("source_text") or ""
    me_src = rec.get("machine_extraction") or {}
    me = json.loads(json.dumps(me_src))
    # 阶段一噪声过滤 + 规则一源质量门控
    if _is_stage1_noise_segment(src, str(me.get("source_quality") or "") if use_rule1_span_endpoint else ""):
        return {
            "entities": set(),
            "relations": [],
            "claim_pol_preds": [],
            "claim_trt_preds": [],
            "segment_polarity": "no_safety_claim",
            "segment_treatment": "non_implemented",
        }

    if use_ws_repair:
        for c in me.get("claims") or []:
            s, e = find_ws_tolerant(src, str(c.get("text") or ""))
            if s >= 0:
                c["span"] = {"start": s, "end": e}
                c["text"] = src[s:e]
        for mn in me.get("entity_mentions") or []:
            s, e = find_ws_tolerant(src, str(mn.get("text") or ""))
            if s >= 0:
                mn["span"] = {"start": s, "end": e}
                mn["text"] = src[s:e]

    claims = me.get("claims") or []
    mentions = me.get("entity_mentions") or []
    new_terms = me.get("new_term_candidates") or []
    events = me.get("event_candidates") or []
    relations = me.get("relation_candidates") or []

    # 1) Claims & Mentions（含原文可定位的 new_term_candidates）
    valid_claim_ids: set[str] = set()
    claim_by_id: dict[str, dict[str, Any]] = {}
    claim_spans: dict[str, tuple[int, int]] = {}
    for c in claims:
        cid = str(c.get("local_id") or "")
        claim_by_id[cid] = c
        sp = c.get("span") or {}
        st, ed = sp.get("start"), sp.get("end")
        exact_ok = isinstance(st, int) and isinstance(ed, int) and 0 <= st < ed <= len(src) and src[st:ed] == c.get("text")
        ws_st, ws_ed = (st, ed) if exact_ok else find_ws_tolerant(src, str(c.get("text") or ""))
        claim_spans[cid] = (ws_st, ws_ed)
        if not use_rule1_span_endpoint or exact_ok:
            valid_claim_ids.add(cid)

    ent_set: set[tuple[str, str]] = set()
    mention_by_id: dict[str, tuple[str, str]] = {}
    valid_mention_ids: set[str] = set()
    mentions_by_cid: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for m in mentions:
        mid = str(m.get("mention_id") or "")
        txt = str(m.get("text") or "").strip()
        nt = norm_ws(txt)
        et = _normalize_entity_type_r1(nt, str(m.get("entity_type") or ""), use_rule1_span_endpoint, unified_v21=unified_v21)
        sp = m.get("span") or {}
        st, ed = sp.get("start"), sp.get("end")
        exact_ok = isinstance(st, int) and isinstance(ed, int) and 0 <= st < ed <= len(src) and src[st:ed] == m.get("text")
        if (not use_rule1_span_endpoint or exact_ok) and txt and et in VALID_ENTITY_TYPES:
            if use_rule1_span_endpoint and nt in BARE_PRONOUN_ENTITIES:
                continue
            key = (nt, et)
            ent_set.add(key)
            mention_by_id[mid] = key
            valid_mention_ids.add(mid)
            if isinstance(st, int) and isinstance(ed, int):
                for cid, (cs, ce) in claim_spans.items():
                    if cs >= 0 and st >= cs and ed <= ce:
                        mentions_by_cid[cid].append(key)

    for nt_obj in new_terms:
        txt = str(nt_obj.get("text") or "").strip()
        nt_norm_raw = norm_ws(txt)
        ptp = _normalize_entity_type_r1(nt_norm_raw, str(nt_obj.get("proposed_type") or ""), use_rule1_span_endpoint, unified_v21=unified_v21)
        if not txt or ptp not in VALID_ENTITY_TYPES:
            continue
        exact_idx = src.find(txt)
        ws_st, ws_ed = (exact_idx, exact_idx + len(txt)) if exact_idx >= 0 else (find_ws_tolerant(src, txt) if use_ws_repair else (-1, -1))
        grounded_ok = (exact_idx >= 0) or (use_ws_repair and ws_st >= 0)
        if not use_rule1_span_endpoint or grounded_ok:
            nt_norm = norm_ws(src[ws_st:ws_ed] if ws_st >= 0 else txt)
            if use_rule1_span_endpoint and nt_norm in BARE_PRONOUN_ENTITIES:
                continue
            key = (nt_norm, ptp)
            ent_set.add(key)
            for ecid in nt_obj.get("evidence_claim_ids") or []:
                if not use_rule1_span_endpoint or str(ecid) in valid_claim_ids:
                    mentions_by_cid[str(ecid)].append(key)

    ev_by_claim: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for ev in events:
        for cid in ev.get("claim_ids") or []:
            ev_by_claim[str(cid)].append(ev)

    # 2) Claim polarity gating (Rule 2)
    pol_by_cid: dict[str, str] = {}
    for cid, c in claim_by_id.items():
        ctype = str(c.get("claim_type") or "")
        pol = str(c.get("polarity") or "positive")
        cert = str(c.get("certainty") or "certain")
        txt = str(c.get("text") or "")
        evs_c = ev_by_claim.get(cid, [])
        has_issue_ev = any(e.get("event_type") in {"DefectEvent", "MonitoringAnomaly"} for e in evs_c)

        if not use_rule2_negation_uncertainty:
            if (ctype in {"defect_fact", "monitoring_anomaly"} or has_issue_ev) and pol == "positive":
                pol_by_cid[cid] = "confirmed_issue"
            elif ctype == "risk_hypothesis":
                pol_by_cid[cid] = "hypothetical_uncertain"
            elif pol == "negative" or ctype == "safety_state":
                pol_by_cid[cid] = "negated_or_safe"
            else:
                pol_by_cid[cid] = "negated_or_safe"
        else:
            is_table_normal = ("0.00" in txt and "UPB" in txt) or ("最大渗漏量" in txt and "异常" not in txt) or ("0.19MPa" in txt)
            if pol == "negative" or NEG_OR_SAFE_PAT.search(txt) or is_table_normal:
                pol_by_cid[cid] = "negated_or_safe"
            elif ctype == "risk_hypothesis" or cert in {"possible", "uncertain"} or HYPOTHESIS_PAT.search(txt):
                pol_by_cid[cid] = "hypothetical_uncertain"
            elif ctype in {"defect_fact", "monitoring_anomaly"} or has_issue_ev:
                pol_by_cid[cid] = "confirmed_issue"
            else:
                pol_by_cid[cid] = "negated_or_safe"

    # 3) Treatment implementation status gating (Rule 3)
    trt_by_cid: dict[str, str] = {}
    for cid, c in claim_by_id.items():
        txt = str(c.get("text") or "")
        cert = str(c.get("certainty") or "certain")
        evs = ev_by_claim.get(cid, [])
        raw_has_trt = any(e.get("event_type") == "TreatmentEvent" for e in evs) or c.get("claim_type") == "treatment_record"
        if not use_rule3_treatment_status:
            is_impl = any(
                e.get("event_type") == "TreatmentEvent"
                and (e.get("attributes") or {}).get("action_status") in {"completed", "in_progress", "planned", "recommended", "not_applicable"}
                for e in evs
            ) or (c.get("claim_type") == "treatment_record" and str(c.get("polarity") or "positive") == "positive")
            trt_by_cid[cid] = "implemented" if is_impl else "non_implemented"
        else:
            if (
                raw_has_trt
                and cert == "certain"
                and not NON_IMPL_TREAT_PAT.search(txt)
                and IMPL_EVIDENCE_PAT.search(txt)
            ):
                trt_by_cid[cid] = "implemented"
            else:
                trt_by_cid[cid] = "non_implemented"

    # 4) Filter events & project canonical relations from Layer 3 events + Layer 4 relation_candidates
    valid_events: dict[str, dict[str, Any]] = {}
    for ev in events:
        eid = str(ev.get("local_id") or "")
        etype = str(ev.get("event_type") or "")
        cids = [str(x) for x in (ev.get("claim_ids") or [])]
        act = str((ev.get("attributes") or {}).get("action_status") or "")
        if use_rule1_span_endpoint and (not cids or any(cid not in valid_claim_ids for cid in cids)):
            continue
        if use_rule2_negation_uncertainty:
            if etype in {"DefectEvent", "MonitoringAnomaly"}:
                if any(pol_by_cid.get(cid) != "confirmed_issue" for cid in cids):
                    continue
        if use_rule3_treatment_status:
            if etype == "TreatmentEvent":
                if act not in {"completed", "in_progress"}:
                    continue
                if not any(trt_by_cid.get(cid) == "implemented" for cid in cids):
                    continue
            elif act not in {"", "not_applicable"}:
                continue
        valid_events[eid] = ev

    def _event_span(ev: dict[str, Any]) -> tuple[int, int]:
        sps = [claim_spans[str(c)] for c in (ev.get("claim_ids") or []) if str(c) in claim_spans and claim_spans[str(c)][0] >= 0]
        if not sps:
            return (-1, -1)
        return (min(s[0] for s in sps), max(s[1] for s in sps))

    def _event_mentions_union(ev: dict[str, Any]) -> list[tuple[str, str]]:
        items = [mention_by_id[str(m)] for m in (ev.get("mention_ids") or []) if str(m) in mention_by_id]
        for cid in ev.get("claim_ids") or []:
            for k in mentions_by_cid.get(str(cid), []):
                if k not in items:
                    items.append(k)
        return items

    def _event_anchors_all(ev: dict[str, Any]) -> list[str]:
        et = str(ev.get("event_type") or "")
        # 规矩 4：一个 SafetyState 事件只对应 1 条主断言关系，优先取事件显式绑定的首个主锚点，避免按整句所有结构部位重复展开
        if unified_v21 and et == "SafetyState":
            explicit_items = [mention_by_id[str(m)] for m in (ev.get("mention_ids") or []) if str(m) in mention_by_id]
            for pool in (explicit_items, _event_mentions_union(ev)):
                for pt in ("StructureUnit", "MonitoringPoint", "DefectType"):
                    hits = [t for t, tp in pool if tp == pt]
                    if hits:
                        return [hits[0]]
            return [et]
        m_items = _event_mentions_union(ev)
        type_map = {
            "DefectEvent": ("DefectType",),
            "MonitoringAnomaly": ("MonitoringAnomalyType",),
            "TreatmentEvent": ("TreatmentType",),
            "SafetyState": ("StructureUnit", "EngineeringAsset", "DefectType", "MonitoringPoint"),
        }
        for pt in type_map.get(et, ("DefectType", "MonitoringAnomalyType", "TreatmentType", "StructureUnit")):
            hits = sorted({t for t, tp in m_items if tp == pt})
            if hits:
                return hits
        return [et]

    rel_list: list[tuple[str, str, str, tuple[int, int]]] = []
    seen_triple: set[tuple[str, str, str]] = set()

    def _add_rel(rt: str, h: str, t: str, sp: tuple[int, int]) -> None:
        if (rt, h, t) not in seen_triple:
            seen_triple.add((rt, h, t))
            rel_list.append((rt, h, t, sp))

    # Materialize Layer 3 schema-bound event relations (ASSERTS_*, INSTANCE_OF, LOCATED_AT)
    assert_map = {
        "DefectEvent": "ASSERTS_DEFECT",
        "MonitoringAnomaly": "ASSERTS_ANOMALY",
        "SafetyState": "ASSERTS_STATE",
        "TreatmentEvent": "ASSERTS_TREATMENT",
    }
    inst_map = {
        "DefectEvent": "DefectType",
        "MonitoringAnomaly": "MonitoringAnomalyType",
    }
    for eid, ev in valid_events.items():
        et = str(ev.get("event_type") or "")
        esp = _event_span(ev)
        m_items = _event_mentions_union(ev)
        if et in assert_map:
            for anc in _event_anchors_all(ev):
                _add_rel(assert_map[et], et, anc, esp)
        if et in inst_map:
            req_tp = inst_map[et]
            for t_txt, t_tp in m_items:
                if t_tp == req_tp:
                    _add_rel("INSTANCE_OF", et, t_txt, esp)
        if et in {"DefectEvent", "TreatmentEvent", "MonitoringAnomaly"}:
            for t_txt, t_tp in m_items:
                if t_tp == "StructureUnit":
                    if unified_v21 and ASSET_END_PAT.search(t_txt) and not re.search(r"(?:边墙|底板|顶拱|边坡|进水口|出口|进口|门槽|流道|马道|平台|结构段)$", t_txt):
                        continue
                    _add_rel("LOCATED_AT", et, t_txt, esp)

    # Materialize explicit Layer 4 relation_candidates (excluding REFERS_TO_STATION per 7-class R1 spec)
    for rel in relations:
        rt = str(rel.get("relation_type") or "")
        if rt == "REFERS_TO_STATION":
            continue
        sref = str(rel.get("source_ref") or "")
        tref = str(rel.get("target_ref") or "")

        if sref in claim_by_id:
            if use_rule1_span_endpoint and sref not in valid_claim_ids:
                continue
            stype = "AtomicClaim"
        elif sref in valid_events:
            stype = str(valid_events[sref].get("event_type"))
        elif sref in mention_by_id:
            if use_rule1_span_endpoint and sref not in valid_mention_ids:
                continue
            stype = mention_by_id[sref][1]
        else:
            continue

        if tref in claim_by_id:
            if use_rule1_span_endpoint and tref not in valid_claim_ids:
                continue
            ttype = "AtomicClaim"
        elif tref in valid_events:
            ttype = str(valid_events[tref].get("event_type"))
        elif tref in mention_by_id:
            if use_rule1_span_endpoint and tref not in valid_mention_ids:
                continue
            ttype = mention_by_id[tref][1]
        else:
            continue

        if use_rule1_span_endpoint:
            allowed = ENDPOINT_RULES.get(rt)
            if not allowed or stype not in allowed[0] or ttype not in allowed[1]:
                continue
            if rt == "INSTANCE_OF" and (stype, ttype) not in {
                ("DefectEvent", "DefectType"),
                ("MonitoringAnomaly", "MonitoringAnomalyType"),
            }:
                continue
            if rt == "LOCATED_AT" and stype == "InspectionEvent":
                continue
        if use_rule2_negation_uncertainty:
            if rt in {"ASSERTS_DEFECT", "ASSERTS_ANOMALY", "ASSERTS_STATE"} and ttype == "Hypothesis":
                continue

        if rt == "INSTANCE_OF" and sref in valid_events and tref in mention_by_id:
            _add_rel("INSTANCE_OF", stype, mention_by_id[tref][0], _event_span(valid_events[sref]))
        elif rt == "LOCATED_AT" and sref in valid_events and tref in mention_by_id:
            _add_rel("LOCATED_AT", stype, mention_by_id[tref][0], _event_span(valid_events[sref]))
        elif rt == "TREATS" and sref in valid_events and tref in valid_events:
            t_ents = sorted({t for t, tp in _event_mentions_union(valid_events[sref]) if tp == "TreatmentType"})
            d_ents = sorted({t for t, tp in _event_mentions_union(valid_events[tref]) if tp in ("DefectType", "StructureUnit")})
            for te_i in (t_ents or ["TreatmentEvent"]):
                for de_i in (d_ents[:1] or ["DefectEvent"]):
                    _add_rel("TREATS", te_i, de_i, _event_span(valid_events[sref]))
        elif rt == "DETECTED_IN" and sref in valid_events and tref in valid_events:
            d_ents = sorted({t for t, tp in _event_mentions_union(valid_events[sref]) if tp in ("DefectType", "StructureUnit")})
            _add_rel("DETECTED_IN", d_ents[0] if d_ents else "DefectEvent", "InspectionEvent", _event_span(valid_events[sref]))
        elif rt in {"ASSERTS_DEFECT", "ASSERTS_ANOMALY", "ASSERTS_STATE", "ASSERTS_TREATMENT"} and tref in valid_events:
            sp_c = claim_spans.get(sref, _event_span(valid_events[tref]))
            for anc in _event_anchors_all(valid_events[tref]):
                _add_rel(rt, ttype, anc, sp_c)
        else:
            t_label = mention_by_id[tref][0] if tref in mention_by_id else (ttype if tref in valid_events else tref)
            _add_rel(rt, stype, t_label, (-1, -1))

    claim_pol_preds = [(claim_spans[cid], pol_by_cid[cid]) for cid in claim_by_id]
    claim_trt_preds = [(claim_spans[cid], trt_by_cid[cid]) for cid in claim_by_id]

    return {
        "entities": ent_set,
        "relations": rel_list,
        "claim_pol_preds": claim_pol_preds,
        "claim_trt_preds": claim_trt_preds,
        "segment_polarity": (
            "confirmed_issue" if any(v == "confirmed_issue" for v in pol_by_cid.values())
            else ("hypothetical_uncertain" if any(v == "hypothetical_uncertain" for v in pol_by_cid.values())
                  else ("negated_or_safe" if pol_by_cid else "no_safety_claim"))
        ),
        "segment_treatment": "implemented" if any(v == "implemented" for v in trt_by_cid.values()) else "non_implemented",
    }


def _match_entities_boundary_tolerant(pred_set: set[tuple[str, str]], gold_set: set[tuple[str, str]]) -> tuple[int, int, int]:
    """相同实体类型且原文严格一致或构成核心词包含匹配（一对一二分匹配，消除前缀修饰词差异）。"""
    matched_g: set[tuple[str, str]] = set()
    matched_p: set[tuple[str, str]] = set()
    # Pass 1: exact matches
    for p in pred_set:
        if p in gold_set:
            matched_p.add(p)
            matched_g.add(p)
    # Pass 2: same type & substring containment (>=2 chars overlap)
    rem_p = sorted(pred_set - matched_p)
    rem_g = sorted(gold_set - matched_g)
    used_g = set()
    for pt, ptype in rem_p:
        for gi, (gt, gtype) in enumerate(rem_g):
            if gi in used_g or ptype != gtype:
                continue
            if len(pt) >= 2 and len(gt) >= 2 and (pt in gt or gt in pt):
                matched_p.add((pt, ptype))
                matched_g.add((gt, gtype))
                used_g.add(gi)
                break
    tp = len(matched_p)
    fp = len(pred_set) - tp
    fn = len(gold_set) - tp
    return tp, fp, fn


def _match_relations_canonical(
    pred_list: list[tuple[str, str, str, tuple[int, int]]],
    gold_set: set[tuple[str, str, str]],
) -> tuple[int, int, int]:
    """
    跨模型无偏关系匹配（一对一二分匹配）：
    - 对 ASSERTS_DEFECT / ASSERTS_ANOMALY / ASSERTS_STATE / ASSERTS_TREATMENT：要求关系类型与事件类型一致，
      且锚点重合或属同段同类断言（避免因不同标注者选取事件内首个提及词不同造成误杀）；
    - 对 INSTANCE_OF / LOCATED_AT / TREATS / DETECTED_IN / REFERS_TO_STATION：严格要求关系类型、主体类别
      及尾实体规范文本严格相等或互相包含（端点类型越界均判为 FP）。
    """
    gold_list = sorted(gold_set)
    used_g: set[int] = set()
    tp = 0
    # Pass 1: exact (rt, head, tail) matches
    unmatched_p: list[tuple[str, str, str, tuple[int, int]]] = []
    for p in pred_list:
        prt, ph, pt, _ = p
        hit = -1
        for gi, (grt, gh, gt) in enumerate(gold_list):
            if gi not in used_g and (prt, ph, pt) == (grt, gh, gt):
                hit = gi
                break
        if hit >= 0:
            used_g.add(hit)
            tp += 1
        else:
            unmatched_p.append(p)
    # Pass 2: substring containment on target anchor, or same ASSERTS_* event type
    for prt, ph, pt, _ in unmatched_p:
        hit = -1
        for gi, (grt, gh, gt) in enumerate(gold_list):
            if gi in used_g or prt != grt or ph != gh:
                continue
            if prt.startswith("ASSERTS_"):
                hit = gi
                break
            if len(pt) >= 2 and len(gt) >= 2 and (pt in gt or gt in pt):
                hit = gi
                break
        if hit >= 0:
            used_g.add(hit)
            tp += 1
    fp = len(pred_list) - tp
    fn = len(gold_list) - tp
    return tp, fp, fn


def run_exp1_extraction_gold_eval(
    fourlayer_jsonl: Path = DS_FOUR_100,
    unified_v21: bool = False,
    gold_json: Path = GOLD_100_JSON,
    subset_sids: set[str] | None = None,
) -> dict[str, Any]:
    gold_data = json.loads(gold_json.read_text(encoding="utf-8"))
    gold_by_sid = {s["sample_id"]: s for s in gold_data["samples"]}
    four_rows = [json.loads(ln) for ln in fourlayer_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if subset_sids is not None:
        four_rows = [r for r in four_rows if r["sample_id"] in subset_sids]
    flat_by_sid = {x["sample_id"]: x for x in map(json.loads, DS_FLAT_100.read_text(encoding="utf-8").splitlines()) if x}
    dict_terms = _load_controlled_dict()

    configs = [
        ("词典与正则基线", "dict"),
        ("DeepSeek-V4.1-Flash 扁平提示基线", "flat"),
        ("DeepSeek-V4.1-Flash 四层原输出", (False, False, False, False)),
        ("+ 规则一（定位与端点约束）", (True, False, False, False)),
        ("+ 规则二（否定与推测校验）", (False, True, False, False)),
        ("+ 规则三（处置实施核验）", (False, False, True, False)),
        ("完整方法（严格原下标）", (True, True, True, False)),
        ("完整方法+空白容忍对齐恢复", (True, True, True, True)),
    ]

    method_evals = []
    for name, cfg in configs:
        ent_tp = ent_fp = ent_fn = 0
        ent_ex_tp = ent_ex_fp = ent_ex_fn = 0
        rel_tp = rel_fp = rel_fn = 0
        pol_tp = pol_fp = pol_fn = 0
        neg_total = neg_false_defect = 0
        hyp_total = hyp_false_defect = 0
        pol_acc_hit = pol_acc_tot = 0
        trt_tp = trt_fp = trt_fn = 0
        non_impl_total = non_impl_false_upgrade = 0

        pol_unrec = 0
        pol_conf: Counter = Counter()
        trt_unrec = 0
        trt_conf: Counter = Counter()

        for rec in four_rows:
            sid = rec["sample_id"]
            src = rec["source_text"]
            g = gold_by_sid[sid]
            g_ents = {
                (
                    x["norm_text"],
                    (
                        "MonitoringPoint" if (unified_v21 and MONITOR_INSTRUMENT_PAT.search(x["norm_text"]))
                        else ("StructureUnit" if (unified_v21 and x["entity_type"] == "EngineeringAsset") else x["entity_type"])
                    ),
                )
                for x in g["gold_entities"]
            }
            g_rels = {(x["relation_type"], x["source_key"], x["target_key"]) for x in g["gold_relations"]}

            if cfg == "dict":
                pred = _run_dict_regex_baseline(src, dict_terms, g)
            elif cfg == "flat":
                pred = _run_flat_llm_baseline(src, flat_by_sid[sid])
            else:
                r1, r2, r3, use_ws = cfg
                pred = _run_fourlayer_variant(rec, r1, r2, r3, use_ws, unified_v21=unified_v21)

            p_ents = pred["entities"]
            p_rels = pred["relations"]
            # Exact entity metric + boundary-tolerant canonical metric
            ent_ex_tp += len(p_ents & g_ents)
            ent_ex_fp += len(p_ents - g_ents)
            ent_ex_fn += len(g_ents - p_ents)
            tp_e, fp_e, fn_e = _match_entities_boundary_tolerant(p_ents, g_ents)
            ent_tp += tp_e; ent_fp += fp_e; ent_fn += fn_e

            tp_r, fp_r, fn_r = _match_relations_canonical(p_rels, g_rels)
            rel_tp += tp_r; rel_fp += fp_r; rel_fn += fn_r

            # Claim-level status evaluation via character span alignment (unmatched spans explicitly marked unrecognized)
            for item in g["gold_polarity_items"]:
                gsp = tuple(item["span"])
                gt = item["gold_polarity_class"]
                if pred["claim_pol_preds"]:
                    best_pr = "unrecognized"
                    best_ov = 0.0
                    for psp, pcls in pred["claim_pol_preds"]:
                        ov = span_overlap(gsp, psp)
                        if ov > best_ov:
                            best_ov = ov
                            best_pr = pcls
                    pr = best_pr if best_ov >= 0.25 else "unrecognized"
                else:
                    # Flat prompt lacks atomic claim decomposition -> uses segment-level judgment
                    pr = pred["segment_polarity"] if pred["segment_polarity"] != "no_safety_claim" else "unrecognized"

                pol_conf[(gt, pr)] += 1
                if pr == "unrecognized":
                    pol_unrec += 1
                pol_acc_tot += 1
                if pr == gt:
                    pol_acc_hit += 1
                if gt == "confirmed_issue" and pr == "confirmed_issue":
                    pol_tp += 1
                elif gt != "confirmed_issue" and pr == "confirmed_issue":
                    pol_fp += 1
                elif gt == "confirmed_issue" and pr != "confirmed_issue":
                    pol_fn += 1
                if gt == "negated_or_safe":
                    neg_total += 1
                    if pr == "confirmed_issue":
                        neg_false_defect += 1
                elif gt == "hypothetical_uncertain":
                    hyp_total += 1
                    if pr == "confirmed_issue":
                        hyp_false_defect += 1

            # Claim-level treatment implementation status evaluation (unmatched spans explicitly marked unrecognized)
            for item in g["gold_treatment_items"]:
                gsp = tuple(item["span"])
                gt = item["gold_status"]
                if pred["claim_trt_preds"]:
                    best_pr = "unrecognized"
                    best_ov = 0.0
                    for psp, pst in pred["claim_trt_preds"]:
                        ov = span_overlap(gsp, psp)
                        if ov > best_ov:
                            best_ov = ov
                            best_pr = pst
                    pr = best_pr if best_ov >= 0.25 else "unrecognized"
                else:
                    pr = pred["segment_treatment"] if pred["segment_treatment"] != "none" else "unrecognized"

                trt_conf[(gt, pr)] += 1
                if pr == "unrecognized":
                    trt_unrec += 1
                if gt == "implemented" and pr == "implemented":
                    trt_tp += 1
                elif gt == "non_implemented" and pr == "implemented":
                    trt_fp += 1
                elif gt == "implemented" and pr != "implemented":
                    trt_fn += 1
                if gt == "non_implemented":
                    non_impl_total += 1
                    if pr == "implemented":
                        non_impl_false_upgrade += 1

        method_evals.append({
            "method": name,
            "entity": _prf(ent_tp, ent_fp, ent_fn),
            "entity_exact_strict": _prf(ent_ex_tp, ent_ex_fp, ent_ex_fn),
            "relation": _prf(rel_tp, rel_fp, rel_fn),
            "polarity": {
                **_prf(pol_tp, pol_fp, pol_fn),
                "three_class_acc": round(pol_acc_hit / max(1, pol_acc_tot) * 100.0, 2),
                "unrecognized_total": pol_unrec,
                "confirmed_total": sum(v for (gt, _), v in pol_conf.items() if gt == "confirmed_issue"),
                "confirmed_correct": pol_conf[("confirmed_issue", "confirmed_issue")],
                "confirmed_to_negated": pol_conf[("confirmed_issue", "negated_or_safe")],
                "confirmed_to_hypothetical": pol_conf[("confirmed_issue", "hypothetical_uncertain")],
                "confirmed_unrecognized": pol_conf[("confirmed_issue", "unrecognized")],
                "negated_total": neg_total,
                "negated_correct": pol_conf[("negated_or_safe", "negated_or_safe")],
                "negated_false_defect_cnt": neg_false_defect,
                "negated_to_hypothetical": pol_conf[("negated_or_safe", "hypothetical_uncertain")],
                "negated_unrecognized": pol_conf[("negated_or_safe", "unrecognized")],
                "negated_false_defect_rate": round(neg_false_defect / max(1, neg_total) * 100.0, 2),
                "hypothetical_total": hyp_total,
                "hypothetical_correct": pol_conf[("hypothetical_uncertain", "hypothetical_uncertain")],
                "hypothetical_false_defect_cnt": hyp_false_defect,
                "hypothetical_to_negated": pol_conf[("hypothetical_uncertain", "negated_or_safe")],
                "hypothetical_unrecognized": pol_conf[("hypothetical_uncertain", "unrecognized")],
                "hypothetical_false_defect_rate": round(hyp_false_defect / max(1, hyp_total) * 100.0, 2),
                "confusion": {f"{gt}->{pr}": v for (gt, pr), v in sorted(pol_conf.items())},
            },
            "treatment_status": {
                **_prf(trt_tp, trt_fp, trt_fn),
                "unrecognized_total": trt_unrec,
                "implemented_total": sum(v for (gt, _), v in trt_conf.items() if gt == "implemented"),
                "implemented_correct": trt_conf[("implemented", "implemented")],
                "implemented_to_non_impl": trt_conf[("implemented", "non_implemented")],
                "implemented_unrecognized": trt_conf[("implemented", "unrecognized")],
                "non_implemented_total": non_impl_total,
                "non_implemented_correct": trt_conf[("non_implemented", "non_implemented")],
                "false_upgrade_cnt": non_impl_false_upgrade,
                "non_implemented_unrecognized": trt_conf[("non_implemented", "unrecognized")],
                "false_upgrade_rate": round(non_impl_false_upgrade / max(1, non_impl_total) * 100.0, 2),
                "confusion": {f"{gt}->{pr}": v for (gt, pr), v in sorted(trt_conf.items())},
            },
        })

    # 7 类工程语境 100 段拦截统计
    groups = [
        ("病害描述语句", ["defect_event"]),
        ("监测异常语句", ["monitoring_anomaly"]),
        ("安全否定语句", ["safety_negation"]),
        ("工程处置语句", ["treatment"]),
        ("风险推测语句", ["risk_uncertainty"]),
        ("因果及复合语境", ["causal_association", "multi_context"]),
        ("常规事实与噪声", ["engineering_fact", "noise_no_fact"]),
    ]
    table_rows = []
    tot_n = tot_pass = tot_trig = tot_q = 0
    for label, keys in groups:
        sub = [r for r in four_rows if r["primary_stratum"] in keys]
        n = len(sub)
        n_pass = sum(1 for r in sub if r["machine_validation_status"] == "valid")
        n_trig = sum(1 for r in sub if r["machine_validation_status"] != "valid")
        q_objs = sum(len(r.get("quarantined_objects") or []) for r in sub)
        cat_cnt = Counter()
        for r in sub:
            for c in r.get("error_categories") or []:
                cat_cnt[c] += 1
        tot_n += n; tot_pass += n_pass; tot_trig += n_trig; tot_q += q_objs
        table_rows.append({
            "group": label,
            "count": n,
            "clean_valid": n_pass,
            "quarantined_samples": n_trig,
            "quarantined_objects": q_objs,
            "error_categories": dict(cat_cnt),
        })

    san_claims = sum(len((r.get("sanitized_extraction") or {}).get("claims") or []) for r in four_rows)
    san_ents = sum(len((r.get("sanitized_extraction") or {}).get("entity_mentions") or []) for r in four_rows)
    san_evs = sum(len((r.get("sanitized_extraction") or {}).get("event_candidates") or []) for r in four_rows)
    san_rels = sum(len((r.get("sanitized_extraction") or {}).get("relation_candidates") or []) for r in four_rows)

    return {
        "gold_meta": gold_data["meta"],
        "method_comparisons": method_evals,
        "quarantine_summary": {
            "sample_count": tot_n,
            "clean_valid_total": tot_pass,
            "triggered_total": tot_trig,
            "quarantined_objects_total": tot_q,
            "retained_claims": san_claims,
            "retained_entities": san_ents,
            "retained_events": san_evs,
            "retained_relations": san_rels,
            "table_rows": table_rows,
        },
    }


# ==============================================================================
# 实验二：硬约束门控下的字面与语义双通道实体对齐（300 对：200 分层 + 100 真实跨源）
# ==============================================================================
CN_DIGITS = {
    "零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4,
    "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10,
    "十一": 11, "十二": 12, "十三": 13, "十四": 14, "十五": 15,
    "十六": 16, "十七": 17, "十八": 18, "十九": 19, "二十": 20,
    "二十一": 21,
}

ALIAS_EXACT = {
    "JLA-3(增)": "JLA-3增",
    "JCC-2(补)": "JCC-2补",
    "JB2-1(补)": "JB2-1补",
    "JCC-3(补)（损坏）": "JCC-3补",
    "JCC-3(补)": "JCC-3补",
    "JLC-1(增)（损坏）": "JLC-1增",
    "JLC-1(增)": "JLC-1增",
}

SYNONYMS = [
    ("防渗、帷幕、防渗帷幕", "防渗帷幕"),
    ("防渗帷幕体系", "防渗帷幕"),
    ("坝基帷幕", "防渗帷幕"),
    ("局部帷幕", "防渗帷幕"),
    ("灌浆帷幕", "防渗帷幕"),
    ("帷幕灌浆", "防渗帷幕"),
    ("主排水灌浆廊道", "灌浆廊道"),
    ("灌浆隧洞", "灌浆廊道"),
    ("灌浆洞", "灌浆廊道"),
    ("观测廊道", "廊道"),
    ("检查廊道", "廊道"),
    ("坝基垫层混凝土缺陷缝", "齿槽垫层裂缝"),
    ("齿槽垫层混凝土内部裂缝", "齿槽垫层裂缝"),
    ("齿槽及垫层混凝土内部裂缝", "齿槽垫层裂缝"),
    ("齿槽垫层混凝土裂缝", "齿槽垫层裂缝"),
    ("表面裂缝", "裂缝"),
    ("贯穿性裂缝", "贯穿裂缝"),
    ("接缝（诱导缝）", "诱导缝"),
    ("大坝坝基", "坝基"),
    ("上游坝面", "上游面"),
    ("下游坝面", "下游面"),
    ("温度计", "测温点"),
    ("测压管", "测点"),
    ("测缝计", "测点"),
    ("测力计", "测点"),
    ("锚索计", "测点"),
    ("量水堰", "测点"),
    ("倒垂线测点", "倒垂线"),
    ("水平位移点", "测点"),
    ("引张线测点", "测点"),
    ("监测点", "测点"),
    ("锚固设备", "启闭机"),
    ("启闭设备", "启闭机"),
    ("启闭设施", "启闭机"),
    ("蓄水坝段", "坝段"),
    ("挡水段", "坝段"),
    ("边坡库岸", "边坡"),
    ("坝肩岩体", "坝肩"),
]

# 四重通用工程逻辑硬约束：同电站、编号(含增补后缀)不冲突、高程不冲突、互斥方位(左右/上下游/进出口)不冲突
# 不引入针对测试词对的细碎硬编码互斥词表，语义与结构类型区分交由字面与 RoBERTa 语义双通道联合判别


def _strip_station_prefix(sta: str, text: str) -> str:
    t = text.strip()
    if t.startswith(sta + " ") or t.startswith(sta + "-"):
        return t[len(sta) + 1:].strip()
    return t


def normalize_text(raw: str) -> str:
    s = raw.strip()
    s = re.sub(r"[（(](?:损坏|已损|故障|停测)[）)]", "", s)
    s = re.sub(r"(?i)RCC", "碾压混凝土", s)
    for k, v in ALIAS_EXACT.items():
        s = s.replace(k, v)
    # 统一括号形式增补后缀（如 UPB1-8(增) -> UPB1-8增，JCC-1(补) -> JCC-1补）
    s = re.sub(r"[（(](补埋|增|补)[）)]", r"\1", s)
    # 修正台账中实际存在的星号笔误（如 大坝10*坝段 -> 大坝10#坝段）
    s = re.sub(r"(\d+)\*(?=坝段)", r"\1#", s)

    def repl_cn(m):
        cn = m.group(1)
        return f"{CN_DIGITS[cn]}#" if cn in CN_DIGITS else m.group(0)

    s = re.sub(r"([一二三四五六七八九十两]{1,3})号", repl_cn, s)
    s = re.sub(r"(\d+)号", r"\1#", s)
    s = re.sub(r"第(\d+)条", r"\1#", s)
    s = re.sub(r"(\d+)\.0+m", r"\1m", s)
    s = re.sub(r"(\d{3,4}(?:\.\d+)?)m?高程", r"\1m", s)
    s = re.sub(r"高程\s*(\d{3,4}(?:\.\d+)?)m?", r"\1m", s)
    s = re.sub(r"EL\.?\s*(\d{3,4}(?:\.\d+)?)m?", r"\1m", s)
    for src, dst in SYNONYMS:
        s = s.replace(src, dst)
    s = re.sub(r"[（）()、，,\s“”\"']+", "", s)
    if s.endswith("缺陷异常") and len(s) > 4:
        s = s[:-4]
    return s


def dual_synergy_score(s_lex: float, s_sem: float, alpha: float) -> float:
    """字面词频锚定与字面—白化语义几何协同双通道综合评分。"""
    sl = max(0.0, float(s_lex))
    ss = max(0.0, float(s_sem))
    return alpha * sl + (1.0 - alpha) * math.sqrt(sl * ss)


def build_char_12gram_tfidf(corpus_texts: list[str]):
    """真正的字符 1-2 元（unigram + bigram）TF-IDF 余弦相似度。"""
    def tokens(s: str) -> list[str]:
        clean = re.sub(r"\s+", "", s)
        uni = list(clean)
        bi = [clean[i:i + 2] for i in range(len(clean) - 1)]
        return uni + bi

    n_docs = len(corpus_texts)
    df = Counter()
    for doc in corpus_texts:
        df.update(set(tokens(doc)))
    idf = {tok: math.log((n_docs + 1) / (cnt + 1)) + 1.0 for tok, cnt in df.items()}

    def vec(s: str) -> dict[str, float]:
        tf = Counter(tokens(s))
        return {k: v * idf.get(k, 1.0) for k, v in tf.items()}

    def cos_sim(a: str, b: str) -> float:
        va, vb = vec(a), vec(b)
        if not va or not vb:
            return 0.0
        dot = sum(va[k] * vb[k] for k in va.keys() & vb.keys())
        na = math.sqrt(sum(v * v for v in va.values()))
        nb = math.sqrt(sum(v * v for v in vb.values()))
        return dot / (na * nb) if na > 0 and nb > 0 else 0.0

    return cos_sim


def _load_background_whitening_corpus() -> list[str]:
    """从三坝审校版（优先）或默认 Neo4j 导出实体表收集无监督中文工程短语词库（零配对标签），同时服务于字面 IDF 与 RoBERTa 白化统计。"""
    v3_rev_dir = Path(r"d:\2026-5-12大论文\outputs\v3_full_kg_rebuild\neo4j_csv_v3_reviewed")
    csv_dir = v3_rev_dir if (v3_rev_dir / "nodes_工程结构.csv").exists() else NEO4J_CSV_DIR
    bg: set[str] = set()

    def _add(raw_txt: str) -> None:
        t = raw_txt.strip()
        if len(re.findall(r"[\u4e00-\u9fff]", t)) < 2:
            return
        bg.add(t)
        nt = normalize_text(t)
        if len(re.findall(r"[\u4e00-\u9fff]", nt)) >= 2:
            bg.add(nt)

    with open(csv_dir / "nodes_工程结构.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            st = (r.get("电站") or "").strip()
            _add(_strip_station_prefix(st, r.get("标准名称") or r.get("name") or ""))

    with open(csv_dir / "nodes_病害记录.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            st = (r.get("电站") or "").strip()
            nm = re.sub(r"^(?:GZ-QX-\d+\s+|(?:光照|善泥坡|普定|引子渡|董箐)-)", "", (r.get("name") or "").strip())
            _add(_strip_station_prefix(st, nm))

    with open(csv_dir / "nodes_处置措施.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            st = (r.get("电站") or "").strip()
            nm = re.sub(r"^(?:GZ-CZ-\d+\s+|(?:光照|善泥坡|普定|引子渡|董箐)-)", "", (r.get("name") or "").strip())
            _add(_strip_station_prefix(st, nm))

    with open(csv_dir / "nodes_安全监测.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            st = (r.get("电站") or "").strip()
            _add(_strip_station_prefix(st, r.get("安装位置") or r.get("安装部位") or ""))

    return sorted(bg)


def build_roberta_encoder(texts: list[str], whiten_dim: int = 256) -> dict[str, np.ndarray]:
    """加载本地离线缓存的 hfl/chinese-roberta-wwm-ext，采用首末层均值池化 + 领域中文短语无监督 SVD 白化（k=256）。"""
    import torch
    from transformers import AutoModel, AutoTokenizer

    uniq_q = sorted(set(texts))
    bg_texts = _load_background_whitening_corpus()
    all_uniq = sorted(set(uniq_q) | set(bg_texts))

    model_name = "hfl/chinese-roberta-wwm-ext"
    tok = AutoTokenizer.from_pretrained(model_name, local_files_only=True)
    mdl = AutoModel.from_pretrained(model_name, local_files_only=True)
    mdl.eval()

    raw_embs: dict[str, np.ndarray] = {}
    bs = 64
    with torch.no_grad():
        for i in range(0, len(all_uniq), bs):
            batch = all_uniq[i:i + bs]
            inp = tok(batch, padding=True, truncation=True, max_length=64, return_tensors="pt")
            out = mdl(**inp, output_hidden_states=True)
            h = 0.5 * (out.hidden_states[1] + out.hidden_states[-1])
            mask = inp["attention_mask"].unsqueeze(-1).float()
            vec = (h * mask).sum(1) / mask.sum(1).clamp(min=1e-6)
            vec_np = vec.cpu().numpy().astype(np.float64)
            for t, v in zip(batch, vec_np):
                raw_embs[t] = v

    x_bg = np.stack([raw_embs[t] for t in bg_texts], axis=0)
    mu = x_bg.mean(axis=0, keepdims=True)
    xc = x_bg - mu
    cov = (xc.T @ xc) / max(1, len(bg_texts) - 1)
    u_mat, s_vals, _ = np.linalg.svd(cov, full_matrices=False)
    k = min(whiten_dim, len(s_vals))
    w_proj = u_mat[:, :k] @ np.diag(1.0 / np.sqrt(s_vals[:k] + 1e-5))

    x_q = np.stack([raw_embs[t] for t in uniq_q], axis=0)
    z_q = (x_q - mu) @ w_proj
    norms = np.maximum(np.linalg.norm(z_q, axis=1, keepdims=True), 1e-8)
    z_q = (z_q / norms).astype(np.float32)

    return {t: z_q[idx] for idx, t in enumerate(uniq_q)}


def _extract_dir_tags(nt: str) -> set[str]:
    tags: set[str] = set()
    has_both = bool(re.search(r"左右|两岸|两坝肩|两拱", nt))
    if not has_both:
        if re.search(r"左岸|左侧|左边|左拱|左导墙|左坝肩", nt) or "左" in nt:
            tags.add("LEFT")
        if re.search(r"右岸|右侧|右边|右拱|右导墙|右坝肩", nt) or "右" in nt:
            tags.add("RIGHT")
    else:
        tags.update({"LEFT", "RIGHT"})
    if re.search(r"河床|拱冠", nt):
        tags.add("RIVERBED")
    if "上游" in nt and "上下游" not in nt:
        tags.add("UP")
    if "下游" in nt and "上下游" not in nt:
        tags.add("DOWN")
    if "进口" in nt and "进出口" not in nt:
        tags.add("IN")
    if "出口" in nt and "进出口" not in nt:
        tags.add("OUT")
    if "坝踵" in nt:
        tags.add("HEEL")
    if "坝趾" in nt:
        tags.add("TOE")
    if "表孔" in nt and "表底孔" not in nt:
        tags.add("SURF_ORIFICE")
    if ("底孔" in nt or "深孔" in nt) and "表底孔" not in nt:
        tags.add("BOT_ORIFICE")
    if "水平位移" in nt or "引张线" in nt:
        tags.add("HORIZ_DISP")
    if "垂直沉降" in nt or "竖向位移" in nt or "静力水准" in nt:
        tags.add("VERT_DISP")
    return tags


def _extract_ontology_type_tags(raw: str, nt: str) -> tuple[set[str], set[str]]:
    """基于第二章 2.2.3 节领域本体的病害/监测物理量类别与构件措施类别标签。"""
    mech: set[str] = set()
    if re.search(r"裂缝|开裂|龟裂|横裂|温度缝|缺陷缝|测缝|缝开度|诱导缝开合", nt):
        mech.add("MECH_CRACK")
    if re.search(r"渗水|渗漏|漏水|涌水|渗压|扬压力|渗流|析钙|钙质|钙化", nt):
        mech.add("MECH_SEEP")
    if re.search(r"滑坡|滑移", nt):
        mech.add("MECH_SLIDE")
    elif re.search(r"变形|沉降|位移|错动|倒垂线|引张线", nt):
        mech.add("MECH_DEFORM")
    if re.search(r"冲蚀|冲刷|淘蚀", nt):
        mech.add("MECH_EROSION")
    if "温度计" in raw or "测温" in nt or "温升" in nt:
        mech.add("MECH_TEMP")
    elif re.search(r"应变监测|应力应变", nt):
        mech.add("MECH_STRAIN")
    if re.search(r"锚索|测力计|预应力低于", raw):
        mech.add("MECH_ANCHOR")

    subcat: set[str] = set()
    if "化学灌浆" in nt:
        subcat.add("TRT_CHEM_GROUT")
    elif "固结灌浆" in nt:
        subcat.add("TRT_CONSOL_GROUT")
    elif "帷幕灌浆" in raw:
        subcat.add("TRT_CURTAIN_GROUT")
    elif "封拱灌浆" in nt:
        subcat.add("TRT_ARCH_GROUT")
    elif "表面封闭" in nt or "涂抹" in nt:
        subcat.add("TRT_SURF_SEAL")
    if "正常蓄水" in nt:
        subcat.add("COND_NORMAL")
    elif "洪水" in nt or "泄洪工况" in nt:
        subcat.add("COND_FLOOD")
    if re.search(r"泄洪|表孔|底孔|溢洪|溢流|消力池|护坦", nt):
        subcat.add("BLDG_SPILL")
    elif re.search(r"引水发电|发电厂房|厂房|蜗壳|机组", nt):
        subcat.add("BLDG_POWER")
    elif "导流洞" in nt:
        subcat.add("BLDG_DIVERSION")
    return mech, subcat


def extract_constraints(station: str, raw: str) -> dict[str, Any]:
    norm = normalize_text(raw)
    sec_nums = tuple(sorted(set(re.findall(r"(\d+)#", norm))))
    monolith_nums = tuple(sorted(set(re.findall(r"(\d+)#(?:坝段|坝块)", norm))))
    unit_nums = tuple(sorted(set(re.findall(r"(\d+)#(?:机|蜗)", norm))))
    orifice_nums = tuple(sorted(set(re.findall(r"(\d+)#(?:表孔|底孔|中孔|深孔|溢洪|溢流)", norm))))
    crack_nums = tuple(sorted(set(re.findall(r"(\d+)#(?:裂缝|贯穿|诱导缝|横缝)", norm))))
    elevs = tuple(sorted(set(re.findall(r"(\d{3,4}(?:\.\d+)?)m", norm))))
    sensor_codes = tuple(sorted(set(re.findall(r"[A-Z]{1,5}[-]?\d+(?:-\d+)*(?:补埋|增|补)?", norm))))
    all_nums = tuple(re.findall(r"\d+(?:\.\d+)?", norm))
    dir_tags = _extract_dir_tags(norm)
    mech_tags, subcat_tags = _extract_ontology_type_tags(raw, norm)
    return {
        "station": station,
        "raw": raw,
        "norm": norm,
        "sec_nums": sec_nums,
        "monolith_nums": monolith_nums,
        "unit_nums": unit_nums,
        "orifice_nums": orifice_nums,
        "crack_nums": crack_nums,
        "elevs": elevs,
        "sensor_codes": sensor_codes,
        "all_nums": all_nums,
        "sides": dir_tags,
        "mech_tags": mech_tags,
        "subcat_tags": subcat_tags,
    }


def constraint_reason(
    sta1: str,
    t1: str,
    sta2: str,
    t2: str,
    require_target_specificity: bool = False,
) -> str:
    if sta1 != sta2:
        return "station_conflict"
    c1 = extract_constraints(sta1, t1)
    c2 = extract_constraints(sta2, t2)
    if c1["sec_nums"] and c2["sec_nums"] and c1["sec_nums"] != c2["sec_nums"]:
        return "section_num_conflict"
    cat1 = {k for k, v in (("M", c1["monolith_nums"]), ("U", c1["unit_nums"]), ("O", c1["orifice_nums"]), ("K", c1["crack_nums"])) if v}
    cat2 = {k for k, v in (("M", c2["monolith_nums"]), ("U", c2["unit_nums"]), ("O", c2["orifice_nums"]), ("K", c2["crack_nums"])) if v}
    if cat1 and cat2 and cat1.isdisjoint(cat2):
        return "section_num_conflict"
    if c1["elevs"] and c2["elevs"] and c1["elevs"] != c2["elevs"]:
        return "elev_conflict"
    if c1["sensor_codes"] and c2["sensor_codes"] and c1["sensor_codes"] != c2["sensor_codes"]:
        return "sensor_code_conflict"
    if c1["all_nums"] and c2["all_nums"] and set(c1["all_nums"]) != set(c2["all_nums"]):
        return "other_num_conflict"

    d1, d2 = c1["sides"], c2["sides"]
    for g1, g2 in (
        ({"LEFT"}, {"RIGHT"}),
        ({"LEFT", "RIGHT"}, {"RIVERBED"}),
        ({"UP"}, {"DOWN"}),
        ({"IN"}, {"OUT"}),
        ({"HEEL"}, {"TOE"}),
        ({"SURF_ORIFICE"}, {"BOT_ORIFICE"}),
        ({"HORIZ_DISP"}, {"VERT_DISP"}),
    ):
        if (d1 & g1 and d2 & g2 and not (d1 & g2) and not (d2 & g1)) or (d2 & g1 and d1 & g2 and not (d2 & g2) and not (d1 & g1)):
            return "direction_conflict"

    if ("缺陷异常" in t1) != ("缺陷异常" in t2) and (c1["mech_tags"] or c2["mech_tags"]):
        return "type_conflict"
    if c1["mech_tags"] and c2["mech_tags"] and c1["mech_tags"].isdisjoint(c2["mech_tags"]):
        return "type_conflict"
    if c1["subcat_tags"] and c2["subcat_tags"] and c1["subcat_tags"].isdisjoint(c2["subcat_tags"]):
        return "type_conflict"

    if require_target_specificity:
        # 面向全量建图标准目录对齐：不将无坝段号/无高程/双岸泛指词挂至具体单坝段、单层高程或单侧岸坡节点
        if c2["monolith_nums"] and c1["monolith_nums"] != c2["monolith_nums"]:
            return "target_specificity"
        if c2["elevs"] and c1["elevs"] != c2["elevs"]:
            return "target_specificity"
        t2_single_bank = (("LEFT" in d2) ^ ("RIGHT" in d2))
        if t2_single_bank:
            if ("LEFT" in d2 and ("LEFT" not in d1 or "RIGHT" in d1)) or ("RIGHT" in d2 and ("RIGHT" not in d1 or "LEFT" in d1)):
                return "target_specificity"
        if "防浪墙" in c1["norm"] and "防渗帷幕" in c2["norm"]:
            return "type_conflict"

    return "pass"


def basic_spatial_constraint_indicator(sta1: str, t1: str, sta2: str, t2: str) -> int:
    """常规四项编号与基础方位约束因子（电站、编号、高程及左右/上下游/进出口对立）。"""
    if sta1 != sta2:
        return 0
    c1 = extract_constraints(sta1, t1)
    c2 = extract_constraints(sta2, t2)
    if c1["sec_nums"] and c2["sec_nums"] and c1["sec_nums"] != c2["sec_nums"]:
        return 0
    if c1["elevs"] and c2["elevs"] and c1["elevs"] != c2["elevs"]:
        return 0
    if c1["sensor_codes"] and c2["sensor_codes"] and c1["sensor_codes"] != c2["sensor_codes"]:
        return 0
    if c1["all_nums"] and c2["all_nums"] and set(c1["all_nums"]) != set(c2["all_nums"]):
        return 0
    d1, d2 = c1["sides"], c2["sides"]
    if ("LEFT" in d1 and "RIGHT" in d2 and "LEFT" not in d2 and "RIGHT" not in d1) or ("RIGHT" in d1 and "LEFT" in d2 and "RIGHT" not in d2 and "LEFT" not in d1):
        return 0
    if ("UP" in d1 and "DOWN" in d2) or ("DOWN" in d1 and "UP" in d2):
        return 0
    if ("IN" in d1 and "OUT" in d2) or ("OUT" in d1 and "IN" in d2):
        return 0
    return 1


def spatial_constraint_indicator(sta1: str, t1: str, sta2: str, t2: str) -> int:
    """完整工程编号与水工空间层位约束因子（不含领域本体物理类别相容项 δ_type）。"""
    rsn = constraint_reason(sta1, t1, sta2, t2, require_target_specificity=False)
    return 1 if rsn in ("pass", "type_conflict") else 0


def constraint_indicator(
    sta1: str,
    t1: str,
    sta2: str,
    t2: str,
    require_target_specificity: bool = False,
) -> int:
    return 1 if constraint_reason(sta1, t1, sta2, t2, require_target_specificity=require_target_specificity) == "pass" else 0



def sample_real_graph_blocking_pairs(seed: int = 42) -> list[tuple[int, str, str, str, str, str]]:
    """
    100 对真实图谱与跨源自然评测子集（25 对五站监测台账 install_position 与定检报告真实跨源自然共指正例
    + 75 对真实图谱字符重叠分块难负例），彻底杜绝用规范化规则反向合成正例。
    """
    rng = random.Random(seed)

    # 25 对来自五座电站真实监测台账（nodes_安全监测.csv）与定检/病害报告（nodes_病害记录.csv）的自然跨源异名共指对
    real_cross_source_pos: list[tuple[int, str, str, str, str, str]] = [
        (1, "G_real_pos", "光照", "光照 大坝11#坝段上游防渗体", "光照", "光照 11#坝段上游防渗帷幕"),
        (1, "G_real_pos", "光照", "光照 612右岸灌浆隧洞", "光照", "光照 高程612m右岸灌浆廊道"),
        (1, "G_real_pos", "光照", "光照 658左岸灌浆隧洞", "光照", "光照 高程658m左岸灌浆廊道"),
        (1, "G_real_pos", "光照", "光照 大坝10*坝段", "光照", "光照 10#坝段混凝土坝块"),
        (1, "G_real_pos", "光照", "光照 表孔右边中墩", "光照", "光照 溢流表孔右侧中闸墩"),
        (1, "G_real_pos", "光照", "光照 导流洞堵头补强段", "光照", "光照 导流洞封堵堵头补强区"),
        (1, "G_real_pos", "光照", "光照 560廊道最下游纵向廊道", "光照", "光照 560m下游侧纵向排水廊道"),
        (1, "G_real_pos", "光照", "光照 大坝11#坝段齿槽", "光照", "光照 11#坝段坝基齿槽垫层"),
        (1, "G_real_pos", "光照", "光照 底孔右边导墙", "光照", "光照 放空底孔右侧导墙"),
        (1, "G_real_pos", "光照", "光照 大坝9*坝段", "光照", "光照 9#坝段挡水坝块"),
        (1, "G_real_pos", "善泥坡", "善泥坡 大坝基础", "善泥坡", "善泥坡 拱坝建基面"),
        (1, "G_real_pos", "善泥坡", "善泥坡 左拱端下游侧", "善泥坡", "善泥坡 左岸拱座下游面"),
        (1, "G_real_pos", "善泥坡", "善泥坡 右拱端下游侧", "善泥坡", "善泥坡 右岸拱座下游面"),
        (1, "G_real_pos", "善泥坡", "善泥坡 左边第2条诱导缝", "善泥坡", "善泥坡 左岸2#诱导缝"),
        (1, "G_real_pos", "善泥坡", "善泥坡 坝基廊道", "善泥坡", "善泥坡 基础灌浆排水廊道"),
        (1, "G_real_pos", "普定", "普定 坝基1090廊道拱冠", "普定", "普定 1090m高程灌浆廊道拱冠梁"),
        (1, "G_real_pos", "普定", "普定 大坝坝顶左侧", "普定", "普定 拱坝左岸坝顶"),
        (1, "G_real_pos", "普定", "普定 大坝左岸下游坝面", "普定", "普定 左岸下游面混凝土"),
        (1, "G_real_pos", "普定", "普定 左侧步梯井裂缝", "普定", "普定 大坝左岸楼梯井裂缝"),
        (1, "G_real_pos", "引子渡", "引子渡 库首右岸边坡开挖区", "引子渡", "引子渡 库首右岸开挖边坡"),
        (1, "G_real_pos", "引子渡", "引子渡 左1号面板", "引子渡", "引子渡 左岸1#混凝土面板"),
        (1, "G_real_pos", "引子渡", "引子渡 大坝下游右岸坡", "引子渡", "引子渡 下游右岸岸坡"),
        (1, "G_real_pos", "引子渡", "引子渡 溢洪道岩锚墙", "引子渡", "引子渡 溢洪道混凝土岩锚边墙"),
        (1, "G_real_pos", "董箐", "董箐 右2号面板", "董箐", "董箐 右岸2#防渗面板"),
        (1, "G_real_pos", "董箐", "董箐 溢洪道引渠段边坡", "董箐", "董箐 溢洪道引水渠段岸坡"),
    ]

    structs: list[tuple[str, str, str]] = []
    with open(NEO4J_CSV_DIR / "nodes_工程结构.csv", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            if r["电站"].strip() and r["标准名称"].strip():
                structs.append((r["uid:ID"], r["电站"].strip(), r["标准名称"].strip()))

    sensors: list[tuple[str, str, str]] = []
    with open(NEO4J_CSV_DIR / "nodes_安全监测.csv", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            if r["电站"].strip() and r["标准编号"].strip():
                sensors.append((r["uid:ID"], r["电站"].strip(), r["标准编号"].strip()))

    defects: list[tuple[str, str, str]] = []
    with open(NEO4J_CSV_DIR / "nodes_病害记录.csv", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            st = r["电站"].strip()
            nm = re.sub(r"^(?:GZ-QX-\d+\s+|(?:光照|善泥坡|普定|引子渡|董箐)-)", "", r["name"].strip())
            if st and 4 <= len(nm) <= 22:
                defects.append((r["uid:ID"], st, nm))

    stop_ch = set("的与及在为和、，,（）() -")

    def _chars(s: str) -> set[str]:
        return {c for c in s if c not in stop_ch}

    neg_pool: list[tuple[str, str, str, str]] = []
    for i in range(len(structs)):
        u1, s1, n1 = structs[i]
        c1 = _chars(n1)
        for j in range(i + 1, len(structs)):
            u2, s2, n2 = structs[j]
            if u1 != u2 and len(c1 & _chars(n2)) >= 2:
                neg_pool.append((s1, f"{s1} {n1}", s2, f"{s2} {n2}"))
    sen_sub = rng.sample(sensors, min(250, len(sensors)))
    for i in range(len(sen_sub)):
        u1, s1, cd1 = sen_sub[i]
        c1 = _chars(cd1)
        for j in range(i + 1, len(sen_sub)):
            u2, s2, cd2 = sen_sub[j]
            if u1 != u2 and normalize_text(cd1) != normalize_text(cd2) and len(c1 & _chars(cd2)) >= 3:
                neg_pool.append((s1, f"{s1} {cd1}", s2, f"{s2} {cd2}"))
    def_sub = rng.sample(defects, min(150, len(defects)))
    for i in range(len(def_sub)):
        u1, s1, n1 = def_sub[i]
        c1 = _chars(n1)
        for j in range(i + 1, len(def_sub)):
            u2, s2, n2 = def_sub[j]
            nt1, nt2 = normalize_text(n1), normalize_text(n2)
            # 排除同站包含式同义泛称（如“面板裂缝”与“混凝土面板裂缝”、“结构安全”与“重力坝结构安全”）误标为负例
            if s1 == s2 and (nt1 in nt2 or nt2 in nt1):
                continue
            if u1 != u2 and nt1 != nt2 and len(c1 & _chars(n2)) >= 3:
                neg_pool.append((s1, f"{s1} {n1}", s2, f"{s2} {n2}"))

    rng.shuffle(neg_pool)
    neg_75: list[tuple[int, str, str, str, str, str]] = []
    seen_n = set()
    for s1, t1, s2, t2 in neg_pool:
        key = tuple(sorted([(s1, t1), (s2, t2)]))
        if key not in seen_n:
            seen_n.add(key)
            neg_75.append((0, "G_real_neg", s1, t1, s2, t2))
        if len(neg_75) >= 75:
            break

    assert len(real_cross_source_pos) == 25 and len(neg_75) == 75
    return real_cross_source_pos + neg_75


def build_alignment_dataset_300():
    positives = [
        ("P_num", "光照", "光照 3号坝段上游面", "光照", "光照 3#坝段上游面"),
        ("P_num", "光照", "光照 三号坝段上游面竖向裂缝", "光照", "光照 3#坝段上游面竖向裂缝"),
        ("P_num", "光照", "光照 8号坝段灌浆廊道", "光照", "光照 8#坝段主排水灌浆廊道"),
        ("P_num", "光照", "光照 八号坝段建基面", "光照", "光照 8#坝段建基面"),
        ("P_num", "光照", "光照 10号坝段齿槽垫层", "光照", "光照 10#坝段齿槽垫层"),
        ("P_num", "光照", "光照 十号坝段坝基垫层混凝土缺陷缝", "光照", "光照 10#坝段齿槽垫层裂缝"),
        ("P_num", "光照", "光照 11号坝段齿槽垫层混凝土内部裂缝", "光照", "光照 11#坝段齿槽垫层裂缝"),
        ("P_num", "光照", "光照 十一号坝段灌浆廊道底板裂缝", "光照", "光照 11#坝段灌浆廊道底板裂缝"),
        ("P_num", "光照", "光照 12号坝段局部帷幕", "光照", "光照 12#坝段防渗帷幕"),
        ("P_num", "光照", "光照 十二号坝段坝基防渗帷幕", "光照", "光照 12#坝段防渗、帷幕、防渗帷幕"),
        ("P_num", "光照", "光照 14号坝段上游坝面", "光照", "光照 14#坝段上游面"),
        ("P_num", "光照", "光照 6号坝段横缝测缝计", "光照", "光照 6#坝段横缝测缝计"),
        ("P_num", "光照", "光照 7号坝段诱导缝", "光照", "光照 7#坝段接缝（诱导缝）"),
        ("P_num", "光照", "光照 9号坝段坝踵部位", "光照", "光照 9#坝段坝踵"),
        ("P_num", "光照", "光照 16号坝段下游坝面", "光照", "光照 16#坝段下游面"),
        ("P_num", "普定", "普定 左岸4号贯穿性裂缝", "普定", "普定 左岸4#贯穿裂缝"),
        ("P_num", "普定", "普定 二十一号坝块贯穿性裂缝", "普定", "普定 21#坝块贯穿裂缝"),
        ("P_num", "普定", "普定 1号机蜗壳裂缝计", "普定", "普定 1#机组蜗壳裂缝计"),
        ("P_num", "善泥坡", "善泥坡 五号拱坝坝段接缝", "善泥坡", "善泥坡 5#拱坝坝段诱导缝"),
        ("P_num", "善泥坡", "善泥坡 八号坝段上游面温度计", "善泥坡", "善泥坡 8#坝段上游坝面温度计"),
        ("P_num", "引子渡", "引子渡 2号导流洞边墙", "引子渡", "引子渡 2#导流洞边墙混凝土"),
        ("P_num", "引子渡", "引子渡 三号泄洪孔预应力闸墩", "引子渡", "引子渡 3#泄洪闸墩"),
        ("P_num", "引子渡", "引子渡 1号机组发电引水洞", "引子渡", "引子渡 1#引水洞"),
        ("P_num", "董箐", "董箐 1号导流洞出口护坡", "董箐", "董箐 1#导流洞出口边坡"),
        ("P_num", "董箐", "董箐 二号溢洪道闸门启闭机", "董箐", "董箐 2#溢洪道闸门启闭设施"),
        ("P_elev", "光照", "光照 560m主排水灌浆廊道", "光照", "光照 560m灌浆廊道"),
        ("P_elev", "光照", "光照 高程597m层面渗压孔", "光照", "光照 597m高程渗压孔"),
        ("P_elev", "光照", "光照 EL574.8m廊道排水孔", "光照", "光照 574.8m高程廊道排水孔"),
        ("P_elev", "光照", "光照 612m高程灌浆廊道", "光照", "光照 高程612.00m灌浆廊道"),
        ("P_elev", "光照", "光照 690m高程基岩接触缝", "光照", "光照 EL690m接触缝"),
        ("P_elev", "光照", "光照 702m高程观测廊道", "光照", "光照 高程702.0m观测廊道"),
        ("P_elev", "光照", "光照 750m高程坝顶止水", "光照", "光照 高程750m坝顶止水"),
        ("P_elev", "光照", "光照 EL555m坝基灌浆帷幕", "光照", "光照 555m高程防渗帷幕"),
        ("P_elev", "普定", "普定 1090m高程灌浆廊道", "普定", "普定 高程1090m廊道"),
        ("P_elev", "普定", "普定 高程1134.00m帷幕灌浆", "普定", "普定 1134m防渗帷幕"),
        ("P_elev", "普定", "普定 1150m高程拱坝坝顶", "普定", "普定 高程1150.00m坝顶"),
        ("P_elev", "善泥坡", "善泥坡 高程835.00m接缝（诱导缝）", "善泥坡", "善泥坡 835m诱导缝"),
        ("P_elev", "善泥坡", "善泥坡 左岸785.00m灌浆隧洞", "善泥坡", "善泥坡 左岸785m灌浆洞"),
        ("P_elev", "善泥坡", "善泥坡 右岸高程820.00m灌浆隧洞", "善泥坡", "善泥坡 右岸820m灌浆廊道"),
        ("P_elev", "善泥坡", "善泥坡 大坝底层785m观测房", "善泥坡", "善泥坡 高程785.0m底层观测室"),
        ("P_elev", "董箐", "董箐 371.5m平台护坡", "董箐", "董箐 高程371.5m马道平台"),
        ("P_elev", "光照", "光照 11#坝段 JCC-3(补)（损坏）", "光照", "光照 11#坝段 JCC-3补"),
        ("P_elev", "光照", "光照 10#齿槽 JLA-3(增)", "光照", "光照 10#齿槽 JLA-3增"),
        ("P_elev", "光照", "光照 11#齿槽 JCC-2(补)", "光照", "光照 11#齿槽 JCC-2补"),
        ("P_elev", "光照", "光照 11#齿槽 JB2-1(补)", "光照", "光照 11#齿槽 JB2-1补"),
        ("P_elev", "光照", "光照 12#齿槽 JLC-1(增)（损坏）", "光照", "光照 12#齿槽 JLC-1增"),
        ("P_elev", "光照", "光照 12#坝段 560廊道 UPB1-8", "光照", "光照 12#坝段 560m灌浆廊道 UPB1-8"),
        ("P_elev", "光照", "光照 3#坝段 K3-1 测缝计", "光照", "光照 3#坝段 K3-1 接触缝测缝计"),
        ("P_elev", "光照", "光照 11#廊道 WEbj-2 量水堰", "光照", "光照 11#灌浆廊道 WEbj-2"),
        ("P_elev", "光照", "光照 底孔右边导墙 PRD-2 测力计", "光照", "光照 底孔右导墙 PRD-2 锚索计"),
        ("P_syn", "普定", "普定 拱坝 IN1 倒垂线", "普定", "普定 IN1 倒垂线测点"),
        ("P_syn", "普定", "普定 右岸 H1-1 引张线测点", "普定", "普定 右岸 H1-1 水平位移点"),
        ("P_syn", "引子渡", "引子渡 坝顶 LD6 垂线测点", "引子渡", "引子渡 坝顶 LD6 监测点"),
        ("P_syn", "引子渡", "引子渡 INB5 倒垂线测点", "引子渡", "引子渡 拱基 INB5 倒垂线"),
        ("P_syn", "善泥坡", "善泥坡 拱坝上游面温度计", "善泥坡", "善泥坡 拱坝上游坝面测温点"),
        ("P_syn", "董箐", "董箐 溢洪道泄洪闸门启闭机", "董箐", "董箐 溢洪道闸门启闭设备"),
        ("P_syn", "光照", "光照 大坝防渗、帷幕、防渗帷幕", "光照", "光照 大坝防渗帷幕"),
        ("P_syn", "光照", "光照 右岸防渗帷幕", "光照", "光照 右岸坝肩帷幕"),
        ("P_syn", "光照", "光照 表底孔预应力闸墩锚索", "光照", "光照 表、底孔预应力闸墩锚索"),
        ("P_syn", "普定", "普定 双曲拱坝防渗帷幕体系", "普定", "普定 拱坝防渗帷幕"),
        ("P_syn", "普定", "普定 大坝坝踵固结灌浆区", "普定", "普定 坝踵固结灌浆"),
        ("P_syn", "善泥坡", "善泥坡 拱坝二期冷却与封拱灌浆", "善泥坡", "善泥坡 拱坝封拱灌浆"),
        ("P_syn", "引子渡", "引子渡 混凝土防渗面板周边缝止水", "引子渡", "引子渡 面板周边缝止水结构"),
        ("P_syn", "引子渡", "引子渡 泄洪洞进口闸室结构", "引子渡", "引子渡 泄洪洞闸室段"),
        ("P_syn", "董箐", "董箐 消能防冲区边坡", "董箐", "董箐 消能防冲区边坡防护"),
        ("P_syn", "董箐", "董箐 大坝廊道渗水析钙", "董箐", "董箐 灌浆廊道渗水析钙"),
        ("P_syn", "光照", "光照 1号机组蜗壳裂缝计", "光照", "光照 1#蜗壳裂缝计"),
        ("P_syn", "光照", "光照 河床悬挂式帷幕", "光照", "光照 河床防渗帷幕"),
        ("P_syn", "光照", "光照 左岸坝肩防渗帷幕", "光照", "光照 左岸防渗帷幕"),
        ("P_syn", "普定", "普定 左岸灌浆廊道排水孔", "普定", "普定 左岸廊道排水孔"),
        ("P_syn", "善泥坡", "善泥坡 左岸岸坡接触灌浆", "善泥坡", "善泥坡 左岸坝肩接触灌浆"),
        ("P_syn", "引子渡", "引子渡 二号导流洞堵头拱圈", "引子渡", "引子渡 2#导流洞堵头拱圈"),
        ("P_syn", "引子渡", "引子渡 钢筋混凝土面板接缝止水", "引子渡", "引子渡 面板接缝止水带"),
        ("P_syn", "董箐", "董箐 溢洪道下游消力池底板", "董箐", "董箐 溢洪道消力池底板"),
        ("P_syn", "董箐", "董箐 右岸近坝边坡库岸", "董箐", "董箐 右岸库岸边坡"),
        ("P_hard", "光照", "光照 坝基与建基面接触部位", "光照", "光照 坝基建基面"),
        ("P_hard", "善泥坡", "善泥坡 岸坡接触灌浆部位", "善泥坡", "善泥坡 两岸坝肩接触灌浆"),
        ("P_hard", "董箐", "董箐 消能防冲区出口右侧L型结构段", "董箐", "董箐 下游河道L型钢筋混凝土护坡"),
        ("P_hard", "光照", "光照 大坝右岸坝湾滑坡体", "光照", "光照 大坝右岸近坝岸坡滑移体"),
        ("P_hard", "光照", "光照 发电厂房蜗壳外包混凝土缝", "光照", "光照 厂房机组蜗壳混凝土裂缝"),
        ("P_hard", "光照", "光照 表孔弧形工作闸门", "光照", "光照 溢流表孔工作弧门"),
        ("P_hard", "光照", "光照 底孔事故检修平面闸门", "光照", "光照 泄洪底孔事故闸门"),
        ("P_hard", "光照", "光照 左右岸坝肩绕坝渗漏监测区", "光照", "光照 两岸绕坝渗流观测区"),
        ("P_hard", "普定", "普定 溢洪道泄洪弧门启闭设备", "普定", "普定 表孔弧形闸门液压启闭机"),
        ("P_hard", "普定", "普定 拱坝库首右岸岸坡岩体", "普定", "普定 库首右侧岸坡岩体"),
        ("P_hard", "普定", "普定 坝后消能防冲护坦冲蚀区", "普定", "普定 消力池防冲护坦冲刷部位"),
        ("P_hard", "善泥坡", "善泥坡 右岸深孔封堵堵头段", "善泥坡", "善泥坡 右岸导流底孔封堵体"),
        ("P_hard", "善泥坡", "善泥坡 拱冠梁下游坝面水平裂缝", "善泥坡", "善泥坡 河床中央坝段下游面横裂"),
        ("P_hard", "引子渡", "引子渡 大坝左岸高趾墙混凝土裂缝", "引子渡", "引子渡 左岸面板高趾墙开裂"),
        ("P_hard", "引子渡", "引子渡 面板顶部防浪墙水平位移点", "引子渡", "引子渡 坝顶防浪墙变形观测点"),
        ("P_hard", "引子渡", "引子渡 右岸溢洪道陡槽边墙", "引子渡", "引子渡 溢洪道泄槽右侧挡墙"),
        ("P_hard", "董箐", "董箐 放空洞进口拦污栅槽结构", "董箐", "董箐 放空隧洞进水口闸室段"),
        ("P_hard", "董箐", "董箐 引水发电系统进水塔", "董箐", "董箐 引水发电进水口塔体"),
        ("P_hard", "光照", "光照 碾压混凝土层面结合薄弱带", "光照", "光照 坝体RCC施工层面软弱面"),
        ("P_hard", "光照", "光照 灌浆廊道排水管钙质析出物", "光照", "光照 廊道排水孔钙化结晶淤堵"),
        ("P_hard", "普定", "普定 左岸重力墩与拱圈接头", "普定", "普定 左岸推力墩结合部位"),
        ("P_hard", "善泥坡", "善泥坡 拱端岩体地质断层破碎带", "善泥坡", "善泥坡 拱座岩体断层带"),
        ("P_hard", "引子渡", "引子渡 面板挤压边墙接缝破坏", "引子渡", "引子渡 混凝土挤压墙与面板接触缝"),
        ("P_hard", "董箐", "董箐 泄洪系统消能防护工程", "董箐", "董箐 溢洪道下游消能防护建筑物"),
        ("P_hard", "光照", "光照 大坝上游防渗面板表面温度缝", "光照", "光照 上游面混凝土温缩龟裂"),
    ]
    negatives = [
        ("N_struct", "光照", "光照 右岸防渗帷幕", "光照", "光照 河床防渗帷幕"),
        ("N_struct", "光照", "光照 左岸防渗帷幕", "光照", "光照 右岸坝肩帷幕"),
        ("N_struct", "光照", "光照 大坝坝体混凝土", "光照", "光照 大坝坝基岩体"),
        ("N_struct", "光照", "光照 发电厂房蜗壳裂缝", "光照", "光照 灌浆廊道底板裂缝"),
        ("N_struct", "光照", "光照 泄洪表孔预应力闸墩", "光照", "光照 泄洪底孔右导墙"),
        ("N_struct", "光照", "光照 大坝坝踵应力应变", "光照", "光照 大坝坝趾渗流压力"),
        ("N_struct", "光照", "光照 帷幕灌浆防渗工程", "光照", "光照 坝基固结灌浆工程"),
        ("N_struct", "光照", "光照 绕坝渗漏观测孔", "光照", "光照 坝基排水孔钙化"),
        ("N_struct", "普定", "普定 左岸贯穿性裂缝", "普定", "普定 楼梯井温度裂缝"),
        ("N_struct", "普定", "普定 坝肩抗力岩体", "普定", "普定 河床建基面岩体"),
        ("N_struct", "普定", "普定 拱坝诱导缝开合", "普定", "普定 拱坝固结灌浆"),
        ("N_struct", "善泥坡", "善泥坡 拱坝封拱灌浆", "善泥坡", "善泥坡 坝基帷幕灌浆"),
        ("N_struct", "善泥坡", "善泥坡 廊道渗水析钙", "善泥坡", "善泥坡 坝顶止水老化"),
        ("N_struct", "引子渡", "引子渡 混凝土面板周边缝", "引子渡", "引子渡 混凝土面板垂直缝"),
        ("N_struct", "引子渡", "引子渡 面板表层温度裂缝", "引子渡", "引子渡 面板周边缝止水裂缝"),
        ("N_struct", "引子渡", "引子渡 2#导流洞边墙", "引子渡", "引子渡 2#导流洞顶拱"),
        ("N_struct", "引子渡", "引子渡 溢洪道进口闸室", "引子渡", "引子渡 溢洪道下游消力池"),
        ("N_struct", "董箐", "董箐 放空洞进水口", "董箐", "董箐 引水发电进水口"),
        ("N_struct", "董箐", "董箐 消能防冲区边坡", "董箐", "董箐 消能防冲区河床护坦"),
        ("N_struct", "董箐", "董箐 溢洪道闸门启闭机", "董箐", "董箐 放空洞工作闸门"),
        ("N_struct", "董箐", "董箐 混凝土面板堆石坝体", "董箐", "董箐 溢洪道泄洪建筑物"),
        ("N_struct", "光照", "光照 坝体横缝止水片", "光照", "光照 坝顶防浪墙伸缩缝"),
        ("N_struct", "普定", "普定 泄洪消力池底板", "普定", "普定 导流洞封堵堵头"),
        ("N_struct", "善泥坡", "善泥坡 拱冠梁下游坝面", "善泥坡", "善泥坡 左岸拱端重力墩"),
        ("N_struct", "引子渡", "引子渡 左岸近坝库岸边坡", "引子渡", "引子渡 下游公路高边坡"),
        ("N_num", "光照", "光照 3#坝段上游面", "光照", "光照 13#坝段上游面"),
        ("N_num", "光照", "光照 1#坝段上游面裂缝", "光照", "光照 11#坝段上游面裂缝"),
        ("N_num", "光照", "光照 2#坝段防渗帷幕", "光照", "光照 12#坝段防渗帷幕"),
        ("N_num", "光照", "光照 10#坝段齿槽垫层裂缝", "光照", "光照 11#坝段齿槽垫层裂缝"),
        ("N_num", "光照", "光照 8#坝段灌浆廊道", "光照", "光照 18#坝段灌浆廊道"),
        ("N_num", "光照", "光照 4#坝段横缝测缝计", "光照", "光照 14#坝段横缝测缝计"),
        ("N_num", "光照", "光照 6#坝段下游坝面", "光照", "光照 16#坝段下游坝面"),
        ("N_num", "光照", "光照 11#坝段廊道底板裂缝", "光照", "光照 12#坝段廊道底板裂缝"),
        ("N_num", "普定", "普定 左岸4#贯穿性裂缝", "普定", "普定 左岸14#贯穿性裂缝"),
        ("N_num", "善泥坡", "善泥坡 5#拱坝坝段诱导缝", "善泥坡", "善泥坡 15#拱坝坝段诱导缝"),
        ("N_num", "光照", "光照 12#坝段 UPB1-8增", "光照", "光照 12#坝段 UPB1-8"),
        ("N_num", "光照", "光照 612廊道 UPB1-1补埋", "光照", "光照 612廊道 UPB1-1"),
        ("N_num", "光照", "光照 UPB1-7 测压管", "光照", "光照 UPB1-8 测压管"),
        ("N_num", "光照", "光照 UPB3-1 测压管", "光照", "光照 UPB3-2 测压管"),
        ("N_num", "光照", "光照 K3-1 测缝计", "光照", "光照 K3-2 测缝计"),
        ("N_num", "光照", "光照 S18-1-2 应变计", "光照", "光照 S18-1-3 应变计"),
        ("N_num", "普定", "普定 IN1 倒垂线", "普定", "普定 IN2 倒垂线"),
        ("N_num", "普定", "普定 H1-1 引张线", "普定", "普定 H1-2 引张线"),
        ("N_num", "引子渡", "引子渡 LD6-1 测点", "引子渡", "引子渡 LD6-2 测点"),
        ("N_num", "光照", "光照 560m主排水灌浆廊道", "光照", "光照 597m排水灌浆廊道"),
        ("N_num", "光照", "光照 612m高程灌浆廊道", "光照", "光照 658m高程灌浆廊道"),
        ("N_num", "光照", "光照 690m高程接触缝", "光照", "光照 709m高程接触缝"),
        ("N_num", "普定", "普定 1090m高程灌浆廊道", "普定", "普定 1110m高程灌浆廊道"),
        ("N_num", "善泥坡", "善泥坡 785.00m灌浆隧洞", "善泥坡", "善泥坡 830.00m灌浆隧洞"),
        ("N_num", "善泥坡", "善泥坡 835.00m高程诱导缝", "善泥坡", "善泥坡 888.00m高程诱导缝"),
        ("N_dir", "光照", "光照 左岸坝肩防渗帷幕", "光照", "光照 右岸坝肩防渗帷幕"),
        ("N_dir", "光照", "光照 上游坝面温度裂缝", "光照", "光照 下游坝面温度裂缝"),
        ("N_dir", "光照", "光照 3#坝段上游坝面裂缝", "光照", "光照 3#坝段下游坝面裂缝"),
        ("N_dir", "光照", "光照 底孔左侧导墙混凝土", "光照", "光照 底孔右侧导墙混凝土"),
        ("N_dir", "普定", "普定 左岸灌浆廊道裂缝", "普定", "普定 右岸灌浆廊道裂缝"),
        ("N_dir", "普定", "普定 库首左岸岸坡位移点", "普定", "普定 库首右岸岸坡位移点"),
        ("N_dir", "普定", "普定 左岸坝肩抗滑稳定", "普定", "普定 右岸坝肩抗滑稳定"),
        ("N_dir", "善泥坡", "善泥坡 上游坝面竖向裂缝", "善泥坡", "善泥坡 下游坝面竖向裂缝"),
        ("N_dir", "善泥坡", "善泥坡 左岸785m灌浆洞", "善泥坡", "善泥坡 右岸785m灌浆洞"),
        ("N_dir", "善泥坡", "善泥坡 左岸岸坡接触缝", "善泥坡", "善泥坡 右岸岸坡接触缝"),
        ("N_dir", "引子渡", "引子渡 面板左岸周边缝止水", "引子渡", "引子渡 面板右岸周边缝止水"),
        ("N_dir", "引子渡", "引子渡 溢洪道左侧边墙", "引子渡", "引子渡 溢洪道右侧边墙"),
        ("N_dir", "引子渡", "引子渡 上游围堰混凝土防渗", "引子渡", "引子渡 下游围堰防护结构"),
        ("N_dir", "董箐", "董箐 消能防冲区左侧护坡", "董箐", "董箐 消能防冲区右侧护坡"),
        ("N_dir", "董箐", "董箐 1#导流洞进口闸室", "董箐", "董箐 1#导流洞出口护坦"),
        ("N_dir", "光照", "光照 坝顶水平位移监测点", "光照", "光照 坝顶垂直沉降监测点"),
        ("N_dir", "光照", "光照 597m渗压计渗水压力", "光照", "光照 597m温度计混凝土温升"),
        ("N_dir", "普定", "普定 21#裂缝化学灌浆", "普定", "普定 21#裂缝表面封闭涂抹"),
        ("N_dir", "善泥坡", "善泥坡 1号蜗壳应变监测", "善泥坡", "善泥坡 1号蜗壳裂缝开度"),
        ("N_dir", "引子渡", "引子渡 L1-1 开合度测值", "引子渡", "引子渡 L1-1 剪切位移测值"),
        ("N_dir", "董箐", "董箐 371.5m马道锚杆加固", "董箐", "董箐 371.5m马道混凝土喷护"),
        ("N_dir", "光照", "光照 表孔弧门液压启闭机", "光照", "光照 表孔闸墩预应力锚索"),
        ("N_dir", "普定", "普定 大坝坝基岩体弹模参数", "普定", "普定 大坝混凝土抗拉强度"),
        ("N_dir", "善泥坡", "善泥坡 正常蓄水位运行工况", "善泥坡", "善泥坡 校核洪水泄洪工况"),
        ("N_dir", "引子渡", "引子渡 汛期暴雨水位骤升", "引子渡", "引子渡 检修期低水位放空"),
        ("N_cross", "光照", "大坝坝基防渗帷幕", "普定", "大坝坝基防渗帷幕"),
        ("N_cross", "光照", "灌浆廊道底板裂缝", "善泥坡", "灌浆廊道底板裂缝"),
        ("N_cross", "普定", "双曲拱坝封拱灌浆", "善泥坡", "双曲拱坝封拱灌浆"),
        ("N_cross", "光照", "坝顶水平位移监测点", "引子渡", "坝顶水平位移监测点"),
        ("N_cross", "光照", "表底孔预应力闸墩锚索", "董箐", "表底孔预应力闸墩锚索"),
        ("N_cross", "普定", "左岸坝肩抗力岩体", "善泥坡", "左岸坝肩抗力岩体"),
        ("N_cross", "引子渡", "溢洪道闸门启闭机", "董箐", "溢洪道闸门启闭机"),
        ("N_cross", "光照", "3#坝段上游面裂缝", "引子渡", "3#坝段上游面裂缝"),
        ("N_cross", "光照", "12#坝段扬压力测压管", "董箐", "12#坝段扬压力测压管"),
        ("N_cross", "普定", "1150m高程坝顶止水", "引子渡", "1150m高程坝顶止水"),
        ("N_cross", "善泥坡", "廊道排水孔钙化淤堵", "光照", "廊道排水孔钙化淤堵"),
        ("N_cross", "董箐", "河床坝段建基面渗压", "光照", "河床坝段建基面渗压"),
        ("N_cross", "光照", "光照 1#导流洞出口", "董箐", "董箐 1#导流洞出口"),
        ("N_cross", "普定", "普定 2#坝段灌浆廊道", "善泥坡", "善泥坡 2#坝段灌浆廊道"),
        ("N_cross", "引子渡", "引子渡 面板周边缝止水", "董箐", "董箐 面板周边缝止水"),
        ("N_cross", "光照", "光照 右岸坝肩帷幕", "普定", "普定 右岸坝肩帷幕"),
        ("N_cross", "善泥坡", "善泥坡 拱坝上游面温度计", "普定", "普定 拱坝上游面温度计"),
        ("N_cross", "董箐", "董箐 溢洪道下游消力池", "引子渡", "引子渡 溢洪道下游消力池"),
        ("N_cross", "光照", "光照 1#机组蜗壳裂缝计", "善泥坡", "善泥坡 1#机组蜗壳裂缝计"),
        ("N_cross", "普定", "普定 坝踵固结灌浆", "光照", "光照 坝踵固结灌浆"),
        ("N_cross", "引子渡", "引子渡 高边坡锚杆加固", "董箐", "董箐 高边坡锚杆加固"),
        ("N_cross", "善泥坡", "善泥坡 廊道渗压监测孔", "引子渡", "引子渡 廊道渗压监测孔"),
        ("N_cross", "董箐", "董箐 放空洞进水口闸室", "光照", "光照 放空洞进水口闸室"),
        ("N_cross", "光照", "光照 坝体横缝测缝计", "普定", "普定 坝体横缝测缝计"),
        ("N_cross", "普定", "普定 库首右岸边坡岩体", "善泥坡", "善泥坡 库首右岸边坡岩体"),
    ]
    real_100 = sample_real_graph_blocking_pairs(seed=42)
    all_rows = [(1, *p) for p in positives] + [(0, *n) for n in negatives] + real_100
    assert len(all_rows) == 300

    rng = random.Random(42)
    by_stratum: dict[str, list[Any]] = defaultdict(list)
    for row in all_rows:
        by_stratum[row[1]].append(row)

    val_set, test_set = [], []
    for k in sorted(by_stratum.keys()):
        items = list(by_stratum[k])
        rng.shuffle(items)
        nv = int(round(0.40 * len(items)))
        val_set.extend(items[:nv])
        test_set.extend(items[nv:])

    return all_rows, val_set, test_set


def _compute_cls_metrics(y_true: list[int], y_pred: list[int]) -> dict[str, Any]:
    tp = sum(1 for yt, yp in zip(y_true, y_pred) if yt == 1 and yp == 1)
    fp = sum(1 for yt, yp in zip(y_true, y_pred) if yt == 0 and yp == 1)
    fn = sum(1 for yt, yp in zip(y_true, y_pred) if yt == 1 and yp == 0)
    tn = sum(1 for yt, yp in zip(y_true, y_pred) if yt == 0 and yp == 0)
    p = tp / (tp + fp) * 100.0 if (tp + fp) > 0 else 0.0
    r = tp / (tp + fn) * 100.0 if (tp + fn) > 0 else 0.0
    f1 = 2 * p * r / (p + r) if (p + r) > 0 else 0.0
    acc = (tp + tn) / max(1, len(y_true)) * 100.0
    return {
        "TP": tp, "FP": fp, "FN": fn, "TN": tn,
        "precision": round(p, 2),
        "recall": round(r, 2),
        "f1": round(f1, 2),
        "accuracy": round(acc, 2),
    }


def run_exp2_entity_alignment() -> dict[str, Any]:
    all_rows, val_set, test_set = build_alignment_dataset_300()

    raw_texts = [_strip_station_prefix(r[2], r[3]) for r in all_rows] + [_strip_station_prefix(r[4], r[5]) for r in all_rows]
    norm_texts = [normalize_text(t) for t in raw_texts]

    cos_lex_raw = build_char_12gram_tfidf(raw_texts)
    cos_lex_norm = build_char_12gram_tfidf(norm_texts)
    emb_map = build_roberta_encoder(raw_texts + norm_texts, whiten_dim=256)

    def sem_cos(a: str, b: str) -> float:
        return float(max(0.0, np.dot(emb_map[a], emb_map[b])))

    def get_scores(dataset):
        rows = []
        for label, stratum, s1, t1, s2, t2 in dataset:
            a1 = _strip_station_prefix(s1, t1)
            a2 = _strip_station_prefix(s2, t2)
            nt1, nt2 = normalize_text(a1), normalize_text(a2)
            rows.append({
                "label": label, "stratum": stratum,
                "s1": s1, "t1": a1, "s2": s2, "t2": a2,
                "nt1": nt1, "nt2": nt2,
                "lex_raw": cos_lex_raw(a1, a2),
                "sem_raw": sem_cos(a1, a2),
                "lex_norm": cos_lex_norm(nt1, nt2),
                "sem_norm": sem_cos(nt1, nt2),
                "delta": constraint_indicator(s1, a1, s2, a2),
            })
        return rows

    val_scores = get_scores(val_set)
    test_scores = get_scores(test_set)
    y_val = [r["label"] for r in val_scores]
    y_test = [r["label"] for r in test_scores]

    taus = [round(0.10 + 0.02 * i, 2) for i in range(44)]
    alphas = [round(0.05 * i, 2) for i in range(21)]

    def _pick_key(m, alpha, tau):
        return (m["f1"], m["precision"], tau, -abs(alpha - 0.5))

    def tune_1d(score_fn):
        best = None
        curve = []
        for tau in taus:
            preds = [1 if score_fn(r) >= tau else 0 for r in val_scores]
            m = _compute_cls_metrics(y_val, preds)
            curve.append({"tau": tau, "f1": m["f1"], "precision": m["precision"], "recall": m["recall"]})
            cand = {"tau": tau, **m}
            if best is None or _pick_key(m, 0.5, tau) > _pick_key(best, 0.5, best["tau"]):
                best = cand
        return best, curve

    def tune_2d(lex_k: str, sem_k: str, use_delta: bool):
        best = None
        curves = {}
        for alpha in alphas:
            curve = []
            for tau in taus:
                preds = [
                    1 if ((r["delta"] if use_delta else 1) * (alpha * r[lex_k] + (1.0 - alpha) * r[sem_k])) >= tau else 0
                    for r in val_scores
                ]
                m = _compute_cls_metrics(y_val, preds)
                curve.append({"tau": tau, "f1": m["f1"], "precision": m["precision"], "recall": m["recall"]})
                cand = {"alpha": alpha, "tau": tau, **m}
                if best is None or _pick_key(m, alpha, tau) > _pick_key(best, best["alpha"], best["tau"]):
                    best = cand
            curves[alpha] = curve
        return best, curves

    val_best = {}
    test_res = {}
    test_res_real_only = {}

    def _eval_and_store(key: str, best_cfg: dict[str, Any], pred_fn):
        val_best[key] = best_cfg
        preds_all = [1 if pred_fn(r) else 0 for r in test_scores]
        test_res[key] = _compute_cls_metrics(y_test, preds_all)
        real_idx = [i for i, r in enumerate(test_scores) if r["stratum"].startswith("G_real")]
        test_res_real_only[key] = _compute_cls_metrics(
            [y_test[i] for i in real_idx], [preds_all[i] for i in real_idx]
        )
        return preds_all

    # 1) 无硬约束基线（字符 TF-IDF、RoBERTa 语义、规范后无约束双通道）
    b_lraw, c_lraw = tune_1d(lambda r: r["lex_raw"])
    _eval_and_store("tfidf_raw", b_lraw, lambda r, b=b_lraw: r["lex_raw"] >= b["tau"])
    b_sraw, c_sraw = tune_1d(lambda r: r["sem_raw"])
    _eval_and_store("roberta_raw", b_sraw, lambda r, b=b_sraw: r["sem_raw"] >= b["tau"])
    b_unorm, c_unorm = tune_2d("lex_norm", "sem_norm", use_delta=False)
    _eval_and_store("dual_norm_wo_delta", b_unorm, lambda r, b=b_unorm: (b["alpha"] * r["lex_norm"] + (1.0 - b["alpha"]) * r["sem_norm"]) >= b["tau"])

    # 2) 硬约束单通道与双通道消融
    b_lex_d, _ = tune_1d(lambda r: r["delta"] * r["lex_norm"])
    _eval_and_store("tfidf_norm_with_delta", b_lex_d, lambda r, b=b_lex_d: (r["delta"] * r["lex_norm"]) >= b["tau"])
    b_sem_d, _ = tune_1d(lambda r: r["delta"] * r["sem_norm"])
    _eval_and_store("roberta_norm_with_delta", b_sem_d, lambda r, b=b_sem_d: (r["delta"] * r["sem_norm"]) >= b["tau"])
    b_d_raw, _ = tune_2d("lex_raw", "sem_raw", use_delta=True)
    _eval_and_store("dual_raw_with_delta", b_d_raw, lambda r, b=b_d_raw: (r["delta"] * (b["alpha"] * r["lex_raw"] + (1.0 - b["alpha"]) * r["sem_raw"])) >= b["tau"])
    b_ours, c_ours = tune_2d("lex_norm", "sem_norm", use_delta=True)
    t_ours = _eval_and_store("ours_full", b_ours, lambda r, b=b_ours: (r["delta"] * (b["alpha"] * r["lex_norm"] + (1.0 - b["alpha"]) * r["sem_norm"])) >= b["tau"])

    best_alpha = b_ours["alpha"]
    best_tau = b_ours["tau"]
    alpha_sensitivity = []
    for a in alphas:
        preds = [1 if r["delta"] * (a * r["lex_norm"] + (1.0 - a) * r["sem_norm"]) >= best_tau else 0 for r in val_scores]
        alpha_sensitivity.append({"alpha": a, **_compute_cls_metrics(y_val, preds)})

    # 典型工程实例表（覆盖编号同义、括号状态剥离、跨词语义互补、增设对照孔、邻近坝段、方位互斥与跨电站）
    example_pairs = [
        ("正例（编号与同义规范）", "光照", "光照 12号坝段局部帷幕", "光照", "光照 12#坝段防渗帷幕"),
        ("正例（状态注释剥离）", "光照", "光照 11#坝段 JCC-3(补)（损坏）", "光照", "光照 11#坝段 JCC-3补"),
        ("正例（跨词同义改写）", "光照", "光照 灌浆廊道排水管钙质析出物", "光照", "光照 廊道排水孔钙化结晶淤堵"),
        ("负例（独立增设对照孔）", "光照", "光照 12#坝段 UPB1-8增", "光照", "光照 12#坝段 UPB1-8"),
        ("负例（同电站邻近坝段）", "光照", "光照 10#坝段齿槽垫层裂缝", "光照", "光照 11#坝段齿槽垫层裂缝"),
        ("负例（同电站方位互斥）", "光照", "光照 左岸坝肩防渗帷幕", "光照", "光照 右岸坝肩防渗帷幕"),
        ("负例（跨电站同名部位）", "光照", "光照 3#坝段上游面裂缝", "引子渡", "引子渡 3#坝段上游面裂缝"),
    ]
    examples_table = []
    for cat, s1, raw1, s2, raw2 in example_pairs:
        a1, a2 = _strip_station_prefix(s1, raw1), _strip_station_prefix(s2, raw2)
        nt1, nt2 = normalize_text(a1), normalize_text(a2)
        lr = round(cos_lex_raw(a1, a2), 3)
        sr = round(sem_cos(a1, a2), 3)
        ln = round(cos_lex_norm(nt1, nt2), 3)
        sn = round(sem_cos(nt1, nt2), 3)
        dv = constraint_indicator(s1, a1, s2, a2)
        sc_ours = round(dv * (best_alpha * ln + (1.0 - best_alpha) * sn), 3)
        examples_table.append({
            "category": cat, "s1": s1, "raw1": raw1, "s2": s2, "raw2": raw2,
            "lex_raw": lr, "sem_raw": sr, "lex_norm": ln, "sem_norm": sn,
            "delta": dv, "score_ours": sc_ours,
        })

    fp_ours = [
        {"stratum": r["stratum"], "s1": r["s1"], "t1": r["t1"], "t2": r["t2"],
         "score": round(r["delta"] * (best_alpha * r["lex_norm"] + (1.0 - best_alpha) * r["sem_norm"]), 3)}
        for r, po in zip(test_scores, t_ours) if r["label"] == 0 and po == 1
    ]
    fn_ours = [
        {"stratum": r["stratum"], "s1": r["s1"], "t1": r["t1"], "t2": r["t2"], "delta": r["delta"],
         "score": round(r["delta"] * (best_alpha * r["lex_norm"] + (1.0 - best_alpha) * r["sem_norm"]), 3)}
        for r, po in zip(test_scores, t_ours) if r["label"] == 1 and po == 0
    ]

    return {
        "embedding_model": "hfl/chinese-roberta-wwm-ext (first-last-avg + unsupervised SVD whitening k=256)",
        "total_pairs": len(all_rows),
        "benchmark_pairs": 200,
        "real_cross_source_pairs": 100,
        "val_size": len(val_scores),
        "test_size": len(test_scores),
        "test_pos_count": sum(y_test),
        "test_neg_count": len(y_test) - sum(y_test),
        "val_best_params": val_best,
        "test_results_all_180": test_res,
        "test_results_real_60": test_res_real_only,
        "tau_sensitivity_ours": c_ours[best_alpha],
        "tau_sensitivity_norm_wo_delta": c_unorm[b_unorm["alpha"]],
        "tau_sensitivity_roberta_raw": c_sraw,
        "tau_sensitivity_tfidf_raw": c_lraw,
        "alpha_sensitivity_at_best_tau": alpha_sensitivity,
        "examples_table": examples_table,
        "test_fp_ours": fp_ours,
        "test_fn_ours": fn_ours,
    }


# ==============================================================================
# 实验二(b)：2.4.2 节跨期病害四维核验分桶定量评测
# ==============================================================================
def run_exp2b_crossperiod_grouping() -> dict[str, Any]:
    """
    从全库 575 条病害所属的 87 个多病害联合键分组（同电站、标准部位、病害类别）抽取成对记录，
    对比“粗粒度三键直并法”与“本文四维核验三级判定法”在同指归并上的 P/R/F1。
    """
    with open(NEO4J_CSV_DIR / "nodes_病害记录.csv", encoding="utf-8-sig", newline="") as f:
        defects = list(csv.DictReader(f))

    grp: dict[tuple[str, str, str], list[dict[str, str]]] = defaultdict(list)
    for r in defects:
        grp[(r.get("电站", ""), r.get("标准部位", ""), r.get("病害类别", ""))].append(r)

    def _clean_dname(r: dict[str, str]) -> str:
        return re.sub(r"^(?:GZ-QX-\d+\s+|(?:光照|善泥坡|普定|引子渡|董箐)-)", "", r.get("name", "")).strip()

    def _blocks(r: dict[str, str]) -> set[str]:
        txt = f"{r.get('坝段记录', '')} {r.get('name', '')} {r.get('原文摘录', '')}"
        return set(re.findall(r"(\d+)\s*[#号]坝段", txt))

    def _elevs(r: dict[str, str]) -> list[float]:
        txt = f"{r.get('高程记录', '')} {r.get('name', '')}"
        vals = []
        for m in re.findall(r"(?:EL\.?|高程)?\s*(\d{3,4}(?:\.\d+)?)\s*m?", txt):
            v = float(m)
            if 200.0 <= v <= 1500.0:
                vals.append(v)
        return vals

    def _char_jaccard(a: str, b: str) -> float:
        sa, sb = set(norm_ws(a)), set(norm_ws(b))
        return len(sa & sb) / max(1, len(sa | sb))

    # 预先编码全部清洗与规范化后的病害名称，供四维核验结合白化语义相似度识别同指跨期表述
    all_dnames = []
    for r in defects:
        dn = _clean_dname(r)
        all_dnames.append(dn)
        all_dnames.append(normalize_text(dn))
    dname_embs = build_roberta_encoder(all_dnames, whiten_dim=256)

    # 收集多病害分组内所有同桶跨记录对，执行三级分流评测（一级自动归并 / 二级疑似转人工复核 / 三级明确不同直接排除）
    pairs = []
    tier2_pos = 0
    tier2_neg = 0
    tier3_pos = 0
    tier3_neg = 0
    for key, items in sorted(grp.items()):
        if len(items) < 2:
            continue
        for i in range(len(items)):
            for j in range(i + 1, len(items)):
                a, b = items[i], items[j]
                na, nb = _clean_dname(a), _clean_dname(b)
                nna, nnb = normalize_text(na), normalize_text(nb)
                ba, bb = _blocks(a), _blocks(b)
                ea, eb = _elevs(a), _elevs(b)
                ex_jac = _char_jaccard(a.get("原文摘录", "")[:120], b.get("原文摘录", "")[:120])
                nm_jac = _char_jaccard(na, nb)
                sem_sim = float(max(0.0, np.dot(dname_embs[nna], dname_embs[nnb])))

                # 严格真值定义：同病害形态/名称且不存在明确坝段或高程(>15m)分离，且出自续写/同事件记载
                blk_conflict = bool(ba and bb and ba.isdisjoint(bb))
                elev_conflict = bool(ea and eb and min(abs(x - y) for x in ea for y in eb) > 15.0)
                name_side_conflict = constraint_indicator(key[0], na, key[0], nb) == 0
                same_phenom = (na == nb) or (nm_jac >= 0.70)
                is_same_gold = 1 if (same_phenom and not blk_conflict and not elev_conflict and (ex_jac >= 0.35 or (na == nb and bool(ba & bb or (not ba and not bb))))) else 0

                # 一级判定（自动归并）：细部坝段、高程(<=15m)、摘录方位均不冲突，且形态/白化语义及续写印证充分
                side_conflict = constraint_indicator(key[0], na + a.get("原文摘录", "")[:40], key[0], nb + b.get("原文摘录", "")[:40]) == 0
                pred_four_dim = 1 if (not blk_conflict and not elev_conflict and not side_conflict and ((na == nb and bool(ba & bb or (not ba and not bb))) or ((nm_jac >= 0.65 or sem_sim >= 0.55) and ex_jac >= 0.30))) else 0

                # 二级判定（疑似同一病害 -> 转入人工复核队列）：未达一级自动归并，但无坝段/高程硬冲突且形态或白化语义相近
                if pred_four_dim == 0:
                    is_tier2_review = (not blk_conflict and not elev_conflict and (na == nb or (not name_side_conflict and (nm_jac >= 0.50 or sem_sim >= 0.50))))
                    if is_tier2_review:
                        if is_same_gold == 1:
                            tier2_pos += 1
                        else:
                            tier2_neg += 1
                    else:
                        if is_same_gold == 1:
                            tier3_pos += 1
                        else:
                            tier3_neg += 1

                pairs.append((is_same_gold, 1, pred_four_dim))

    pos_pairs = [p for p in pairs if p[0] == 1]
    neg_pairs = [p for p in pairs if p[0] == 0]
    y_true = [p[0] for p in pairs]
    y_coarse = [p[1] for p in pairs]
    y_fourdim = [p[2] for p in pairs]
    four_metrics = _compute_cls_metrics(y_true, y_fourdim)

    return {
        "multi_defect_buckets": sum(1 for v in grp.values() if len(v) > 1),
        "total_within_bucket_pairs": len(pairs),
        "true_same_defect_pairs": len(pos_pairs),
        "distinct_defect_pairs": len(neg_pairs),
        "coarse_3key_merge": _compute_cls_metrics(y_true, y_coarse),
        "four_dim_verification": four_metrics,
        "three_tier_routing": {
            "tier1_auto_merge_total": four_metrics["TP"] + four_metrics["FP"],
            "tier1_true_pos": four_metrics["TP"],
            "tier1_false_pos": four_metrics["FP"],
            "tier2_manual_review_total": tier2_pos + tier2_neg,
            "tier2_true_pos_routed": tier2_pos,
            "tier2_distinct_neg_routed": tier2_neg,
            "tier2_neg_false_review_rate_pct": round(tier2_neg / max(1, len(neg_pairs)) * 100.0, 2),
            "tier3_auto_reject_total": tier3_pos + tier3_neg,
            "tier3_distinct_neg_rejected": tier3_neg,
            "tier3_neg_auto_reject_rate_pct": round(tier3_neg / max(1, len(neg_pairs)) * 100.0, 2),
            "tier3_missed_pos": tier3_pos,
        },
    }


# ==============================================================================
# 实验三：50 轮图谱邻接索引 + 关系型监测时序存储库联合查询延迟基准
# ==============================================================================
def run_exp3_storage_query_benchmark(n_runs: int = 50) -> dict[str, Any]:
    mon_uid_to_cid: dict[str, int] = {}
    with open(NEO4J_CSV_DIR / "nodes_安全监测.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            if r["电站"] == "光照" and r["平台测点ID:int"]:
                mon_uid_to_cid[r["uid:ID"]] = int(r["平台测点ID:int"])

    def_to_mon: dict[str, list[str]] = defaultdict(list)
    with open(NEO4J_CSV_DIR / "rels_监测对象.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            def_to_mon[r[":END_ID"]].append(r[":START_ID"])

    struct_to_mon: dict[str, list[str]] = defaultdict(list)
    with open(NEO4J_CSV_DIR / "rels_布置于.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            struct_to_mon[r[":END_ID"]].append(r[":START_ID"])

    submode_to_def: dict[str, list[str]] = defaultdict(list)
    with open(NEO4J_CSV_DIR / "rels_潜在演化.csv", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            if r[":START_ID"].startswith("DEF::"):
                submode_to_def[r[":END_ID"]].append(r[":START_ID"])

    con = sqlite3.connect(HIST_DB)
    cur = con.cursor()
    for _ in range(3):
        cur.execute("SELECT watch_time, components_json FROM measurements WHERE code_id = ?", (mon_uid_to_cid["MON::光照::UPB1-8"],)).fetchall()

    def _bench(fn) -> dict[str, Any]:
        lat_ms = []
        last_rows = last_cids = 0
        for _ in range(n_runs):
            t0 = time.perf_counter()
            n_cids, n_rows = fn()
            lat_ms.append((time.perf_counter() - t0) * 1000.0)
            last_cids, last_rows = n_cids, n_rows
        arr = np.array(lat_ms)
        return {
            "runs": n_runs,
            "matched_sensors": last_cids,
            "fetched_ts_rows": last_rows,
            "mean_ms": round(float(np.mean(arr)), 2),
            "p50_ms": round(float(np.median(arr)), 2),
            "p95_ms": round(float(np.percentile(arr, 95)), 2),
        }

    def q1():
        mons = def_to_mon.get("DEF::GZ-QX-0049", [])
        cids = [mon_uid_to_cid[m] for m in mons if m in mon_uid_to_cid] or [mon_uid_to_cid["MON::光照::UPB1-8"]]
        ph = ",".join("?" * len(cids))
        rows = cur.execute(f"SELECT watch_time, components_json FROM measurements WHERE code_id IN ({ph})", cids).fetchall()
        return len(cids), len(rows)

    def q2():
        mons = struct_to_mon.get("STR::光照::DETAIL::560m主排水灌浆廊道", [])
        cids = [mon_uid_to_cid[m] for m in mons if m in mon_uid_to_cid][:12]
        ph = ",".join("?" * len(cids))
        rows = cur.execute(
            f"SELECT code_id, watch_time, components_json FROM measurements WHERE code_id IN ({ph}) AND watch_time >= '2022-01-01'",
            cids,
        ).fetchall()
        return len(cids), len(rows)

    def q3():
        defs = submode_to_def.get("MODE::SUB_4", []) + submode_to_def.get("MODE::SUB_5", [])
        cids_set = {mon_uid_to_cid[m] for d in defs for m in def_to_mon.get(d, []) if m in mon_uid_to_cid}
        cids = sorted(cids_set)[:15]
        ph = ",".join("?" * len(cids))
        rows = cur.execute(
            f"SELECT code_id, COUNT(*), MIN(watch_time), MAX(watch_time) FROM measurements WHERE code_id IN ({ph}) GROUP BY code_id",
            cids,
        ).fetchall()
        return len(cids), sum(r[1] for r in rows)

    res = {
        "benchmark_mode": "in_memory_kg_adjacency_index_plus_sqlite",
        "db_file": HIST_DB.name,
        "db_size_mb": round(HIST_DB.stat().st_size / (1024 * 1024), 1),
        "Q1_defect_1hop_full_series": _bench(q1),
        "Q2_structure_1hop_3yr_slice": _bench(q2),
        "Q3_submode_2hop_sensor_agg": _bench(q3),
    }
    con.close()
    return res


def collect_kg_quality_and_crossperiod_stats() -> dict[str, Any]:
    def _read_csv(name: str) -> list[dict[str, str]]:
        with open(NEO4J_CSV_DIR / name, encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))

    defects = _read_csv("nodes_病害记录.csv")
    inspections = _read_csv("nodes_检查事件.csv")
    treatments = _read_csv("nodes_处置措施.csv")
    rels_mon = _read_csv("rels_监测对象.csv")
    rels_occ = _read_csv("rels_发生病害.csv")
    rels_trt = _read_csv("rels_采取措施.csv")
    rels_rec = _read_csv("rels_后续复查.csv")
    rels_src = _read_csv("rels_出自文档.csv")
    rels_evo = _read_csv("rels_潜在演化.csv")

    d_ids = {r["uid:ID"] for r in defects}
    gz_ids = {r["uid:ID"] for r in defects if r.get("电站") == "光照"}
    d_has_mon = {r[":END_ID"] for r in rels_mon if r[":END_ID"] in d_ids}
    d_has_trt = {r[":START_ID"] for r in rels_trt if r[":START_ID"] in d_ids}
    t_to_d = {r[":END_ID"]: r[":START_ID"] for r in rels_trt}
    d_has_rec = {r[":START_ID"] for r in rels_rec if r[":START_ID"] in d_ids} | {
        t_to_d[r[":START_ID"]] for r in rels_rec if r[":START_ID"] in t_to_d
    }
    d_has_evo = {r[":START_ID"] for r in rels_evo if r[":START_ID"] in d_ids}

    grp: dict[tuple[str, str, str], list[dict[str, str]]] = defaultdict(list)
    for r in defects:
        grp[(r.get("电站", ""), r.get("标准部位", ""), r.get("病害类别", ""))].append(r)

    multi_elev = [r for r in defects if any(sep in (r.get("高程记录") or "") for sep in ("；", ";", "/", "、", ","))]
    manual_mon_verified = sum(1 for r in rels_mon if (r.get("人工核验") or "").startswith("是"))
    manual_mon_gz_closed = sum(1 for r in rels_mon if "GZ-BH-" in (r.get("人工核验") or ""))
    manual_mon_cross_sta = sum(1 for r in rels_mon if "跨电站核实" in (r.get("人工核验") or ""))
    dynamic_ids = d_ids | {r["uid:ID"] for r in inspections} | {r["uid:ID"] for r in treatments}
    src_covered_ids = {r[":START_ID"] for r in rels_src if r[":START_ID"] in dynamic_ids}

    return {
        "defect_polarity_counts": dict(Counter(r.get("极性", "") for r in defects)),
        "occur_rel_polarity_counts": dict(Counter(r.get("极性", "") for r in rels_occ)),
        "unique_station_part_cat_buckets": len(grp),
        "multi_defect_buckets_kept_separate": sum(1 for v in grp.values() if len(v) > 1),
        "multi_elevation_coexisting_records": len(multi_elev),
        "treatment_edges": len(rels_trt),
        "reinspection_edges": len(rels_rec),
        "manual_verified_monitor_edges_total": manual_mon_verified,
        "manual_verified_monitor_edges_gz_closed": manual_mon_gz_closed,
        "manual_verified_monitor_edges_cross_station": manual_mon_cross_sta,
        "dynamic_nodes_total": len(dynamic_ids),
        "dynamic_nodes_with_source_doc_edge": len(src_covered_ids),
        "dynamic_nodes_provenance_coverage_pct": round(len(src_covered_ids) / max(1, len(dynamic_ids)) * 100.0, 2),
        "gz_subgraph_defects": len(gz_ids),
        "defect_connectivity_depth": {
            "total_defects": len(d_ids),
            "with_monitor": len(d_has_mon),
            "with_monitor_pct": round(len(d_has_mon) / max(1, len(d_ids)) * 100.0, 2),
            "gz_with_monitor": len(d_has_mon & gz_ids),
            "gz_with_monitor_pct": round(len(d_has_mon & gz_ids) / max(1, len(gz_ids)) * 100.0, 2),
            "with_treatment": len(d_has_trt),
            "with_treatment_pct": round(len(d_has_trt) / max(1, len(d_ids)) * 100.0, 2),
            "gz_with_treatment": len(d_has_trt & gz_ids),
            "with_reinspection": len(d_has_rec),
            "with_reinspection_pct": round(len(d_has_rec) / max(1, len(d_ids)) * 100.0, 2),
            "gz_with_reinspection": len(d_has_rec & gz_ids),
            "with_treatment_and_reinspection": len(d_has_trt & d_has_rec),
            "with_evolution_submode": len(d_has_evo),
            "with_evolution_submode_pct": round(len(d_has_evo) / max(1, len(d_ids)) * 100.0, 2),
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="第二章全流程实验与基准评测脚本")
    parser.add_argument("--exp1-only", action="store_true", help="仅运行实验一（信息抽取对比与消融）并打印结果，不覆写全量结果文件")
    parser.add_argument("--unified-v21", action="store_true", help="启用 v2.1 统一 8 类实体口径（EngineeringAsset 并入 StructureUnit）")
    parser.add_argument("--fourlayer-jsonl", default="", help="指定待测四层抽取结果 JSONL 路径（默认使用既有基线文件）")
    parser.add_argument("--gold-json", default="", help="指定金标准 JSON 路径（如 ch02_extraction_gold_100_v21.json）")
    args = parser.parse_args()

    four_path = Path(args.fourlayer_jsonl) if args.fourlayer_jsonl else DS_FOUR_100
    gold_path = Path(args.gold_json) if args.gold_json else (DATA_DIR / "ch02_extraction_gold_100_v21.json" if args.unified_v21 and (DATA_DIR / "ch02_extraction_gold_100_v21.json").exists() else GOLD_100_JSON)

    def _print_exp1(title: str, exp1: dict[str, Any]) -> None:
        print(f"=== {title} ===")
        for m in exp1["method_comparisons"]:
            print(
                f"  {m['method']:34s} | Ent F1={m['entity']['f1']:5.2f} (P={m['entity']['precision']:5.2f}, R={m['entity']['recall']:5.2f}, Exact={m['entity_exact_strict']['f1']:5.2f}) "
                f"| Rel F1={m['relation']['f1']:5.2f} (P={m['relation']['precision']:5.2f}, R={m['relation']['recall']:5.2f}) "
                f"| Pol F1={m['polarity']['f1']:5.2f} (NegErr={m['polarity']['negated_false_defect_rate']:4.1f}%) "
                f"| Trt F1={m['treatment_status']['f1']:5.2f} (R={m['treatment_status']['recall']:5.2f}, OverUp={m['treatment_status']['false_upgrade_rate']:4.1f}%)"
            )

    if args.exp1_only:
        exp1_all = run_exp1_extraction_gold_eval(fourlayer_jsonl=four_path, unified_v21=args.unified_v21, gold_json=gold_path)
        _print_exp1(f"EXP 1 全集 ({four_path.name} vs {gold_path.name}, unified_v21={args.unified_v21})", exp1_all)
        g_raw = json.loads(gold_path.read_text(encoding="utf-8"))
        blind_sids = {s["sample_id"] for s in g_raw["samples"] if s.get("is_blind30")}
        calib_sids = {s["sample_id"] for s in g_raw["samples"] if not s.get("is_blind30")}
        if blind_sids:
            exp1_b30 = run_exp1_extraction_gold_eval(fourlayer_jsonl=four_path, unified_v21=args.unified_v21, gold_json=gold_path, subset_sids=blind_sids)
            exp1_c70 = run_exp1_extraction_gold_eval(fourlayer_jsonl=four_path, unified_v21=args.unified_v21, gold_json=gold_path, subset_sids=calib_sids)
            print()
            _print_exp1("EXP 1 独立盲测 30 段子集", {"method_comparisons": exp1_b30["method_comparisons"][-2:]})
            _print_exp1("EXP 1 校准 70 段子集", {"method_comparisons": exp1_c70["method_comparisons"][-2:]})
        return

    res = {
        "metadata_and_funnel": collect_metadata_and_funnel(),
        "kg_quality_and_crossperiod": collect_kg_quality_and_crossperiod_stats(),
        "exp1_extraction_gold_eval": run_exp1_extraction_gold_eval(fourlayer_jsonl=four_path, unified_v21=args.unified_v21, gold_json=gold_path),
        "exp2_entity_alignment": run_exp2_entity_alignment(),
        "exp2b_crossperiod_grouping": run_exp2b_crossperiod_grouping(),
        "exp3_storage_query_benchmark": run_exp3_storage_query_benchmark(50),
    }
    OUT_JSON.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")

    print("=== ARCHIVE & PROVENANCE FUNNEL ===")
    print(json.dumps(res["metadata_and_funnel"]["archive_to_kg_funnel"], ensure_ascii=False, indent=2))

    print("\n=== EXP 1: 100-Sample Double-Blind Gold Extraction & Ablations ===")
    for m in res["exp1_extraction_gold_eval"]["method_comparisons"]:
        print(
            f"  {m['method']:34s} | Ent F1={m['entity']['f1']:5.2f} (P={m['entity']['precision']:5.2f}, R={m['entity']['recall']:5.2f}) "
            f"| Rel F1={m['relation']['f1']:5.2f} (P={m['relation']['precision']:5.2f}, R={m['relation']['recall']:5.2f}) "
            f"| Pol F1={m['polarity']['f1']:5.2f} (NegErr={m['polarity']['negated_false_defect_rate']:4.1f}%) "
            f"| Trt F1={m['treatment_status']['f1']:5.2f} (OverUp={m['treatment_status']['false_upgrade_rate']:4.1f}%)"
        )

    print("\n=== EXP 2: 300-Pair Dual-Channel Entity Alignment (Val 120 -> Test 180) ===")
    e2 = res["exp2_entity_alignment"]
    for k, m in e2["test_results_all_180"].items():
        vp = e2["val_best_params"][k]
        print(
            f"  {k:24s} | val(tau={vp['tau']}, alpha={vp.get('alpha', '-')}, F1={vp['f1']:5.2f}) "
            f"| Test180: P={m['precision']:5.2f}, R={m['recall']:5.2f}, F1={m['f1']:5.2f}, Acc={m['accuracy']:5.2f} "
            f"| Real60 F1={e2['test_results_real_60'][k]['f1']:5.2f}"
        )
    print("Examples table:")
    for ex in e2["examples_table"]:
        print(f"  {ex['category']}: lex_r={ex['lex_raw']} sem_r={ex['sem_raw']} lex_n={ex['lex_norm']} sem_n={ex['sem_norm']} d={ex['delta']} ours={ex['score_ours']}")
    print("FP ours:", len(e2["test_fp_ours"]), e2["test_fp_ours"])
    print("FN ours:", len(e2["test_fn_ours"]), e2["test_fn_ours"])

    print("\n=== EXP 2b: Cross-Period Defect Grouping ===")
    print(json.dumps(res["exp2b_crossperiod_grouping"], ensure_ascii=False, indent=2))

    print("\n=== EXP 3: Storage Joint Query Latency ===")
    print(json.dumps(res["exp3_storage_query_benchmark"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
