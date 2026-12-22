# -*- coding: utf-8 -*-
"""
调用 DeepSeek 官方正式接口（deepseek-flash / DeepSeek-V4.1-Flash）在 100 段分层语料上运行两套抽取实验：
1) 主方法：四层模式约束抽取（dam-safety-agent-schema/2.0.0，严格函数调用 + 校验LLM抽取结果.py 逐对象拦截）；
2) 提示消融基线：同模型扁平三元组直接提示（不拆解四层主张/极性/确定度与施工证据边界）。

API Key 仅从已纳入 .gitignore 的 .env.local 读取，严禁硬编码或写入输出文件。
"""
from __future__ import annotations

import argparse
import copy
import csv
import importlib.util
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any

BASE_KG_DIR = Path(r"d:\2026-5-12大论文\知识图谱")
AGENT_DIR = BASE_KG_DIR / r"大坝缺陷知识图谱推理成果\知识图谱问答智能体"
REEXT_DIR = AGENT_DIR / "模式层重抽取"
TERMS_T31_CSV = BASE_KG_DIR / r"T3.1下一阶段实施成果\阶段完成成果\T3.1-3本体术语清单.csv"
ENV_FILE = AGENT_DIR / ".env.local"

DATA_DIR = Path(__file__).resolve().parent / "data"
RAW_100 = DATA_DIR / "ch02_benchmark_100_raw.jsonl"
GOLD_V21_JSON = DATA_DIR / "ch02_extraction_gold_100_v21.json"
OUT_FOURLAYER = DATA_DIR / "ch02_deepseek_100_fourlayer.jsonl"
OUT_FLAT = DATA_DIR / "ch02_deepseek_100_flat_baseline.jsonl"
OUT_SUMMARY = DATA_DIR / "ch02_deepseek_100_summary.json"


def load_local_env() -> None:
    if not ENV_FILE.exists():
        raise FileNotFoundError(f"Missing {ENV_FILE}")
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            os.environ[k] = v


def load_validator():
    path = REEXT_DIR / "校验LLM抽取结果.py"
    spec = importlib.util.spec_from_file_location("extraction_validator", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class DynamicFewShotRetriever:
    """严格零泄漏动态少样本检索器：仅从 70 段校准集构建样卷库，按纯原文字符 1-2 元 TF-IDF 余弦检索最相似参考样卷。"""

    def __init__(self, gold_v21_path: Path = GOLD_V21_JSON) -> None:
        data = json.loads(gold_v21_path.read_text(encoding="utf-8"))
        # 严格排除全部 30 段独立盲测样本，绝不入库
        self.pool = [s for s in data["samples"] if not s.get("is_blind30")]
        self.df: Counter[str] = Counter()
        self.pool_vecs: list[dict[str, float]] = []
        raw_tfs = [self._ngrams(s["source_text"]) for s in self.pool]
        for tf in raw_tfs:
            for g in tf:
                self.df[g] += 1
        n_docs = max(1, len(self.pool))
        self.idf = {g: math.log((n_docs + 1) / (df + 1)) + 1.0 for g, df in self.df.items()}
        for tf in raw_tfs:
            self.pool_vecs.append(self._to_tfidf(tf))

    @staticmethod
    def _ngrams(text: str) -> Counter[str]:
        s = re.sub(r"\s+", "", text or "")[:800]
        c: Counter[str] = Counter()
        for ch in s:
            c[ch] += 1
        for i in range(len(s) - 1):
            c[s[i : i + 2]] += 1
        return c

    def _to_tfidf(self, tf: Counter[str]) -> dict[str, float]:
        vec = {g: cnt * self.idf.get(g, 1.0) for g, cnt in tf.items()}
        norm = math.sqrt(sum(v * v for v in vec.values())) or 1.0
        return {g: v / norm for g, v in vec.items()}

    @staticmethod
    def _cos(a: dict[str, float], b: dict[str, float]) -> float:
        if len(a) > len(b):
            a, b = b, a
        return sum(v * b.get(k, 0.0) for k, v in a.items())

    @staticmethod
    def _format_exemplar(s: dict[str, Any]) -> dict[str, Any]:
        return {
            "source_text": s["source_text"][:520],
            "expected_source_quality": "usable" if s.get("source_usable", True) else "ocr_noise",
            "expected_segment_polarity": s.get("segment_polarity", "no_safety_claim"),
            "expected_treatment_status": s.get("segment_treatment_status", "none"),
            "expected_entities": [
                {"text": e["norm_text"], "entity_type": e["entity_type"]}
                for e in (s.get("gold_entities") or [])
            ],
            "expected_relations": [
                {"relation_type": r["relation_type"], "head": r["source_key"], "tail": r["target_key"]}
                for r in (s.get("gold_relations") or [])
            ],
        }

    def retrieve(self, query_text: str, query_sid: str, k: int = 3) -> list[dict[str, Any]]:
        if k <= 0 or not self.pool:
            return []
        q_vec = self._to_tfidf(self._ngrams(query_text))
        nws = re.sub(r"\s+", "", query_text or "")
        num_ratio = sum(1 for c in nws if c in "0123456789.-+|/:") / max(1, len(nws))
        looks_noisy = ("|---|" in (query_text or "")) or num_ratio >= 0.45 or len(nws) < 35
        scored = []
        for s, pv in zip(self.pool, self.pool_vecs):
            if s["sample_id"] == query_sid:
                continue
            # 正常叙述段落只检索有效样卷，避免浪费少样本槽位；疑似表格/噪声段允许混入不可用负样卷
            if not looks_noisy and (not s.get("source_usable", True) or not s.get("gold_entities")):
                continue
            sim = self._cos(q_vec, pv)
            scored.append((sim, s))
        scored.sort(key=lambda x: -x[0])
        picked = [s for _, s in scored[:k]]
        # 若待测文本含明显工程处置动作词且前 k 条样卷中缺少已实施处置示例，则用最高相似度的已实施处置样卷替换最后 1 条
        if re.search(r"灌浆|封堵|加固|修补|处理|挂钢丝网|回填|支护|重新安装|更换", query_text or ""):
            if not any(s.get("segment_treatment_status") == "implemented" for s in picked):
                for _, s in scored[k:25]:
                    if s.get("segment_treatment_status") == "implemented" and s.get("gold_relations"):
                        picked[-1] = s
                        break
        return [self._format_exemplar(s) for s in picked]


def load_controlled_terms() -> list[dict[str, str]]:
    terms: list[dict[str, str]] = []
    seen_labels: set[tuple[str, str]] = set()
    # 规矩 2：取消易混淆的 EngineeringAsset，统一并入本体已有的 StructureUnit（监测仪器统一归 MonitoringPoint）
    instrument_labels = {
        "渗压计", "测压管", "量水堰", "测缝计", "垂线", "正垂线", "倒垂线", "多点位移计",
        "水平位移计", "沉降仪", "土压力计", "锚索测力计", "真空激光准直系统", "静力水准",
        "监测仪器", "安全监测设施", "观测孔", "检查孔", "扬压力观测孔",
    }
    with (REEXT_DIR / "受控术语表v2.csv").open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            if r.get("status") != "active":
                continue
            label = r["preferred_label"]
            tp = r["term_type"]
            if label in instrument_labels:
                tp = "MonitoringPoint"
            elif tp == "EngineeringAsset":
                tp = "StructureUnit"
            if (label, tp) in seen_labels:
                continue
            item = {
                "term_code": r["term_code"],
                "label": label,
                "type": tp,
                "aliases": r["aliases"],
                "constraint": r["context_constraints"],
            }
            terms.append(item)
            seen_labels.add((item["label"], item["type"]))

    # 合并 T3.1-3 领域本体术语清单，统一覆盖结构单元、监测指标、病险特征与运行工况
    if TERMS_T31_CSV.exists():
        t31_type_map = {
            "结构单元": "StructureUnit",
            "监测类型": "MonitoringIndicator",
            "病险特征": "DefectType",
            "运行工况": "OperationCondition",
        }
        with TERMS_T31_CSV.open(encoding="utf-8-sig", newline="") as f:
            for idx, r in enumerate(csv.DictReader(f), 1):
                cat = (r.get("术语类型") or "").strip()
                label = (r.get("标准名称") or "").strip()
                aliases = (r.get("同义或触发词") or "").strip()
                if not label:
                    continue
                if label == "防渗体系":
                    tp = "StructureUnit"
                elif label == "设备测点失效":
                    tp = "MonitoringAnomalyType"
                else:
                    tp = t31_type_map.get(cat, "StructureUnit")
                if (label, tp) not in seen_labels:
                    terms.append({
                        "term_code": f"T31_{idx:02d}",
                        "label": label,
                        "type": tp,
                        "aliases": aliases,
                        "constraint": "来自流域大坝安全本体术语清单，大坝构件与附属水工建筑物统一归入 StructureUnit",
                    })
                    seen_labels.add((label, tp))
    return terms


# 规矩 5：三类高频防漏固定词小抄（用于预处理显式预标，降低监测指标、运行工况与工程处置的漏抽）
HIGH_FREQ_INDICATOR_TERMS = [
    "抗浮稳定安全系数", "相对垂直位移", "上游库水位", "坝上水位", "渗压水位", "地下水位",
    "上游水位", "下游水位", "库区水位", "总渗漏量", "单位吸水量", "水平位移", "垂直位移",
    "相对位移", "裂缝宽度", "温度应力", "安全系数", "折减系数", "锚索吨位", "库水位",
    "蓄水位", "死水位", "扬压力", "渗流量", "渗漏量", "透水率", "位移值", "开合度",
    "拉应力", "压应力", "年变幅", "预应力", "水位", "位移", "沉降", "应变", "温度",
    "荷载", "测值", "渗流",
]
HIGH_FREQ_CONDITION_TERMS = [
    "长期低水位运行", "非泄洪工况", "正常蓄水位", "防洪限制水位", "校核洪水", "设计洪水",
    "稀遇洪水", "水库蓄水", "初期蓄水", "泄洪工况", "敞泄状态", "暴雨洪水", "水位快变",
    "正常水位", "强降雨", "低水位", "涨水段", "洪峰段", "退水段", "运行期", "汛期",
    "汛前", "汛后", "泄洪", "弃水", "暴雨", "洪水", "检修",
]
HIGH_FREQ_TREATMENT_TERMS = [
    "抵御泄洪冲刷保护处理", "化学灌浆处理", "帷幕灌浆", "化学灌浆", "固结灌浆", "补强灌浆",
    "封拱灌浆", "接触灌浆", "回填灌浆", "灌浆处理", "回填封堵", "回填密实", "挂钢丝网",
    "埋网挂钢丝网", "锚杆加固", "锚索补强", "砂浆锚杆", "加固处理", "加固保护", "支护处理",
    "护坡处理", "防冲保护", "表面封闭", "混凝土修补", "排水清淤", "紧急抢修", "重新安装",
    "更换各类设备", "更换设备", "远程维护", "现场维护", "温控措施", "堵住渗漏", "搬迁处理",
    "封堵", "堵漏", "引排", "加固", "清理", "迁建", "修补", "修复",
]


def _build_lexicon_pattern(words: list[str]) -> str:
    ordered = sorted({w for w in words if w}, key=len, reverse=True)
    return "(?:" + "|".join(re.escape(w) for w in ordered) + ")"


def extract_prelocated_anchors(source_text: str) -> dict[str, list[dict[str, Any]]]:
    """第 2.3.1 节四类工程要素 + 三类高频词小抄预定位（坝段、高程桩号、测点、日期、指标、工况、处置）。"""
    patterns = {
        "dam_blocks": r"(?:\d+(?:[-～~至、]\d+)?[#＃号]坝段|[一二三四五六七八九十]+号坝段)",
        "elevations_chainages": r"(?:(?:高程|EL\.?|▽)\s*\d+(?:\.\d+)?(?:[～~-]\d+(?:\.\d+)?)?\s*m?|\d{3,4}(?:\.\d+)?\s*m\s*(?:高程|层面|廊道|马道|平台)|桩号\s*\d+\+\d+(?:\.\d+)?m?)",
        "monitoring_points": r"(?<![A-Za-z0-9])(?:[A-Za-z]{1,5}\d*(?:-\d+)+(?:增|补|\(增\)|\(补\)|（增）|（补）)?|[A-Za-z]{1,4}\d+~\d+|L\d+|Y\d+|上\d|下\d)(?![A-Za-z0-9])",
        "dates": r"(?:\d{4}年(?:\d{1,2}月(?:\d{1,2}日)?)?|\d{4}[-/.]\d{1,2}[-/.]\d{1,2})",
        "monitoring_indicators": _build_lexicon_pattern(HIGH_FREQ_INDICATOR_TERMS),
        "operation_conditions": _build_lexicon_pattern(HIGH_FREQ_CONDITION_TERMS),
        "treatment_actions": _build_lexicon_pattern(HIGH_FREQ_TREATMENT_TERMS),
    }
    anchors: dict[str, list[dict[str, Any]]] = {}
    for key, pat in patterns.items():
        hits: list[dict[str, Any]] = []
        seen_spans: set[tuple[int, int]] = set()
        for m in re.finditer(pat, source_text):
            sp = (m.start(), m.end())
            if sp in seen_spans:
                continue
            seen_spans.add(sp)
            hits.append({"text": m.group(0), "start": m.start(), "end": m.end()})
            if len(hits) >= 24:
                break
        if hits:
            anchors[key] = hits
    return anchors


def strict_fourlayer_schema() -> dict[str, Any]:
    original = json.loads((REEXT_DIR / "llm_extraction.schema.json").read_text(encoding="utf-8"))
    definitions = original.get("$defs") or {}
    unsupported = {
        "$schema", "$id", "title", "$defs", "minLength", "maxLength", "minimum", "maximum",
        "pattern", "format", "maxItems", "minItems", "uniqueItems", "maxProperties",
    }

    def transform(node: Any) -> Any:
        if isinstance(node, list):
            return [transform(x) for x in node]
        if not isinstance(node, dict):
            return node
        if "$ref" in node:
            name = str(node["$ref"]).rsplit("/", 1)[-1]
            return transform(copy.deepcopy(definitions[name]))
        res: dict[str, Any] = {}
        for k, v in node.items():
            if k in unsupported:
                continue
            if k == "const":
                res["enum"] = [v]
            elif k == "type" and isinstance(v, list):
                res["anyOf"] = [{"type": item} for item in v]
            else:
                res[k] = transform(v)
        if res.get("type") == "object":
            props = res.setdefault("properties", {})
            if not props:
                props["note"] = {"type": "string"}
            res["required"] = list(props)
            res["additionalProperties"] = False
        if "enum" in res and "type" not in res and "anyOf" not in res:
            vals = res["enum"]
            if vals and all(isinstance(v, str) for v in vals):
                res["type"] = "string"
            elif vals and all(isinstance(v, bool) for v in vals):
                res["type"] = "boolean"
            elif vals and all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
                res["type"] = "integer"
        return res

    transformed = transform(original)
    # 规矩 2：在严格函数调用 Schema 中直接收拢为 8 类本体实体，阻断 EngineeringAsset / Organization / Unknown 输出
    allowed_8_types = [
        "HydropowerStation",
        "StructureUnit",
        "MonitoringPoint",
        "MonitoringIndicator",
        "DefectType",
        "MonitoringAnomalyType",
        "TreatmentType",
        "OperationCondition",
    ]
    em_props = (((transformed.get("properties") or {}).get("entity_mentions") or {}).get("items") or {}).get("properties") or {}
    if isinstance(em_props.get("entity_type"), dict):
        em_props["entity_type"]["enum"] = allowed_8_types
    nt_props = (((transformed.get("properties") or {}).get("new_term_candidates") or {}).get("items") or {}).get("properties") or {}
    if isinstance(nt_props.get("proposed_type"), dict):
        nt_props["proposed_type"]["enum"] = allowed_8_types
    return transformed


def fourlayer_system_prompt(terms: list[dict[str, str]]) -> str:
    instructions = (REEXT_DIR / "llm_extraction_prompt.md").read_text(encoding="utf-8")
    example = {
        "schema_version": "dam-safety-agent-schema/2.0.0",
        "run_id": "example-run",
        "segment_id": "example-segment",
        "source_quality": "usable",
        "claims": [],
        "entity_mentions": [],
        "event_candidates": [],
        "relation_candidates": [],
        "new_term_candidates": [],
        "warnings": [],
    }
    ontology_refinement = (
        "\n\n【统一标注与抽取五条规范（v2.1，与第二章领域本体严格对齐）】\n"
        "规矩 1（废段一刀切不抽取）：\n"
        "   - 脱离正文叙述的纯观测数据表、Markdown 表格残片、测点参数/仪器常数表、封面目录残句，以及与具体大坝安全运行无关的科研申报书/通用方法综述，"
        "必须将 source_quality 设为 ocr_noise/parse_error/no_text，且 claims、entity_mentions、event_candidates、relation_candidates 全部输出空数组。\n"
        "规矩 2（仅保留 8 类实体，取消 EngineeringAsset）：\n"
        "   - 不再输出 EngineeringAsset、Organization、Unknown。全部大坝结构部位、细部构件及附属水工建筑物（含防渗帷幕、排水孔、溢洪道、导流洞、放空底孔、进水塔、闸门、启闭机、消力池、厂房等）统一标为 StructureUnit。\n"
        "   - 全部监测测点编号、监测孔及监测仪器设备名称（无论是否带编号，如 UPB1-8、渗压计、量水堰、水平位移计、真空激光准直系统）统一标为 MonitoringPoint。\n"
        "   - 水电站与水库枢纽全称/简称（如光照水电站、光照大坝、普定水库）标为 HydropowerStation。\n"
        "规矩 3（部位与病害分家，按最小独立名词划词）：\n"
        "   - 部位词只标位置（如大坝左岸、楼梯井、658m高程廊道），病害词只标现象本身（如贯穿性裂缝、渗漏、淘空），禁止将地名黏在病害词前（如不标“楼梯井裂缝”）。\n"
        "   - 并列短语必须拆分为独立原子提及（如“流道磨损、空蚀”拆为“流道”“磨损”“空蚀”；“闸门启闭机”拆为“闸门”“启闭机”）；不抽裸代词（该部位、该段、其余测点、各点），也不抽空泛泛指词（如单独的“处理”“异常”“缺陷”“措施”，以及“未发现异常”“检验是否存在施工缺陷”中的笼统询问/否定泛词）。\n"
        "规矩 4（7 类文本明示关系唯一连线口径）：\n"
        "   - 仅输出 ASSERTS_DEFECT、ASSERTS_ANOMALY、ASSERTS_STATE、ASSERTS_TREATMENT、INSTANCE_OF、LOCATED_AT、TREATS（不输出 REFERS_TO_STATION）。\n"
        "   - ASSERTS_ANOMALY 关联的异常事件必须以异常现象词（MonitoringAnomalyType，如损坏、无测值、测值偏高、脱落未观测、被落石砸坏）为锚点，不得以测点编号替代异常词。\n"
        "   - SafetyState 只输出 ASSERTS_STATE，不再额外输出冗余的 LOCATED_AT；LOCATED_AT 尾实体只能是 StructureUnit，且仅限同分句明确表述。\n"
        "   - 当段落中同时记载某项确认病害（DefectEvent）与针对该病害已实施的工程治理措施（TreatmentEvent，即便分写在相邻两句中）时，必须输出 TREATS（TreatmentEvent -> DefectEvent）。\n"
        "规矩 5（事实、条文与处置状态边界 + 高频词防漏 + 参考样卷粒度对齐）：\n"
        "   - 正常排查/复查稳定归入 SafetyState；可能/疑似/假设/应急预案情景归入 Hypothesis；考核评分标准与规范通用检查条文引述不建真实 DefectEvent。\n"
        "   - 建议/应尽快/拟采取/尚未实施/未落实不建 TreatmentEvent；原文具备明确已实施或施工中证据（如已完成、已基本完成、进行了……处理/灌浆/搬迁、已作……加固、采取……回填封堵、堵住渗漏、重新安装、更换……设备、完成……迁建）正常建 TreatmentEvent。\n"
        "   - 必须逐项核对输入字段 prelocated_anchors 中预定位的坝段、高程、测点、日期以及高频监测指标、运行工况、工程处置措施候选词，确认在原文叙述中成立后补齐对应实体与精确字符下标。\n"
        "   - 若输入提供 reference_examples（同领域标准参考样卷），请严格对齐样卷中的实体划词粗细与关系连线风格：对机电启闭机检查清单只提取主要水工/启闭设备主体，不琐碎拆抽螺栓、端盖、滤油器、油温等机械零配件；仅对确属纯数据表/解析错乱/非工程科研综述的片段判为 ocr_noise，对包含完整工程试验或结构叙述的段落保持 usable。"
    )
    return (
        instructions
        + ontology_refinement
        + "\n\n必须输出的 JSON 根对象示例：\n"
        + json.dumps(example, ensure_ascii=False)
        + "\n\n本批次冻结的受控术语表（所有请求共用）：\n"
        + json.dumps(terms, ensure_ascii=False)
    )


FLAT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "entities": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "text": {"type": "string"},
                    "entity_type": {
                        "type": "string",
                        "enum": [
                            "HydropowerStation",
                            "StructureUnit",
                            "MonitoringPoint",
                            "MonitoringIndicator",
                            "DefectType",
                            "MonitoringAnomalyType",
                            "TreatmentType",
                            "OperationCondition",
                        ],
                    },
                },
                "required": ["text", "entity_type"],
                "additionalProperties": False,
            },
        },
        "relations": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "relation_type": {
                        "type": "string",
                        "enum": [
                            "INSTANCE_OF",
                            "LOCATED_AT",
                            "TREATS",
                            "DETECTED_IN",
                            "ASSERTS_DEFECT",
                            "ASSERTS_ANOMALY",
                            "ASSERTS_STATE",
                            "ASSERTS_TREATMENT",
                        ],
                    },
                    "head_type": {"type": "string"},
                    "head_text": {"type": "string"},
                    "tail_type": {"type": "string"},
                    "tail_text": {"type": "string"},
                },
                "required": ["relation_type", "head_type", "head_text", "tail_type", "tail_text"],
                "additionalProperties": False,
            },
        },
        "has_confirmed_defect_or_anomaly": {"type": "boolean"},
        "segment_polarity": {
            "type": "string",
            "enum": ["confirmed_issue", "negated_or_safe", "hypothetical_uncertain", "no_safety_claim"],
        },
        "has_implemented_treatment": {"type": "boolean"},
    },
    "required": [
        "entities",
        "relations",
        "has_confirmed_defect_or_anomaly",
        "segment_polarity",
        "has_implemented_treatment",
    ],
    "additionalProperties": False,
}

FLAT_SYSTEM_PROMPT = (
    "你是水利水电工程文本信息抽取助手。请直接从输入的混凝土坝安全报告片段中抽取工程实体与三元组关系，"
    "并判断片段整体是否存在病害或监测异常（segment_polarity）以及是否包含工程处置措施（has_implemented_treatment）。"
    "实体类型仅限 HydropowerStation、StructureUnit、MonitoringPoint、MonitoringIndicator、"
    "DefectType、MonitoringAnomalyType、TreatmentType、OperationCondition；"
    "关系类型仅限 INSTANCE_OF、LOCATED_AT、TREATS、DETECTED_IN、ASSERTS_DEFECT、ASSERTS_ANOMALY、ASSERTS_STATE、ASSERTS_TREATMENT。"
    "请直接调用 submit_flat_triples 提交抽取结果。"
)


def _extract_json_from_choice(choice: dict[str, Any]) -> str:
    """优先读取 tool_calls.arguments；思考模式下若模型直接输出 JSON 正文，则提取最外层 JSON 对象。"""
    msg = choice.get("message") or {}
    tcs = msg.get("tool_calls") or []
    if tcs:
        args_str = str(((tcs[0] or {}).get("function") or {}).get("arguments") or "").strip()
        if args_str:
            return args_str
    raw = str(msg.get("content") or "").strip()
    if not raw:
        return ""
    fence = re.search(r"```(?:json)?\s*(\{[\s\S]*\})\s*```", raw, re.I)
    if fence:
        return fence.group(1).strip()
    s, e = raw.find("{"), raw.rfind("}")
    if s >= 0 and e > s:
        return raw[s : e + 1].strip()
    return raw


def call_deepseek_tool(
    base_url: str,
    api_key: str,
    model: str,
    system: str,
    user_content: str,
    tool_name: str,
    tool_desc: str,
    tool_params: dict[str, Any],
    max_tokens: int = 6000,
    timeout: int = 120,
    enable_thinking: bool = False,
) -> dict[str, Any]:
    use_thinking = bool(enable_thinking or ("reasoner" in model.lower()))
    endpoint_base = base_url.rstrip("/")
    # DeepSeek 思考模式下 /beta + 强制 tool_choice 会报 HTTP 400；思考模式改用标准入口 + tool_choice=auto
    if use_thinking:
        if endpoint_base.endswith("/beta"):
            endpoint_base = endpoint_base[:-5]
        body: dict[str, Any] = {
            "model": model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user_content},
            ],
            "max_tokens": max(max_tokens, 16384),
            "stream": False,
            "tools": [{
                "type": "function",
                "function": {
                    "name": tool_name,
                    "description": tool_desc,
                    "parameters": tool_params,
                },
            }],
            "tool_choice": "auto",
        }
        if "reasoner" not in model.lower():
            body["thinking"] = {"type": "enabled"}
    else:
        if not endpoint_base.endswith("/beta"):
            endpoint_base += "/beta"
        body = {
            "model": model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user_content},
            ],
            "thinking": {"type": "disabled"},
            "temperature": 0,
            "max_tokens": max_tokens,
            "stream": False,
            "tools": [{
                "type": "function",
                "function": {
                    "name": tool_name,
                    "description": tool_desc,
                    "strict": True,
                    "parameters": tool_params,
                },
            }],
            "tool_choice": {"type": "function", "function": {"name": tool_name}},
        }
    req = urllib.request.Request(
        endpoint_base + "/chat/completions",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def add_usage(acc: dict[str, int], u: dict[str, Any]) -> None:
    for k in ("prompt_tokens", "completion_tokens", "total_tokens", "prompt_cache_hit_tokens", "prompt_cache_miss_tokens"):
        if isinstance(u.get(k), int):
            acc[k] = acc.get(k, 0) + u[k]


def est_cost_cny(u: dict[str, int]) -> float:
    hit = u.get("prompt_cache_hit_tokens", 0)
    miss = u.get("prompt_cache_miss_tokens", u.get("prompt_tokens", 0) - hit)
    out = u.get("completion_tokens", 0)
    # DeepSeek Flash pricing (RMB per 1M tokens: cache_hit 0.02, cache_miss 1.0, output 2.0)
    return round((hit * 0.02 + miss * 1.0 + out * 2.0) / 1_000_000.0, 4)


def run_fourlayer(
    samples: list[dict[str, Any]],
    base_url: str,
    api_key: str,
    model: str,
    out_path: Path = OUT_FOURLAYER,
    enable_thinking: bool = False,
    two_pass: bool = False,
    few_shot_k: int = 0,
) -> dict[str, Any]:
    validator = load_validator()
    terms = load_controlled_terms()
    sys_prompt = fourlayer_system_prompt(terms)
    schema = strict_fourlayer_schema()
    retriever = DynamicFewShotRetriever(GOLD_V21_JSON) if few_shot_k > 0 else None
    run_id = "ch02-100-fourlayer-" + datetime.now().strftime("%Y%m%d-%H%M%S")

    ckpt_path = out_path.with_suffix(".ckpt.jsonl")
    results_by_id: dict[str, dict[str, Any]] = {}
    if ckpt_path.exists():
        for ln in ckpt_path.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    rec_old = json.loads(ln)
                    if rec_old.get("sample_id"):
                        results_by_id[rec_old["sample_id"]] = rec_old
                except Exception:
                    pass
    if results_by_id:
        print(f"[Four-layer] resumed {len(results_by_id)}/{len(samples)} from {ckpt_path.name}", flush=True)

    def worker(sample: dict[str, Any]) -> dict[str, Any]:
        anchors = extract_prelocated_anchors(sample["source_text"])
        payload: dict[str, Any] = {
            "run_id": run_id,
            "segment_id": sample["segment_id"],
            "station_hint": sample["station"],
            "source_doc": sample["source_doc"],
            "context_before": sample["context_before"],
            "source_text": sample["source_text"],
            "context_after": sample["context_after"],
            "prelocated_anchors": anchors,
            "span_rule": "claims和entity_mentions的span只能按source_text从0计数，不对上下文计数",
        }
        if retriever is not None:
            payload["reference_examples"] = retriever.retrieve(sample["source_text"], sample["sample_id"], k=few_shot_k)
        user_msg = (
            "请简明推理并调用 submit_dam_safety_extraction 提交完整 JSON（无需逐字数字符下标，确保 text 与原文逐字一致即可）：\n"
            + json.dumps(payload, ensure_ascii=False)
        )
        usage_acc: dict[str, int] = {}
        retries = 0
        last_err = ""
        api_model_seen = model

        # 思考模式第 1-2 次尝试开启思考；第 3 次自动降级为严格结构快抽兜底，确保单段超长不拖垮整批
        attempt_plan = (
            [(True, 16384, 120), (True, 24576, 150), (False, 8000, 90)]
            if enable_thinking
            else [(False, 6000, 90), (False, 8000, 120), (False, 8000, 120)]
        )
        for attempt, (use_thk, mtok, tmo) in enumerate(attempt_plan):
            if attempt > 0:
                retries += 1
                print(f"[Four-layer] retry#{attempt} {sample['sample_id']} (thinking={use_thk}, max_tokens={mtok}, prev_err={last_err[:80]})", flush=True)
                time.sleep(1.5 * attempt)
            try:
                resp = call_deepseek_tool(
                    base_url, api_key, model, sys_prompt, user_msg,
                    "submit_dam_safety_extraction",
                    "提交符合大坝安全模式层v2.1的结构化抽取候选",
                    schema, max_tokens=mtok, timeout=tmo,
                    enable_thinking=use_thk,
                )
                api_model_seen = resp.get("model") or api_model_seen
                add_usage(usage_acc, resp.get("usage") or {})
                choice = (resp.get("choices") or [{}])[0]
                content = _extract_json_from_choice(choice)
                if not content:
                    raise ValueError(f"empty model JSON output (finish_reason={choice.get('finish_reason')})")
                extracted = json.loads(content)

                # 可选两遍查漏复核：对照原文、五条统一规矩与预标高频词小抄自检并输出修正后的完整 JSON
                if two_pass and extracted.get("source_quality") not in {"ocr_noise", "parse_error", "no_text"}:
                    review_payload = {
                        "source_text": sample["source_text"],
                        "prelocated_anchors": anchors,
                        "first_pass_extraction": extracted,
                        "self_check_checklist": [
                            "1. 若原文属纯观测数表、参数表、封面残句或纯科研申报综述，立即改 source_quality=ocr_noise 并清空全部数组。",
                            "2. 核对 prelocated_anchors 中的监测指标、运行工况、工程处置措施、测点编号是否遗漏；已完工措施勿漏建 TreatmentEvent。",
                            "3. 核对是否把地名黏到病害词前、或未拆开并列词；删去裸代词及空泛泛指词（单独的“处理”“异常”“措施”及“未发现异常”中的“异常”）。",
                            "4. 核对 ASSERTS_ANOMALY 是否连向异常现象词而非测点编号，SafetyState 不附加多余 LOCATED_AT。",
                            "5. 核对规范条文或应急预案假设未误建为真实 DefectEvent，待实施建议未误建为 TreatmentEvent。",
                        ],
                    }
                    review_msg = (
                        "请对照原文与自检清单逐项核对 first_pass_extraction，补齐遗漏并修正错误后，"
                        "调用 submit_dam_safety_extraction 或直接输出完整的最终 JSON：\n"
                        + json.dumps(review_payload, ensure_ascii=False)
                    )
                    # 第二遍自检用严格 Schema 校验输出，确保结构完整且快速收口
                    resp2 = call_deepseek_tool(
                        base_url, api_key, model, sys_prompt, review_msg,
                        "submit_dam_safety_extraction",
                        "提交自检修正后的大坝安全模式层v2.1结构化抽取结果",
                        schema, max_tokens=8000, timeout=150,
                        enable_thinking=False,
                    )
                    add_usage(usage_acc, resp2.get("usage") or {})
                    choice2 = (resp2.get("choices") or [{}])[0]
                    content2 = _extract_json_from_choice(choice2)
                    if content2:
                        extracted = json.loads(content2)
                # Keep pre-repair raw extraction for rule ablations, plus validator repairs/quarantine
                raw_copy = copy.deepcopy(extracted)
                repaired, id_rep = validator.repair_local_ids(extracted)
                repaired, span_rep = validator.repair_unique_spans(repaired, sample["source_text"])
                repaired, rel_rep = validator.repair_reversed_relation_endpoints(repaired)
                init_errs = validator.validate(
                    repaired, sample["source_text"],
                    expected_run_id=run_id, expected_segment_id=sample["segment_id"],
                )
                sanitized = repaired
                quarantined: list[dict[str, Any]] = []
                rem_errs = init_errs
                if init_errs:
                    sanitized, quarantined, rem_errs = validator.quarantine_invalid_objects(
                        repaired, sample["source_text"],
                        expected_run_id=run_id, expected_segment_id=sample["segment_id"],
                    )
                err_cats = sorted({
                    (
                        "span_or_source_alignment" if ("span" in e or "source_text" in e or "原文" in e or "区间" in e)
                        else "relation_endpoint_type" if ("端点" in e or "endpoint" in e or "类型" in e)
                        else "treatment_status" if ("action_status" in e or "TreatmentEvent" in e or "处置" in e)
                        else "relation_evidence_ownership" if ("evidence" in e or "证据" in e or "claim_ids" in e)
                        else "other_schema"
                    )
                    for e in init_errs
                })
                return {
                    **sample,
                    "run_id": run_id,
                    "api_model": api_model_seen,
                    "retries": retries,
                    "usage": usage_acc,
                    "raw_machine_extraction": raw_copy,
                    "machine_extraction": repaired,
                    "sanitized_extraction": sanitized,
                    "machine_validation_status": "valid" if not init_errs else "invalid",
                    "post_quarantine_status": "clean_valid" if not init_errs else ("valid_with_quarantine" if not rem_errs else "invalid"),
                    "quarantined_objects": quarantined,
                    "initial_validation_errors": init_errs,
                    "remaining_validation_errors": rem_errs,
                    "error_categories": err_cats,
                    "mechanical_repairs_count": len(id_rep) + len(span_rep) + len(rel_rep),
                }
            except urllib.error.HTTPError as exc:
                body_txt = exc.read().decode("utf-8", errors="replace")[:500]
                last_err = f"HTTP {exc.code}: {body_txt}"
                if exc.code in (401, 402):
                    raise RuntimeError(last_err) from exc
            except Exception as exc:
                last_err = str(exc)[:500]

        raise RuntimeError(f"Four-layer failed for {sample['sample_id']}: {last_err}")

    pending = [s for s in samples if s["sample_id"] not in results_by_id]
    with ckpt_path.open("a", encoding="utf-8") as ckpt_f:
        with ThreadPoolExecutor(max_workers=8) as ex:
            futs = {ex.submit(worker, s): s["sample_id"] for s in pending}
            for fut in as_completed(futs):
                rec = fut.result()
                results_by_id[rec["sample_id"]] = rec
                ckpt_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                ckpt_f.flush()
                if len(results_by_id) % 5 == 0 or len(results_by_id) == len(samples):
                    print(f"[Four-layer] completed {len(results_by_id)}/{len(samples)}", flush=True)

    ordered = [results_by_id[s["sample_id"]] for s in samples]
    with out_path.open("w", encoding="utf-8") as f:
        for r in ordered:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    if ckpt_path.exists():
        ckpt_path.unlink()

    tot_usage: dict[str, int] = {}
    retry_samples = 0
    api_models = Counter()
    for r in ordered:
        add_usage(tot_usage, r["usage"])
        if r["retries"] > 0:
            retry_samples += 1
        api_models[r["api_model"]] += 1

    return {
        "run_id": run_id,
        "requested_model": model,
        "returned_models": dict(api_models),
        "sample_count": len(ordered),
        "retry_samples": retry_samples,
        "usage": tot_usage,
        "estimated_cost_cny": est_cost_cny(tot_usage),
        "clean_valid": sum(1 for r in ordered if r["machine_validation_status"] == "valid"),
        "triggered_quarantine": sum(1 for r in ordered if r["machine_validation_status"] != "valid"),
        "quarantined_objects_total": sum(len(r["quarantined_objects"]) for r in ordered),
    }


def run_flat_baseline(samples: list[dict[str, Any]], base_url: str, api_key: str, model: str) -> dict[str, Any]:
    run_id = "ch02-100-flat-" + datetime.now().strftime("%Y%m%d-%H%M%S")

    def worker(sample: dict[str, Any]) -> dict[str, Any]:
        payload = {
            "station": sample["station"],
            "source_doc": sample["source_doc"],
            "source_text": sample["source_text"],
        }
        user_msg = "请抽取以下大坝安全报告片段的实体、关系与状态：\n" + json.dumps(payload, ensure_ascii=False)
        usage_acc: dict[str, int] = {}
        retries = 0
        last_err = ""
        api_model_seen = model

        for attempt, mtok in enumerate((4000, 6000, 6000)):
            if attempt > 0:
                retries += 1
                time.sleep(1.5 * attempt)
            try:
                resp = call_deepseek_tool(
                    base_url, api_key, model, FLAT_SYSTEM_PROMPT, user_msg,
                    "submit_flat_triples",
                    "提交扁平实体与三元组抽取结果",
                    FLAT_SCHEMA, max_tokens=mtok, timeout=120,
                )
                api_model_seen = resp.get("model") or api_model_seen
                add_usage(usage_acc, resp.get("usage") or {})
                choice = (resp.get("choices") or [{}])[0]
                tcs = ((choice.get("message") or {}).get("tool_calls") or [])
                content = str(((tcs[0] if tcs else {}).get("function") or {}).get("arguments") or "").strip()
                if not content:
                    raise ValueError("empty tool_calls content")
                parsed = json.loads(content)
                return {
                    "sample_id": sample["sample_id"],
                    "segment_id": sample["segment_id"],
                    "api_model": api_model_seen,
                    "retries": retries,
                    "usage": usage_acc,
                    "flat_extraction": parsed,
                }
            except urllib.error.HTTPError as exc:
                body_txt = exc.read().decode("utf-8", errors="replace")[:500]
                last_err = f"HTTP {exc.code}: {body_txt}"
                if exc.code in (401, 402):
                    raise RuntimeError(last_err) from exc
            except Exception as exc:
                last_err = str(exc)[:500]

        raise RuntimeError(f"Flat baseline failed for {sample['sample_id']}: {last_err}")

    results_by_id: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(worker, s): s["sample_id"] for s in samples}
        for fut in as_completed(futs):
            rec = fut.result()
            results_by_id[rec["sample_id"]] = rec
            if len(results_by_id) % 20 == 0 or len(results_by_id) == len(samples):
                print(f"[Flat-baseline] completed {len(results_by_id)}/{len(samples)}", flush=True)

    ordered = [results_by_id[s["sample_id"]] for s in samples]
    with OUT_FLAT.open("w", encoding="utf-8") as f:
        for r in ordered:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

    tot_usage: dict[str, int] = {}
    for r in ordered:
        add_usage(tot_usage, r["usage"])
    return {
        "run_id": run_id,
        "requested_model": model,
        "sample_count": len(ordered),
        "usage": tot_usage,
        "estimated_cost_cny": est_cost_cny(tot_usage),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="DeepSeek 100 段四层与扁平抽取脚本（支持 v2.1 五条规范、思考模式与两遍查漏）")
    parser.add_argument("--fourlayer-only", action="store_true", help="仅重跑四层模式抽取，沿用既有扁平基线结果")
    parser.add_argument("--model", default="", help="覆盖 .env.local 中的 DEEPSEEK_MODEL（如 deepseek-chat / deepseek-reasoner）")
    parser.add_argument("--thinking", action="store_true", help="开启模型思考模式")
    parser.add_argument("--two-pass", action="store_true", help="开启两遍自检查漏复核")
    parser.add_argument("--out-suffix", default="", help="输出文件名后缀（如 _v21，避免覆盖旧版基线文件）")
    parser.add_argument("--limit", type=int, default=0, help="仅试跑前 N 段（如 --limit 3 用于接口冒烟验证；0 表示全量 100 段）")
    parser.add_argument("--sample-ids", default="", help="指定逗号分隔的样本编号试跑（如 KG2-0044,KG2-0123,KG2-0022）")
    parser.add_argument("--blind30-only", action="store_true", help="仅在 30 段独立盲测集上运行（零泄漏验证）")
    parser.add_argument("--few-shot-k", type=int, default=0, help="从 70 段校准集动态检索 k 份最相似参考样卷注入提示词（推荐 3）")
    args = parser.parse_args()

    load_local_env()
    api_key = os.getenv("DEEPSEEK_API_KEY", "")
    base_url = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
    model = args.model or os.getenv("DEEPSEEK_MODEL", "deepseek-flash")
    if not api_key:
        raise SystemExit("DEEPSEEK_API_KEY missing in .env.local")

    out_four = DATA_DIR / f"ch02_deepseek_100_fourlayer{args.out_suffix}.jsonl"
    out_sum = DATA_DIR / f"ch02_deepseek_100_summary{args.out_suffix}.json"

    samples = [json.loads(ln) for ln in RAW_100.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if args.blind30_only:
        gold_v21 = json.loads(GOLD_V21_JSON.read_text(encoding="utf-8"))
        blind_sids = {s["sample_id"] for s in gold_v21["samples"] if s.get("is_blind30")}
        samples = [s for s in samples if s["sample_id"] in blind_sids]
    elif args.sample_ids:
        wanted = {x.strip() for x in args.sample_ids.split(",") if x.strip()}
        samples = [s for s in samples if s["sample_id"] in wanted]
    elif args.limit > 0:
        samples = samples[: args.limit]
    else:
        assert len(samples) == 100, f"Expected 100 samples, got {len(samples)}"

    t0 = time.perf_counter()
    s_four = run_fourlayer(
        samples, base_url, api_key, model,
        out_path=out_four, enable_thinking=args.thinking, two_pass=args.two_pass,
        few_shot_k=args.few_shot_k,
    )
    if (args.fourlayer_only or args.blind30_only or args.limit > 0 or args.sample_ids) and OUT_SUMMARY.exists() and OUT_FLAT.exists():
        prev_sum = json.loads(OUT_SUMMARY.read_text(encoding="utf-8"))
        s_flat = prev_sum.get("flat_baseline") or {}
    else:
        s_flat = run_flat_baseline(samples, base_url, api_key, model)
    elapsed = round(time.perf_counter() - t0, 2)

    summary = {
        "executed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "schema_guideline": "v2.1-5rules",
        "official_model_name": model,
        "api_model_id": model,
        "thinking_mode": "enabled" if (args.thinking or "reasoner" in model.lower()) else "disabled",
        "two_pass_review": bool(args.two_pass),
        "few_shot_k": args.few_shot_k,
        "blind30_only": bool(args.blind30_only),
        "sample_count": len(samples),
        "elapsed_seconds": elapsed,
        "four_layer": s_four,
        "flat_baseline": s_flat,
    }
    out_sum.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
