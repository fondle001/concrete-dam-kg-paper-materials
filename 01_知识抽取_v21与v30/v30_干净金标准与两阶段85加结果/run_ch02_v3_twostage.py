# -*- coding: utf-8 -*-
"""
第二章三座混凝土坝 59 段 v3.0 两阶段解耦分层抽取脚本（含自然小节自动切分、表格去重、程序定位与确定性规则校验）。

架构亮点（零数据泄漏）：
1. 预处理：Word 合并单元格重复短语无损去重 + 长段（>340 字）自然小节自动切分（~150-300 字/段）；
2. Stage 0（段级可用性与领域相关性分流）：先过滤解析错乱、纯数表、规范条文、力学教材、行政宣传与建坝前选址段；
3. Stage 1（子段实体与原子陈述抽取 + 程序定位）：仅输出 8 类实体原文与原子事实陈述，由程序自动计算原文字符下标，不让大模型数下标；
4. Stage 2（状态复核与显式 R1 关系连线）：基于 Stage 1 已核实并编号的实体与陈述，专注完成 7 类 R1 显式关系连线与查漏纠偏；
5. Stage 3（规则校验）：在 `eval_ch02_v3.py` 中统一执行规则 1/2/3 独立消融与全量评测。

严格零泄漏约束：
- 动态少样本检索库仅从 39 段非盲测开发样本（is_blind30=False）构建；
- 评测 20 段独立盲测集时，任何盲测样本绝不进入检索库；
- 评测 39 段非盲测样本时，严格留一排除自身（sample_id != query_sid）。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
BASE_KG_DIR = Path(r"d:\2026-5-12大论文\知识图谱")
AGENT_DIR = BASE_KG_DIR / r"大坝缺陷知识图谱推理成果\知识图谱问答智能体"
ENV_FILE = AGENT_DIR / ".env.local"

sys.path.insert(0, str(SCRIPT_DIR))
import eval_ch02_v3 as ev3
import run_ch02_deepseek_100 as ds_old

GOLD_V3_JSON = DATA_DIR / "ch02_extraction_gold_3dams_v3_clean.json"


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


def call_chat_json(
    base_url: str,
    api_key: str,
    model: str,
    system: str,
    user_content: str,
    max_tokens: int = 4096,
    timeout: int = 120,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    endpoint_base = base_url.rstrip("/")
    if endpoint_base.endswith("/beta"):
        endpoint_base = endpoint_base[:-5]
    is_reasoner = "reasoner" in model.lower()
    body: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user_content},
        ],
        "max_tokens": max(max_tokens, 8192 if is_reasoner else max_tokens),
        "stream": False,
        "response_format": {"type": "json_object"},
    }
    if not is_reasoner:
        body["temperature"] = 0
        if "flash" in model.lower():
            body["thinking"] = {"type": "disabled"}
    else:
        body["max_tokens"] = max(max_tokens, 12288)

    req = urllib.request.Request(
        endpoint_base + "/chat/completions",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    api_model = str(data.get("model") or model)
    usage = data.get("usage") or {}
    choice = (data.get("choices") or [{}])[0]
    raw = str((choice.get("message") or {}).get("content") or "").strip()
    if not raw:
        raise ValueError(f"empty json response (finish_reason={choice.get('finish_reason')})")
    fence = re.search(r"```(?:json)?\s*(\{[\s\S]*\})\s*```", raw, re.I)
    if fence:
        raw = fence.group(1).strip()
    else:
        s, e = raw.find("{"), raw.rfind("}")
        if s >= 0 and e > s:
            raw = raw[s : e + 1].strip()
    return json.loads(raw), usage, api_model


def call_with_retry(
    base_url: str,
    api_key: str,
    model: str,
    system: str,
    user_content: str,
    usage_acc: dict[str, int],
    max_tokens: int = 4096,
    timeout: int = 120,
) -> tuple[dict[str, Any], str]:
    last_err = ""
    api_model = model
    for attempt in range(3):
        if attempt > 0:
            time.sleep(1.5 * attempt)
        try:
            obj, u, api_model = call_chat_json(
                base_url, api_key, model, system, user_content,
                max_tokens=max_tokens + attempt * 1500, timeout=timeout,
            )
            ds_old.add_usage(usage_acc, u)
            return obj, api_model
        except urllib.error.HTTPError as exc:
            body_txt = exc.read().decode("utf-8", errors="replace")[:400]
            last_err = f"HTTP {exc.code}: {body_txt}"
            if exc.code in (401, 402):
                raise RuntimeError(last_err) from exc
        except Exception as exc:
            last_err = str(exc)[:400]
    raise RuntimeError(f"API call failed after 3 attempts: {last_err}")


def fast_deterministic_unusable(source_text: str) -> str | None:
    t = (source_text or "").strip()
    nws = ev3.norm_ws(t)
    if not nws or len(nws) < 22:
        return "文本过短或空文档碎片"
    if "[空文档]" in t or "[docx解析错误" in t:
        return "空文档或文件解析错误"
    if "启动回函格式" in t or "资料需求清单" in t or "申请单位营业执照" in t:
        return "行政回函或资料清单表"
    if re.search(r"[…\.]{6,}\s*\d+", t):
        return "目录页残片"
    if nws.count("无测值") >= 4 and len(nws) <= 30:
        return "重复无测值列碎片"
    num_ratio = sum(1 for c in nws if c in "0123456789.-+|/:()（）") / max(1, len(nws))
    if num_ratio >= 0.50 and ("UPB" in t or "[表格" in t or len(nws) < 120):
        return "纯观测数值表"
    if re.search(r"序号\s+钻孔编号\s+孔口高程", t):
        return "纯钻孔参数表头"
    return None


class V3FewShotRetriever:
    """严格零泄漏 v3.0 少样本检索器：仅从 is_blind30=False 的 39 段非盲测开发样本构建。"""

    def __init__(self, gold_v3_path: Path = GOLD_V3_JSON) -> None:
        data = json.loads(gold_v3_path.read_text(encoding="utf-8"))
        self.pool = [s for s in data["samples"] if not s.get("is_blind30") and s.get("source_usable")]
        self.df: Counter[str] = Counter()
        raw_tfs = [self._ngrams(s["source_text"]) for s in self.pool]
        for tf in raw_tfs:
            for g in tf:
                self.df[g] += 1
        n_docs = max(1, len(self.pool))
        self.idf = {g: math.log((n_docs + 1) / (df + 1)) + 1.0 for g, df in self.df.items()}
        self.pool_vecs = [self._to_tfidf(tf) for tf in raw_tfs]

    @staticmethod
    def _ngrams(text: str) -> Counter[str]:
        s = ev3.norm_ws(text)[:800]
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

    def retrieve_stage1(self, query_text: str, query_sid: str, k: int = 3) -> list[dict[str, Any]]:
        if k <= 0:
            return []
        qv = self._to_tfidf(self._ngrams(query_text))
        scored = []
        for s, pv in zip(self.pool, self.pool_vecs):
            if s["sample_id"] == query_sid:
                continue
            scored.append((self._cos(qv, pv), s))
        scored.sort(key=lambda x: -x[0])
        out = []
        for _, s in scored[:k]:
            out.append({
                "source_text": ev3.deduplicate_table_repetitions(s["source_text"])[:450],
                "entities": [{"text": e["norm_text"], "entity_type": e["entity_type"]} for e in s["gold_entities"]],
                "claims_summary": [
                    {"text": x["text"][:80], "polarity_class": x["gold_polarity_class"]}
                    for x in s["gold_polarity_items"][:4]
                ],
                "treatment_summary": [
                    {"text": x["text"][:80], "treatment_status": x["gold_status"]}
                    for x in s["gold_treatment_items"][:3]
                ],
            })
        return out

    def retrieve_stage2(self, query_text: str, query_sid: str, k: int = 2) -> list[dict[str, Any]]:
        if k <= 0:
            return []
        qv = self._to_tfidf(self._ngrams(query_text))
        scored = []
        for s, pv in zip(self.pool, self.pool_vecs):
            if s["sample_id"] == query_sid or not s["gold_relations"]:
                continue
            scored.append((self._cos(qv, pv), s))
        scored.sort(key=lambda x: -x[0])
        out = []
        for _, s in scored[:k]:
            out.append({
                "source_text": ev3.deduplicate_table_repetitions(s["source_text"])[:380],
                "entities": [f"{e['norm_text']}({e['entity_type']})" for e in s["gold_entities"][:24]],
                "relations": [
                    {"relation_type": r["relation_type"], "source_key": r["source_key"], "target_key": r["target_key"]}
                    for r in s["gold_relations"]
                ],
            })
        return out


STAGE0_SYSTEM_PROMPT = """你是混凝土坝运行安全知识图谱语料质检专家。请判断给定文本片段是否属于“具体水电站或混凝土坝的运行安全有效段落”，仅返回合法 JSON 对象：
{"usable": true/false, "reason": "不超过25字的简明理由"}

【判定标准（必须严格区分）】
一、判定 usable = true（保留进入知识抽取）：
- 具体水电站/大坝的现场检查、水下检查、安全监测资料整编分析、测点异常/损毁/停测说明、结构病害/渗漏/裂缝/边坡/地质隐患评价、防渗灌浆与工程处置记录、竣工/蓄水安全鉴定或定期检查结论、具体电站的防洪抢险应急预案或稀遇洪水调度情景、流域地震台网维护记录、大坝开裂反馈仿真分析结论。
- 即使结论为“无异常、正常、稳定”或包含巡检结果表格（如日常巡视检查表标明正常/无），只要记载了具体电站工程对象的真实检查/监测结论，也必须判为 usable = true。

二、判定 usable = false（非运行安全事实废段，一律拦截）：
- 解析错乱、纯数值监测表、纯钻孔参数表头、目录页、封面残片、资料清单、行政启动回函格式表。
- 纯科研课题申报书/人工智能方法综述（无具体电站运行记录）。
- 纯国家标准/行业规范通用条文与检查评分细则引述（如《水电站大坝安全现场检查基本要求》第十六条通用检查清单、《溢洪道设计规范》荷载组合条文、水利部洪水风险图制图导则条文）。
- 纯结构力学/抗震计算基础理论教材推导或计算软件开发史介绍（如材料力学平截面假定、SRSS、韦斯特伽德附加质量、平差软件鉴定证书）。
- 纯行政管理内容（如地方卫生局防疫药品储备、防汛安全宣传教育/进校慰问/发手册/军地演练、通用“遇暴雨地震加强巡视”管理原则）。
- 建坝前初步设计阶段的变电所220kV出线方案对比与坝线选址地质比选（非建成大坝的运行安全档案）。
"""

STAGE1_SYSTEM_PROMPT = """你是混凝土坝运行安全知识图谱实体与原子陈述抽取专家（v3.0 规范）。
请基于输入的单个工程段落（已切分为自然小节），先按事实陈述拆分为原子主张（claims），再抽取出全部符合 8 类本体的原文实体（entities）。仅返回合法 JSON 对象：
{
  "claims": [
    {
      "claim_id": "C1",
      "text": "逐字复制自原文的完整分句或独立陈述",
      "claim_type": "defect_fact | monitoring_anomaly | safety_state | risk_hypothesis | treatment_record | general_fact",
      "polarity": "positive | negative",
      "certainty": "certain | possible | uncertain",
      "treatment_status": "implemented | non_implemented | none"
    }
  ],
  "entities": [
    {"text": "逐字复制自原文的实体词", "entity_type": "8类之一"}
  ]
}

【8 类受控实体及唯一归类口径（严格遵守）】
1. HydropowerStation：具体水电站/大坝/水库枢纽名称（如光照水电站、光照大坝、普定水电站、普定碾压混凝土拱坝、善泥坡水电站、阿珠水电站、乌图河水电站）。
2. StructureUnit：大坝主体及细部结构部位、高程层面、附属水工建筑物及防渗排水设施（如大坝、坝体、坝基、建基面、7号、8#坝段、11#坝段、597m层面、612m高程、廊道、灌浆平洞、左岸、右岸、坝肩、边坡、岸坡、防渗帷幕、河床悬挂式帷幕、辅助帷幕、辅助帷幕孔、排水孔、泄洪中孔、放空底孔、检修门槽、二期混凝土、门槽钢衬、门槽埋件、钢衬、喇叭口、闸门、启闭机、厂房、永久堵头、A-A断面、乌图河邻谷、古滑坡体等）。
3. MonitoringPoint：具体监测测点编号、监测孔、监测仪器与监测台网设备（如UPB1-1、PB5-9~11、LS3-8、R9-13、L6、Mya1-1、渗压计、测压管、量水堰、量水堰WEmRz-1、倒垂线、多点位移计、垂直位移仪、真空激光准直系统、压力表、扬压力观测孔、地下水位孔、绕坝渗流监测孔、检查孔、渗流监测设施、北盘江台网、水情站网、地震计、数据采集器、授时器、CDMA、数据卡、蓄电池、太阳能控制器）。切勿将监测仪器标为 StructureUnit！
4. MonitoringIndicator：被监测或分析的物理量与力学指标（如库水位、上游水位、下游水位、坝上水位、渗压、渗压水位、扬压力、扬压力强度系数、渗漏量、总渗漏量、坝基渗漏量、流量、渗流、水平位移、垂直位移、相对位移、相对垂直位移、沉陷、年变幅、年度最大位移量、温度、应力、坝体应力、坝体温度场、温度应力、拉应力、坝基承载力、透水率、岩体单位吸水量、抗剪强度、稳定系数、地下水位、压力）。
5. DefectType：具体结构病害、渗漏缺陷、边坡失稳或地质缺陷现象（如裂缝、贯穿性裂缝、贯穿性渗水裂缝、开裂、渗漏、渗水、绕渗、绕坝渗漏、分散渗漏、渗透、岩溶管道渗漏、溶洞、岩溶管道（作连通渗漏隐患主体时）、淤积、冲刷、冲刷破坏、冲毁、毁坏、脱开、弯曲、卷起、缺失、断开、冲蚀、钢筋外露、气蚀、塌陷、滑坡、弧型错台、蠕滑变形、蠕动变形、失稳、局部垮塌、滑移变形、边岸塌落、堵塞、故障、水淹、垮坝、漫坝、溃坝、混凝土缺陷、库岸失稳）。注意“渗漏”统一标 DefectType，不标 MonitoringIndicator。
6. MonitoringAnomalyType：监测序列或仪器本身的异常现象（如测值偏高、较设计值偏高、渗压较高、扬压力较大、规律与几何水准相反、无测值、未观测、缺乏监测数据、损坏、失效、突变、被施工破坏）。
7. TreatmentType：具体工程处置、修补、灌浆、加固或维护手段（如化学灌浆、帷幕灌浆、补强灌浆、封拱灌浆、接触灌浆、埋网挂钢丝网、堵住渗漏、回填封堵、清除洞内积渣、加固、加固保护、抵御泄洪冲刷保护处理、清理、修复、修补、堵漏、引排、扫孔、增加排水孔、疏通、重新安装、远程维护、现场维护、定期维护、更换各类设备、迁建、搬迁处理、温控措施、设置周边缝、紧急抢修、工程治理措施）。
8. OperationCondition：运行工况与外部荷载/环境条件（如正常蓄水位、水库蓄水、蓄水、泄洪、弃水、敞泄状态、局开工况、运行期、汛期、雨季、暴雨工况、多日连续降雨、水库水位持续涨落、放库、库空、温降、温升、较核水位、长期低水位运行、洪水、稀遇洪水、涨水段、洪峰段、退水段）。

【五条核心划词与陈述规则】
1. 原文逐字忠实：每个 text 必须逐字复制自输入文本，禁止改写、补字或捏造。
2. 部位与病害分家、并列构件拆分：如“泄洪弧门启闭机”拆为“泄洪弧门”“启闭机”；“故障闸门”拆为“闸门”“故障”；“二期混凝土缺失”拆为“二期混凝土”“缺失”；“楼梯井裂缝”拆为“楼梯井”“裂缝”；“4#和21#贯穿性裂缝”中的病害词只抽“贯穿性裂缝”（不把编号或地名黏进病害词）。
3. 严禁抽取空泛词、建筑材料、试验方法、地层断层编号及同义冗余变体：
   - 绝不单独抽取“缺陷”“工程缺陷”“施工缺陷”“处理”“加强处理”“异常”“措施”“灌浆（泛指）”“防渗工程”“干地施工方法”“测孔（泛称）”及裸代词（该部位、该段、其余测点、各点）。
   - 建筑材料名词（细砂、水泥、混凝土、钢筋等）绝不标为 TreatmentType；试验方法与施工统计量（压水试验、耗灰量、渗透特性、边坡稳定）不标为 MonitoringIndicator；通用地理/力学背景词（地基岩体、岩土体、滑动面、临空面、人工洞室、T1yn2、F72/F73断层、J3夹泥层、桩号如引10+210.67m）不标为 StructureUnit。
   - 同一段落中同类实体严禁重复抽取包含性冗余变体：例如已有“防渗帷幕”不再同时抽“左岸防渗帷幕/右岸防渗帷幕/左右岸防渗帷幕”；已有“普定碾压混凝土拱坝”不再同时抽“普定拱坝”；已有“坝体应力”不再同时抽“坝体应力分布/拱坝应力/应力”；已有“大坝左岸”不再同时抽“左岸”；已有“长期低水位运行”不再同时抽“低水位”。
   - 监测台网设备维护清单中具体列举的仪器硬件（如地震计、数据采集器、授时器、CDMA、数据卡、蓄电池、太阳能控制器）均标为 MonitoringPoint，不要漏抽；台站地名（如中寨、花贡、晴隆）不标为 MonitoringPoint。
4. 否定排查句与巡检模板表严格克制：
   - 在“并无涌水”“无明显渗漏”“无变形、无渗漏水、无开裂”“未见变形开裂”中，被否定的病害词不要抽为 DefectType；已确认病害与明确讨论的假设风险/成因推测（如“可能沿电缆渗透所致”“若发生垮坝漫坝”）正常抽取。
   - 遇到“[表格 ...]”日常巡视检查结果表（列举大量“检查内容”且结果全为“无”的模板行）：只抽取表头中的电站名、宏观受检部位（如枢纽区边坡、近坝库岸）、实测水位指标，以及结果明确标“正常”的行中的主要排水设施（如排水洞、排水孔、截水沟、排水沟），严禁把所有结果为“无”的模板检查细目（如土质边坡、岩质边坡、土石边坡、喷射混凝土层、崩塌堆积体、变形体、两岸坝肩边坡等）抽成实体！
5. 原子陈述必须按不同性质切短拆分（每条尽量 15 至 70 字）：
   - 同一句中若并存“实测异常/已确认缺陷”“正常/达标/排查无异常结论”“可能原因推测”“已实施处置”“待办整改建议”，必须按逗号/分号拆为各自独立的短 claim。
   - 凡表达“满足标准、满足规范要求、达到设计要求、质量优良、完好、正常、稳定、收敛、透水率小于1Lu、无异常”的现实检查或运行正常结论，claim_type 设为 safety_state，polarity 设为 negative；但若位于“之前应完成……安装调试完成、验收合格”等未来阶段计划条款内，属计划要求（non_implemented），绝不能标为 safety_state！
   - 应急预案/假设情景，claim_type 设为 risk_hypothesis，certainty 设为 possible，treatment_status 设为 non_implemented。
"""

STAGE2_SYSTEM_PROMPT = """你是混凝土坝运行安全知识图谱状态校验与显式关系连线专家（v3.0 规范）。
现在给定原文子段、Stage 1 已定位编号的原子陈述（claims）和已定位实体（entities），请完成两件事：
1) 复核每条陈述的最终安全极性与处置状态，并检查实体列表是否漏掉原文关键实体或误抽了违反规则的词；
2) 严格依据原文显式表述，在已确认的实体之间建立 7 类 R1 显式关系。

仅返回合法 JSON 对象：
{
  "claim_verdicts": [
    {
      "claim_id": "C1",
      "polarity_class": "confirmed_issue | negated_or_safe | hypothetical_uncertain | no_safety_claim",
      "treatment_status": "implemented | non_implemented | none"
    }
  ],
  "add_entities": [
    {"text": "原文遗漏的实体词", "entity_type": "8类之一"}
  ],
  "drop_entities": ["误抽的违规实体词原文"],
  "relations": [
    {
      "relation_type": "7类之一",
      "source_key": "事件类名或TreatmentType实体原文",
      "target_key": "实体原文（必须严格存在于实体列表中）",
      "evidence_claim_id": "C1"
    }
  ]
}

【7 类 R1 显式关系唯一连线铁律】
1. ASSERTS_DEFECT：source_key 固定为 "DefectEvent"，target_key 必须为 DefectType。仅当 evidence_claim 明确确认已发生/存在该结构缺陷（polarity_class = confirmed_issue）时建立；否定句、推测句、应急预案假设情景严禁建立。
2. INSTANCE_OF（病害）：source_key 固定为 "DefectEvent"，target_key 必须为 DefectType，与 ASSERTS_DEFECT 成对出现。
3. ASSERTS_ANOMALY：source_key 固定为 "MonitoringAnomaly"，target_key 必须为 MonitoringAnomalyType（严禁连向测点编号或指标词）。仅当 evidence_claim 明确确认监测异常或仪器损坏停测时建立。
4. INSTANCE_OF（异常）：source_key 固定为 "MonitoringAnomaly"，target_key 必须为 MonitoringAnomalyType，与 ASSERTS_ANOMALY 成对出现。
5. ASSERTS_STATE：source_key 固定为 "SafetyState"，target_key 必须是受检工程对象（StructureUnit、MonitoringPoint 或 HydropowerStation，严禁指向 DefectType 如涌水/渗漏）。仅当 evidence_claim 明确给出正常、完好、稳定、收敛、满足规范、无异常、无明显渗漏等安全结论时建立。
6. ASSERTS_TREATMENT：source_key 固定为 "TreatmentEvent"，target_key 必须为 TreatmentType。仅当 evidence_claim 具备明确已实施/已完成/在建施工证据（treatment_status = implemented）时建立；建议、拟采取、应尽快、未落实、计划、应急抢修严禁建立。
7. LOCATED_AT：source_key 仅限 "DefectEvent"、"MonitoringAnomaly" 或 "TreatmentEvent"，target_key 必须为 StructureUnit（严禁指向 MonitoringPoint 或 HydropowerStation），且仅当该 StructureUnit 与对应已确认事件或已实施处置在同一分句明确搭配定位时建立；SafetyState 严禁建立 LOCATED_AT。
8. TREATS：source_key 必须为已实施的 TreatmentType 实体原文，target_key 必须为已确认的 DefectType 实体原文，仅当原文明确写出该已实施处置针对治理该项病害时建立。

【重要核查要点（逐条检查，避免漏边与误边）】
1. 固定头节点格式：ASSERTS_DEFECT 的 source_key 必须是字面量 "DefectEvent"；ASSERTS_ANOMALY 必须是 "MonitoringAnomaly"；ASSERTS_STATE 必须是 "SafetyState"；ASSERTS_TREATMENT 必须是 "TreatmentEvent"（绝对不要把处置词本身写进 source_key！）；只有 TREATS 的 source_key 才是 TreatmentType 实体原文。
2. 已实施处置中的历史病害同步确认：当陈述记载了对某项真实病害已完成治理（如“对大坝左岸的4#和21#贯穿性裂缝及楼梯井裂缝进行了化学灌浆处理”“对溶洞采取回填封堵”“堵住岩溶管道渗漏”），该病害本身属于已确认历史缺陷，必须同时输出病害的 ASSERTS_DEFECT + INSTANCE_OF + LOCATED_AT 以及处置的 ASSERTS_TREATMENT + LOCATED_AT + TREATS，且对该条款同时维持 confirmed_issue 与 implemented！
3. 事实已发生、仅成因推测的病害：当陈述说“初步分析了坝体开裂的原因”“普定拱坝体贯穿裂缝的产生可能是由于放库+温降产生的”，仅“成因”属推测，而“开裂”“贯穿裂缝”本身是已发生的真实病害，必须输出 ASSERTS_DEFECT + INSTANCE_OF + LOCATED_AT(DefectEvent->坝体)。
4. 严格克制 ASSERTS_STATE：只对原文明确给出“安全/正常/完好/稳定/无异常/无影响/透水率小于1Lu”现实检查结论的主受检对象建 ASSERTS_STATE；绝不对施工计划条款（如“之前应完成……安装调试完成、验收合格，具备正常运用条件”）或施工耗灰量规律（如“耗灰量多数正常”）建 ASSERTS_STATE！
5. 已实施处置必配关系：只要原文明确说明某项工程措施或维护工作“已基本完成/已完成/进行了……/开展了……/定期维护/远程维护/现场维护/更换各类设备/迁建/帷幕灌浆验收”，必须为该 TreatmentType 建 ASSERTS_TREATMENT(TreatmentEvent -> T)，并在同分句存在明确施工部位时建 LOCATED_AT(TreatmentEvent -> S)。
6. 在 drop_entities 中主动清理违规词：剔除建筑材料词、试验/统计词、地层/断层编号、同句冗余方向变体（如已有防渗帷幕则删左岸防渗帷幕等）以及巡检全“无”模板细目。
7. 若原文全为应急预案假设情景（hypothetical_uncertain）或计划建议（non_implemented），relations 必须为空数组 []！
"""

FLAT_V3_SYSTEM_PROMPT = """你是水利水电工程文本信息抽取助手。请直接从输入的大坝安全报告片段中一次性抽取 8 类实体与 7 类显式关系，并判断片段整体的安全极性与处置状态。仅返回合法 JSON 对象：
{
  "source_quality": "usable | non_operational_or_noise",
  "entities": [{"text": "...", "entity_type": "HydropowerStation|StructureUnit|MonitoringPoint|MonitoringIndicator|DefectType|MonitoringAnomalyType|TreatmentType|OperationCondition"}],
  "relations": [{"relation_type": "ASSERTS_DEFECT|ASSERTS_ANOMALY|ASSERTS_STATE|ASSERTS_TREATMENT|INSTANCE_OF|LOCATED_AT|TREATS", "source_key": "DefectEvent|MonitoringAnomaly|SafetyState|TreatmentEvent或TreatmentType实体原文", "target_key": "目标实体原文"}],
  "segment_polarity": "confirmed_issue | negated_or_safe | hypothetical_uncertain | no_safety_claim",
  "segment_treatment_status": "implemented | non_implemented | none"
}
关系格式说明：ASSERTS_DEFECT/INSTANCE_OF(DefectEvent->病害词)、ASSERTS_ANOMALY/INSTANCE_OF(MonitoringAnomaly->异常词)、ASSERTS_STATE(SafetyState->受检部位或测点)、ASSERTS_TREATMENT(TreatmentEvent->已实施处置词)、LOCATED_AT(事件类名->结构部位)、TREATS(已实施处置词->病害词)。"""


def run_twostage_for_sample(
    sample: dict[str, Any],
    base_url: str,
    api_key: str,
    model: str,
    stage2_model: str,
    retriever: V3FewShotRetriever | None,
    few_shot_k: int,
) -> dict[str, Any]:
    sid = sample["sample_id"]
    src = sample["source_text"]
    usage_acc: dict[str, int] = {}
    api_model_seen = model

    # Stage 0: Deterministic fast-reject + LLM segment usability triage
    fast_reason = fast_deterministic_unusable(src)
    if fast_reason:
        return {
            "sample_id": sid,
            "station": sample["station"],
            "is_blind30": bool(sample.get("is_blind30")),
            "source_text": src,
            "source_quality": "non_operational_or_noise",
            "triage_reason": fast_reason,
            "chunks_count": 0,
            "claims": [],
            "entities": [],
            "relations": [],
            "api_model": api_model_seen,
            "usage": usage_acc,
        }

    dedup_src = ev3.deduplicate_table_repetitions(src)
    triage_payload = {
        "station": sample["station"],
        "source_doc": sample.get("source_doc", ""),
        "source_text": dedup_src[:900],
    }
    triage_obj, api_model_seen = call_with_retry(
        base_url, api_key, model, STAGE0_SYSTEM_PROMPT,
        "请判断以下大坝报告片段是否有效：\n" + json.dumps(triage_payload, ensure_ascii=False),
        usage_acc, max_tokens=512, timeout=90,
    )
    if not triage_obj.get("usable", True):
        return {
            "sample_id": sid,
            "station": sample["station"],
            "is_blind30": bool(sample.get("is_blind30")),
            "source_text": src,
            "source_quality": "non_operational_or_noise",
            "triage_reason": str(triage_obj.get("reason") or "Stage0拦截"),
            "chunks_count": 0,
            "claims": [],
            "entities": [],
            "relations": [],
            "api_model": api_model_seen,
            "usage": usage_acc,
        }

    # Chunking
    chunks = ev3.auto_chunk_text(src, max_chunk_chars=300)
    seg_header = dedup_src[:90]
    merged_claims: list[dict[str, Any]] = []
    merged_ents: list[dict[str, Any]] = []
    seen_ents: set[tuple[str, str]] = set()
    merged_rels: list[dict[str, Any]] = []
    seen_rels: set[tuple[str, str, str, str]] = set()
    claim_counter = 0

    for cidx, ch_txt in enumerate(chunks, 1):
        anchors = ds_old.extract_prelocated_anchors(ch_txt)
        s1_payload: dict[str, Any] = {
            "station": sample["station"],
            "source_doc": sample.get("source_doc", ""),
            "chunk_index": f"{cidx}/{len(chunks)}",
            "chunk_text": ch_txt,
            "prelocated_anchors": anchors,
        }
        if len(chunks) > 1 and cidx > 1:
            s1_payload["parent_segment_header_context_only"] = seg_header
        if retriever is not None and few_shot_k > 0:
            s1_payload["reference_examples"] = retriever.retrieve_stage1(ch_txt, sid, k=few_shot_k)

        s1_obj, api_model_seen = call_with_retry(
            base_url, api_key, model, STAGE1_SYSTEM_PROMPT,
            "请抽取该子段的原子陈述与 8 类实体：\n" + json.dumps(s1_payload, ensure_ascii=False),
            usage_acc, max_tokens=3000, timeout=120,
        )

        # Ground Stage 1 claims & entities programmatically
        local_claims: list[dict[str, Any]] = []
        cid_map: dict[str, str] = {}
        for rc in (s1_obj.get("claims") or []):
            ctext = str(rc.get("text") or "").strip()
            if not ctext:
                continue
            claim_counter += 1
            global_cid = f"C{claim_counter}"
            local_cid = str(rc.get("claim_id") or global_cid)
            cid_map[local_cid] = global_cid
            local_claims.append({
                "claim_id": global_cid,
                "text": ctext,
                "claim_type": str(rc.get("claim_type") or "general_fact"),
                "polarity": str(rc.get("polarity") or "positive"),
                "certainty": str(rc.get("certainty") or "certain"),
                "treatment_status": str(rc.get("treatment_status") or "none"),
            })

        local_ents: list[dict[str, Any]] = []
        local_ent_seen: set[tuple[str, str]] = set()
        for re_obj in (s1_obj.get("entities") or []):
            etxt = str(re_obj.get("text") or "").strip()
            etp = str(re_obj.get("entity_type") or "").strip()
            nt = ev3.norm_ws(etxt)
            if not nt or etp not in ev3.VALID_8_ENTITY_TYPES:
                continue
            st, ed = ev3.find_ws_tolerant(ch_txt, etxt)
            if st < 0:
                continue
            grounded = ch_txt[st:ed]
            nt = ev3.norm_ws(grounded)
            if (nt, etp) not in local_ent_seen:
                local_ent_seen.add((nt, etp))
                local_ents.append({"text": nt, "entity_type": etp})

        # Stage 2: Status verification + R1 relation linking
        s2_payload: dict[str, Any] = {
            "station": sample["station"],
            "chunk_text": ch_txt,
            "claims": local_claims,
            "entities": local_ents,
        }
        if len(chunks) > 1 and cidx > 1:
            s2_payload["parent_segment_header_context_only"] = seg_header
        if retriever is not None and few_shot_k > 0:
            s2_payload["relation_examples"] = retriever.retrieve_stage2(ch_txt, sid, k=min(2, few_shot_k))

        s2_obj, api_model_s2 = call_with_retry(
            base_url, api_key, stage2_model, STAGE2_SYSTEM_PROMPT,
            "请复核陈述状态、查漏实体并建立 7 类 R1 显式关系：\n" + json.dumps(s2_payload, ensure_ascii=False),
            usage_acc, max_tokens=4096, timeout=180,
        )
        api_model_seen = f"{api_model_seen}+{api_model_s2}" if api_model_s2 != api_model_seen else api_model_seen

        # Apply Stage 2 claim verdict refinements
        verdict_map = {str(v.get("claim_id") or ""): v for v in (s2_obj.get("claim_verdicts") or [])}
        for lc in local_claims:
            v = verdict_map.get(lc["claim_id"])
            if v:
                pcls = str(v.get("polarity_class") or "")
                tstat = str(v.get("treatment_status") or "")
                if pcls == "confirmed_issue":
                    if lc["claim_type"] not in {"defect_fact", "monitoring_anomaly"}:
                        lc["claim_type"] = "defect_fact"
                    lc["polarity"] = "positive"
                    lc["certainty"] = "certain"
                elif pcls == "negated_or_safe":
                    lc["claim_type"] = "safety_state"
                    lc["polarity"] = "negative"
                    lc["certainty"] = "certain"
                elif pcls == "hypothetical_uncertain":
                    lc["claim_type"] = "risk_hypothesis"
                    lc["certainty"] = "possible"
                elif pcls == "no_safety_claim":
                    lc["claim_type"] = "general_fact"
                if tstat in {"implemented", "non_implemented", "none"}:
                    lc["treatment_status"] = tstat
            merged_claims.append(lc)

        # Apply Stage 2 drop_entities & add_entities
        drop_norms = {ev3.norm_ws(str(x)) for x in (s2_obj.get("drop_entities") or []) if str(x).strip()}
        chunk_final_ents: list[dict[str, Any]] = []
        for le in local_ents:
            if le["text"] in drop_norms:
                continue
            chunk_final_ents.append(le)
        for ae in (s2_obj.get("add_entities") or []):
            etxt = str(ae.get("text") or "").strip()
            etp = str(ae.get("entity_type") or "").strip()
            if not etxt or etp not in ev3.VALID_8_ENTITY_TYPES:
                continue
            st, ed = ev3.find_ws_tolerant(ch_txt, etxt)
            if st < 0:
                continue
            nt = ev3.norm_ws(ch_txt[st:ed])
            if nt not in drop_norms:
                chunk_final_ents.append({"text": nt, "entity_type": etp})

        for e in chunk_final_ents:
            key = (e["text"], e["entity_type"])
            if key not in seen_ents:
                seen_ents.add(key)
                merged_ents.append(e)

        # Collect Stage 2 relations
        for r in (s2_obj.get("relations") or []):
            rt = str(r.get("relation_type") or "").strip()
            sk = ev3.norm_ws(str(r.get("source_key") or ""))
            tk = ev3.norm_ws(str(r.get("target_key") or ""))
            ecid = str(r.get("evidence_claim_id") or "")
            ecid = cid_map.get(ecid, ecid)
            if not rt or not sk or not tk:
                continue
            rkey = (rt, sk, tk, ecid)
            if rkey not in seen_rels:
                seen_rels.add(rkey)
                merged_rels.append({
                    "relation_type": rt,
                    "source_key": sk,
                    "target_key": tk,
                    "evidence_claim_id": ecid,
                })

    return {
        "sample_id": sid,
        "station": sample["station"],
        "is_blind30": bool(sample.get("is_blind30")),
        "source_text": src,
        "source_quality": "usable",
        "triage_reason": str(triage_obj.get("reason") or "有效运行段"),
        "chunks_count": len(chunks),
        "claims": merged_claims,
        "entities": merged_ents,
        "relations": merged_rels,
        "api_model": api_model_seen,
        "usage": usage_acc,
    }


def run_flat_v3_for_sample(sample: dict[str, Any], base_url: str, api_key: str, model: str) -> dict[str, Any]:
    sid = sample["sample_id"]
    src = sample["source_text"]
    usage_acc: dict[str, int] = {}
    payload = {
        "station": sample["station"],
        "source_doc": sample.get("source_doc", ""),
        "source_text": src,
    }
    obj, api_model = call_with_retry(
        base_url, api_key, model, FLAT_V3_SYSTEM_PROMPT,
        "请抽取以下大坝安全报告片段的实体、关系与状态：\n" + json.dumps(payload, ensure_ascii=False),
        usage_acc, max_tokens=3000, timeout=120,
    )
    return {
        "sample_id": sid,
        "source_text": src,
        "api_model": api_model,
        "usage": usage_acc,
        "flat_extraction": obj,
    }


def flat_v3_to_eval_pred(rec: dict[str, Any]) -> dict[str, Any]:
    fe = rec.get("flat_extraction") or {}
    if fe.get("source_quality") == "non_operational_or_noise":
        return {
            "entities": set(),
            "relations": set(),
            "claim_pol_preds": [],
            "claim_trt_preds": [],
            "segment_polarity": "no_safety_claim",
            "segment_treatment": "none",
        }
    ents = set()
    for e in (fe.get("entities") or []):
        nt = ev3.norm_ws(str(e.get("text") or ""))
        tp = str(e.get("entity_type") or "")
        if nt and tp in ev3.VALID_8_ENTITY_TYPES:
            ents.add((nt, tp))
    rels = set()
    for r in (fe.get("relations") or []):
        rt = str(r.get("relation_type") or "")
        sk = ev3.norm_ws(str(r.get("source_key") or ""))
        tk = ev3.norm_ws(str(r.get("target_key") or ""))
        if rt in ev3.VALID_7_RELATION_TYPES and sk and tk:
            rels.add((rt, sk, tk))
    return {
        "entities": ents,
        "relations": rels,
        "claim_pol_preds": [],
        "claim_trt_preds": [],
        "segment_polarity": str(fe.get("segment_polarity") or "no_safety_claim"),
        "segment_treatment": str(fe.get("segment_treatment_status") or "none"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="v3.0 59 段两阶段解耦抽取与评测脚本")
    parser.add_argument("--model", default="deepseek-chat", help="Stage 0/1 与扁平基线模型名")
    parser.add_argument("--stage2-model", default="", help="Stage 2 状态复核与关系推理模型（留空则与 --model 相同，推荐 deepseek-reasoner）")
    parser.add_argument("--few-shot-k", type=int, default=3, help="零泄漏非盲测样卷检索数量（默认 3）")
    parser.add_argument("--out-tag", default="ds_chat_v3", help="输出标签前缀")
    parser.add_argument("--run-flat", action="store_true", help="同时重跑同模型的单步扁平提示基线")
    parser.add_argument("--workers", type=int, default=6, help="并发线程数")
    parser.add_argument("--sample-ids", default="", help="可选逗号分隔试跑样本 ID")
    parser.add_argument("--blind20-only", action="store_true", help="仅运行 20 段严格零泄漏盲测子集")
    parser.add_argument("--resume-from", default="", help="可选：从已有 jsonl 结果文件复用已完成样本，避免重复调用 API")
    args = parser.parse_args()

    load_local_env()
    api_key = os.getenv("DEEPSEEK_API_KEY", "")
    base_url = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
    if not api_key:
        raise SystemExit("DEEPSEEK_API_KEY missing in .env.local")

    gold_data = json.loads(GOLD_V3_JSON.read_text(encoding="utf-8"))
    all_samples = gold_data["samples"]
    if args.blind20_only:
        samples = [s for s in all_samples if s.get("is_blind30")]
    elif args.sample_ids:
        wanted = {x.strip() for x in args.sample_ids.split(",") if x.strip()}
        samples = [s for s in all_samples if s["sample_id"] in wanted]
    else:
        samples = all_samples

    retriever = V3FewShotRetriever(GOLD_V3_JSON) if args.few_shot_k > 0 else None
    out_ts = DATA_DIR / f"ch02_v3_twostage_{args.out_tag}.jsonl"
    out_flat = DATA_DIR / f"ch02_v3_flat_{args.out_tag}.jsonl"
    out_eval = DATA_DIR / f"ch02_v3_eval_{args.out_tag}.json"

    t0 = time.perf_counter()
    results_by_id: dict[str, dict[str, Any]] = {}
    if args.resume_from and Path(args.resume_from).exists():
        for ln in Path(args.resume_from).read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    r = json.loads(ln)
                    results_by_id[r["sample_id"]] = r
                except Exception:
                    pass
    ckpt = out_ts.with_suffix(".ckpt.jsonl")
    if ckpt.exists():
        for ln in ckpt.read_text(encoding="utf-8").splitlines():
            if ln.strip():
                try:
                    r = json.loads(ln)
                    results_by_id[r["sample_id"]] = r
                except Exception:
                    pass
    if results_by_id:
        print(f"[TwoStage] resumed {len(results_by_id)}/{len(samples)}", flush=True)

    stage2_model = args.stage2_model or args.model
    pending = [s for s in samples if s["sample_id"] not in results_by_id]
    with ckpt.open("a", encoding="utf-8") as cf:
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = {
                ex.submit(run_twostage_for_sample, s, base_url, api_key, args.model, stage2_model, retriever, args.few_shot_k): s["sample_id"]
                for s in pending
            }
            for fut in as_completed(futs):
                rec = fut.result()
                results_by_id[rec["sample_id"]] = rec
                cf.write(json.dumps(rec, ensure_ascii=False) + "\n")
                cf.flush()
                if len(results_by_id) % 5 == 0 or len(results_by_id) == len(samples):
                    print(f"[TwoStage] completed {len(results_by_id)}/{len(samples)}", flush=True)

    ordered = [results_by_id[s["sample_id"]] for s in samples]
    with out_ts.open("w", encoding="utf-8") as f:
        for r in ordered:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    if ckpt.exists():
        ckpt.unlink()

    flat_ordered: list[dict[str, Any]] = []
    if args.run_flat:
        flat_by_id: dict[str, dict[str, Any]] = {}
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = {ex.submit(run_flat_v3_for_sample, s, base_url, api_key, args.model): s["sample_id"] for s in samples}
            for fut in as_completed(futs):
                rec = fut.result()
                flat_by_id[rec["sample_id"]] = rec
                if len(flat_by_id) % 10 == 0 or len(flat_by_id) == len(samples):
                    print(f"[Flat] completed {len(flat_by_id)}/{len(samples)}", flush=True)
        flat_ordered = [flat_by_id[s["sample_id"]] for s in samples]
        with out_flat.open("w", encoding="utf-8") as f:
            for r in flat_ordered:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")

    elapsed = round(time.perf_counter() - t0, 2)
    tot_usage: dict[str, int] = {}
    for r in ordered:
        ds_old.add_usage(tot_usage, r.get("usage") or {})

    # Evaluate ablations on full subset and blind20 subset
    subset_sids = {s["sample_id"] for s in samples}
    blind_sids = {s["sample_id"] for s in samples if s.get("is_blind30")}
    ablation_cfgs = [
        ("两阶段分层提示（未校验）", (False, False, False)),
        ("+ 规则一（定位与端点约束）", (True, False, False)),
        ("+ 规则二（否定与推测校验）", (False, True, False)),
        ("+ 规则三（处置实施核验）", (False, False, True)),
        ("本文方法（两阶段分层抽取+全规则校验）", (True, True, True)),
    ]

    eval_report: dict[str, Any] = {
        "executed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "model": args.model,
        "stage2_model": stage2_model,
        "few_shot_k": args.few_shot_k,
        "sample_count": len(samples),
        "blind_count": len(blind_sids),
        "elapsed_seconds": elapsed,
        "usage": tot_usage,
        "full_set": {},
        "blind_set": {},
    }

    # Also compute Dict+Regex baseline on exact same v3.0 gold standard for fair comparison
    import eval_ch02_experiments as ev_old
    dict_terms = ev_old._load_controlled_dict()
    dict_map = {}
    for s in samples:
        dres = ev_old._run_dict_regex_baseline(s["source_text"], dict_terms, s)
        dict_map[s["sample_id"]] = {
            "entities": {
                (nt, ev3.normalize_entity_type_v3(nt, tp, True))
                for nt, tp in dres["entities"]
            },
            "relations": {(rt, h, t) for rt, h, t, _ in dres["relations"]},
            "claim_pol_preds": dres["claim_pol_preds"],
            "claim_trt_preds": dres["claim_trt_preds"],
            "segment_polarity": dres["segment_polarity"],
            "segment_treatment": dres["segment_treatment"],
        }
    eval_report["full_set"]["词典与正则匹配"] = ev3.evaluate_predictions_on_v3(all_samples, dict_map, subset_sids)
    if blind_sids:
        eval_report["blind_set"]["词典与正则匹配"] = ev3.evaluate_predictions_on_v3(all_samples, dict_map, blind_sids)

    if flat_ordered:
        fp_map = {r["sample_id"]: flat_v3_to_eval_pred(r) for r in flat_ordered}
        eval_report["full_set"]["单步扁平提示"] = ev3.evaluate_predictions_on_v3(all_samples, fp_map, subset_sids)
        if blind_sids:
            eval_report["blind_set"]["单步扁平提示"] = ev3.evaluate_predictions_on_v3(all_samples, fp_map, blind_sids)

    for label, (r1, r2, r3) in ablation_cfgs:
        pmap = {r["sample_id"]: ev3.apply_v3_rules_to_twostage(r, r1, r2, r3) for r in ordered}
        eval_report["full_set"][label] = ev3.evaluate_predictions_on_v3(all_samples, pmap, subset_sids)
        if blind_sids:
            eval_report["blind_set"][label] = ev3.evaluate_predictions_on_v3(all_samples, pmap, blind_sids)

    out_eval.write_text(json.dumps(eval_report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n=== EVALUATION SUMMARY (FULL SET) ===")
    for k, v in eval_report["full_set"].items():
        print(f"  {k}: ENT F1={v['entity']['f1']}% (P={v['entity']['precision']}, R={v['entity']['recall']}, exact={v['entity_exact']['f1']}) | "
              f"REL F1={v['relation']['f1']}% (P={v['relation']['precision']}, R={v['relation']['recall']}) | "
              f"POL F1={v['polarity']['f1']}% (neg_fp={v['polarity']['negated_false_defect']}) | "
              f"TRT F1={v['treatment']['f1']}% (non_impl_fp={v['treatment']['non_impl_false_upgrade']})")
    if eval_report["blind_set"]:
        print("\n=== EVALUATION SUMMARY (STRICT ZERO-LEAKAGE BLIND SET) ===")
        for k, v in eval_report["blind_set"].items():
            print(f"  {k}: ENT F1={v['entity']['f1']}% (P={v['entity']['precision']}, R={v['entity']['recall']}, exact={v['entity_exact']['f1']}) | "
                  f"REL F1={v['relation']['f1']}% (P={v['relation']['precision']}, R={v['relation']['recall']}) | "
                  f"POL F1={v['polarity']['f1']}% (neg_fp={v['polarity']['negated_false_defect']}) | "
                  f"TRT F1={v['treatment']['f1']}% (non_impl_fp={v['treatment']['non_impl_false_upgrade']})")
    print(f"\nSaved: {out_ts} & {out_eval} (elapsed={elapsed}s)")


if __name__ == "__main__":
    main()
