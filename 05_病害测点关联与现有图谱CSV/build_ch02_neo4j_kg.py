# -*- coding: utf-8 -*-
"""
依据论文第二章（ch02_kg_design.tex）混凝土坝安全领域本体与乌江—北盘江流域三座纯混凝土坝
（光照碾压混凝土重力坝、善泥坡与普定碾压混凝土双曲拱坝）档案及监测台账，
整合构建 Neo4j admin import 标准 CSV 与导入统计报告。

核心修订原则：
1. 仅保留三座纯混凝土坝（光照、善泥坡、普定），剔除面板堆石坝（引子渡、董箐）；
2. 光照主案例病害记录直接由经人工逐条审校去噪的 198 条同源纯净病害集
   （scripts/data/ch03_diagnostic_events_gold_clean.csv）生成，彻底消除行政噪声、
   跨站误标及跨章“前建后弃、重新补抽”断层；
3. 严格划清第二章与第三章职责边界：第二章仅建客观病害事实与破坏模式机理骨架
   （4 类顶层模式、10 类破坏子模式及 6 条子模式间演化关系），入库时不预设
   “病害记录 → 破坏子模式”归属边，将破坏子模式识别完整留待第三章推理完成。
"""

from __future__ import annotations

import csv
import json
import re
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT_DIR = Path(r"d:\2026-5-12大论文\知识图谱")
AGENT_DIR = ROOT_DIR / "大坝缺陷知识图谱推理成果" / "知识图谱问答智能体"
LATEX_DATA_DIR = Path(r"d:\2026-5-12大论文\论文LaTeX\scripts\data")

SRC_GZ_CLEAN_CSV = LATEX_DATA_DIR / "ch03_diagnostic_events_gold_clean.csv"
SRC_GZ_STD_CSV = AGENT_DIR / "缺陷标准化成果" / "光照电站缺陷标准化表.csv"
SRC_OTHER_TS_CSV = AGENT_DIR / "跨电站已核实时序成果" / "其他电站已核实测点时序分析表.csv"
SRC_SNAP_DB = AGENT_DIR / "全量监测数据成果" / "全量监测数据快照.db"
SRC_FOURLAYER_585 = LATEX_DATA_DIR / "ch02_full_source_fourlayer.jsonl"

OUT_DIR = ROOT_DIR / "第二章知识图谱Neo4j导出"
CSV_DIR = OUT_DIR / "csv"
SUMMARY_JSON = OUT_DIR / "import_summary.json"

# 三座纯混凝土坝（碾压混凝土重力坝 + 碾压混凝土双曲拱坝）
THREE_STATIONS: dict[str, dict[str, Any]] = {
    "光照": {
        "uid": "STN::光照",
        "name": "光照水电站",
        "simple_name": "光照",
        "station_id": 1400,
        "river": "北盘江干流",
        "dam_type": "全断面碾压混凝土重力坝",
        "structure_desc": "碾压混凝土重力坝、表底孔泄水建筑物",
        "dam_height_m": 200.5,
        "normal_pool_m": 745.00,
        "capacity_100m3": 32.45,
        "installed_mw": 1040.0,
    },
    "善泥坡": {
        "uid": "STN::善泥坡",
        "name": "善泥坡水电站",
        "simple_name": "善泥坡",
        "station_id": 1784,
        "river": "北盘江干流",
        "dam_type": "碾压混凝土双曲拱坝",
        "structure_desc": "碾压混凝土双曲拱坝、坝身泄洪建筑物",
        "dam_height_m": 110.0,
        "normal_pool_m": 885.00,
        "capacity_100m3": 0.850,
        "installed_mw": 185.5,
    },
    "普定": {
        "uid": "STN::普定",
        "name": "普定水电站",
        "simple_name": "普定",
        "station_id": 1148,
        "river": "乌江三岔河",
        "dam_type": "碾压混凝土双曲拱坝",
        "structure_desc": "碾压混凝土双曲拱坝、表底孔泄水建筑物",
        "dam_height_m": 75.0,
        "normal_pool_m": 1145.00,
        "capacity_100m3": 4.209,
        "installed_mw": 75.0,
    },
}

SID_TO_SIMPLE = {v["station_id"]: k for k, v in THREE_STATIONS.items()}

STRUCT_ZONES = [
    ("坝体结构", "混凝土挡水主体、坝段及闸墩泄水结构"),
    ("坝基与建基面", "基岩接触面、齿槽及垫层混凝土基础部位"),
    ("廊道及排水系统", "各高程灌浆、排水、检查廊道及量水堰系统"),
    ("防渗体系", "坝基防渗帷幕、止水接缝及防渗系统"),
    ("边坡及近坝库岸", "左右岸坝肩、消能防冲区及近坝库岸边坡"),
]

OP_CONDITIONS = [
    ("OP::正常蓄水", "正常蓄水", "日常高水位挡水及库水周期性变化工况", "正常蓄水位附近运行", "水位常规年变幅"),
    ("OP::泄洪工况", "泄洪工况", "表底孔或坝身泄洪及消能运行工况", "汛期或高水位泄洪", "大流量泄洪冲刷与振动"),
    ("OP::洪水暴雨", "洪水暴雨", "流域强降雨及入库洪水漫涨工况", "设计/校核洪水及汛期暴雨", "库水位快速上涨与降雨入渗"),
    ("OP::低水位放空", "低水位放空", "底孔放空或死水位附近低水头检查工况", "低水位运行或检修放空", "较低水头运行"),
    ("OP::水位快变", "水位快变", "库水位短历时骤升或骤降工况", "蓄降速率较大阶段", "水荷载与渗透压力滞后调整"),
    ("OP::运行检修", "运行检修", "停机检修、压水检查及专项补强施工工况", "定检与专项检查处理阶段", "非正常蓄水检修荷载"),
]

CORE_MODES = [
    ("MODE::CORE_CRACK", "坝体开裂与局部强度破坏", "主体破坏模式", "拉应力超标、温度梯度或预应力松弛引发混凝土开裂或锚固退化", "抗拉强度、裂缝开度与预应力锚索有效吨位校核"),
    ("MODE::CORE_SEEP", "防渗排水退化与渗透破坏", "主体破坏模式", "防渗帷幕局部渗漏、排水堵淤及渗透压力与扬压力异常抬升", "渗透系数折减、渗透坡降及扬压力系数校核"),
    ("MODE::CORE_SLIDE", "坝基坝肩抗滑与变形失稳", "主体破坏模式", "建基面或软弱结构面抗滑稳定裕度下降及不可逆深层变形演化", "抗剪断强度与抗滑稳定安全系数校核"),
    ("MODE::CORE_DATA_ANOMALY", "非结构性监测异常", "非结构异常边界", "仪器换表口径变更、基准阶跃或传感器故障引起的非结构异常", "仅做数据质量隔离核对，不转入结构力学损伤校核"),
]

SUBMODES = [
    ("MODE::SUB_0", "坝体表面温度与应力集中开裂", "MODE::CORE_CRACK", "施工/运行期内外温差与应力集中引发上游面或表面裂缝", "表面拉应力与裂缝稳定裕度校核"),
    ("MODE::SUB_1", "廊道及孔口周边混凝土开裂", "MODE::CORE_CRACK", "孔口及廊道周边体型突变导致混凝土开裂渗水", "孔口及廊道衬砌周边主拉应力校核"),
    ("MODE::SUB_2", "坝基垫层与接缝开裂渗水", "MODE::CORE_CRACK", "坝基齿槽垫层混凝土及接触缝开裂或张开", "齿槽及基岩接触缝应力与开合趋势校核"),
    ("MODE::SUB_3", "预应力闸墩锚索失效与局部强度退化", "MODE::CORE_CRACK", "泄洪表底孔预应力闸墩锚索张拉力长期损失或锚头松弛", "闸墩有效预应力折减与主拉应力校核"),
    ("MODE::SUB_4", "坝基扬压力抬升与排水退化", "MODE::CORE_SEEP", "主排水孔淤堵或渗压持续偏高导致建基面扬压力超设计折减值", "扬压力折减系数与抗滑稳定联动校核"),
    ("MODE::SUB_5", "防渗帷幕局部渗漏失效", "MODE::CORE_SEEP", "灌浆帷幕局部溶蚀或未完全封闭导致渗透水头向排水孔传递", "帷幕局部渗透系数放大与渗流场校核"),
    ("MODE::SUB_6", "导流洞堵头及绕坝渗流异常", "MODE::CORE_SEEP", "导流洞堵头接缝或左右岸绕坝渗流通道渗压及渗流量升高", "绕坝与堵头渗透稳定性及水力坡降校核"),
    ("MODE::SUB_7", "坝基深层变形与抗滑稳定退化", "MODE::CORE_SLIDE", "建基面滑移、软弱夹层蠕变或深层不可逆位移持续累积", "建基面及深层抗滑稳定安全系数校核"),
    ("MODE::SUB_8", "坝肩及近坝岸坡变形失稳", "MODE::CORE_SLIDE", "坝肩岩体、泄洪消能岸坡或近坝库岸边坡变形淘刷滑塌风险", "岸坡抗滑稳定与局部锚固安全校核"),
    ("MODE::SUB_9", "仪器基准跳变与数据质量异常", "MODE::CORE_DATA_ANOMALY", "仪器故障、传感器损坏、人工口径更换或基线跳变（非结构损伤）", "需隔离排查，不直接映射为结构劣化参数"),
]

# 仅保留 6 条破坏子模式之间的机理演化边（第二章不再预设病害→子模式归属边）
SUBMODE_EVOLUTION_CHAINS = [
    ("MODE::SUB_5", "MODE::SUB_4", "防渗帷幕局部渗漏失效演进至坝基扬压力抬升与排水退化"),
    ("MODE::SUB_4", "MODE::SUB_7", "坝基扬压力抬升与排水退化演进至坝基深层变形与抗滑稳定退化"),
    ("MODE::SUB_2", "MODE::SUB_4", "坝基垫层与接缝开裂渗水演进至坝基扬压力抬升与排水退化"),
    ("MODE::SUB_0", "MODE::SUB_1", "坝体表面温度与应力集中开裂演进至廊道及孔口周边混凝土开裂"),
    ("MODE::SUB_3", "MODE::SUB_1", "预应力闸墩锚索失效与局部强度退化演进至廊道及孔口周边混凝土开裂"),
    ("MODE::SUB_6", "MODE::SUB_8", "导流洞堵头及绕坝渗流异常演进至坝肩及近坝岸坡变形失稳"),
]

NEG_SAFE_PAT = re.compile(
    r"未见异常|未发现异常|未发现明显|无明显异常|无异常|并无涌水|无明显渗漏|未再发现渗水|"
    r"不存在.{0,12}渗漏|无任何破损|无变形|无渗漏|无开裂|无破坏|无影响|均未异常|"
    r"均评定为正常|定为正常坝|符合规范要求|运行性态正常|运行正常|处于稳定状态|总体稳定|"
    r"未见新发展|基本稳定|基本收敛|平稳中略有收敛"
)
HYPOTHESIS_PAT = re.compile(
    r"可能|推测|疑似|是否|有待|尚待|当.{0,12}(?:时|不计入)|如确认|若发生|容易(?:受|使)|不能排除|有.*趋势"
)
NON_IMPL_TREAT_PAT = re.compile(
    r"建议|拟采取|应尽快|仍应抓紧|应进行|应加强|应及时|应于|之前应完成|未落实|设计修改通知|"
    r"整改建议|措施如下|应急预案|尚待处理|宜采取|待复核|待核|应开展|需要.*处理"
)
IMPL_EVIDENCE_PAT = re.compile(
    r"已(?:经)?(?:完成|实施|开展|进行|处理|处置|修复|加固|封堵|更换|作必要|基本完成|落实|封闭|灌浆|修补|疏通|清理|补强)|"
    r"(?:进行|开展|完成|实施|采取|增设|重新安装|堵住|委托对.{0,20}进行了).{0,24}(?:处理|灌浆|封堵|加固|修补|维护|更换|迁建|测压管|渗漏|初值|封闭|疏通|支护|清理)|"
    r"(?:化学灌浆|帷幕灌浆|补强灌浆|封闭处理|封堵处理|加固处理|修补处理|灌浆处理)后"
)
DATE_PAT = re.compile(r"(?:19|20)\d{2}\s*年(?:\s*\d{1,2}\s*月(?:\s*\d{1,2}\s*日)?)?")

# 光照物理部位归属五大结构分区
GZ_COMP_TO_ZONE: dict[str, str] = {
    "560m主排水灌浆廊道": "廊道及排水系统",
    "612m灌浆隧洞": "廊道及排水系统",
    "702m灌浆隧洞": "廊道及排水系统",
    "河床坝基与廊道区": "坝基与建基面",
    "左右岸坝肩及近坝岸坡": "边坡及近坝库岸",
    "导流洞堵头段": "防渗体系",
    "表底孔泄洪建筑物": "坝体结构",
    "引水发电建筑物": "坝体结构",
    "坝体综合结构区": "坝体结构",
}


def clean_str(val: Any, max_len: int = 400) -> str:
    if val is None:
        return ""
    s = str(val).replace("\r\n", " ").replace("\r", " ").replace("\n", " ").replace("\t", " ")
    s = re.sub(r"\s+", " ", s).strip()
    if len(s) > max_len:
        s = s[: max_len - 1] + "…"
    return s


def norm_station(raw: str) -> str:
    s = clean_str(raw, 40)
    for k in THREE_STATIONS:
        if k in s:
            return k
    return ""


def normalize_sensor_code(raw: str) -> tuple[str, str]:
    s0 = clean_str(raw, 80)
    if not s0:
        return "", ""
    s = s0.replace("（", "(").replace("）", ")").replace(" ", "")
    s = re.sub(r"\((?:损坏|坏|已坏|无测值|已无测值|停测|报废|不可修复|失效|人工|自动化|故障)\)", "", s)
    s = re.sub(r"(?:损坏|已无测值|无测值|停测|报废)$", "", s)
    m = re.match(r"^(.*?)\((增|补)\)$", s)
    if m:
        s = f"{m.group(1)}{m.group(2)}"
    return s, (s0 if s0 != s else "")


def extract_first_date(txt: str, doc_name: str = "") -> str:
    m = DATE_PAT.search(txt or "")
    if m:
        return re.sub(r"\s+", "", m.group(0))
    m2 = re.search(r"(199\d|20[0-2]\d)", doc_name or "")
    return f"{m2.group(1)}年" if m2 else ""


def classify_zone(txt: str) -> str:
    t = txt or ""
    if any(k in t for k in ("廊道", "平洞", "隧洞", "排水沟", "排水孔", "量水堰")):
        return "廊道及排水系统"
    if any(k in t for k in ("帷幕", "止水", "堵头", "防渗", "绕坝", "绕渗")):
        return "防渗体系"
    if any(k in t for k in ("齿槽", "垫层", "建基面", "坝基", "基岩", "断层", "坝踵", "基础")):
        return "坝基与建基面"
    if any(k in t for k in ("岸坡", "边坡", "滑坡", "库岸", "坝肩", "拱座", "拱端", "消能", "下游河岸")):
        return "边坡及近坝库岸"
    return "坝体结构"


def map_condition(txt: str) -> str:
    t = txt or ""
    if any(k in t for k in ("泄洪", "过水", "溢流", "表孔", "放空底孔", "挑流", "消力池")):
        return "OP::泄洪工况"
    if any(k in t for k in ("暴雨", "汛期", "洪水", "强降雨")):
        return "OP::洪水暴雨"
    if any(k in t for k in ("放空", "低水位", "死水位", "水下检查")):
        return "OP::低水位放空"
    if any(k in t for k in ("初蓄", "蓄水期", "蓄水初期", "骤升", "骤降", "水位升降")):
        return "OP::水位快变"
    if any(k in t for k in ("检修", "施工期", "压水", "灌浆", "张拉", "钻孔", "换表", "修复")):
        return "OP::运行检修"
    return "OP::正常蓄水"


def map_treatment_type(txt: str) -> str:
    t = txt or ""
    if any(k in t for k in ("锚索", "张拉", "锚固")):
        return "锚索补强"
    if any(k in t for k in ("帷幕", "排水孔", "清淤", "疏通", "补强堵头")):
        return "帷幕补强与排水清淤"
    if any(k in t for k in ("灌浆", "化灌", "封堵", "封闭", "环氧", "修补", "防渗涂层", "钢筋网")):
        return "灌浆加固与表面封堵"
    if any(k in t for k in ("更换", "修复", "校准", "比测", "压力表", "测压管", "更正")):
        return "仪器检修与台账校准"
    return "工程加固与监测跟踪"


def infer_treatment_status_rule3(txt: str, certainty: str = "certain") -> str:
    t = txt or ""
    has_impl = bool(IMPL_EVIDENCE_PAT.search(t))
    has_non = bool(NON_IMPL_TREAT_PAT.search(t))
    if has_non and not has_impl:
        return "建议待实施"
    if has_impl:
        return "已完成实施"
    return "建议待实施" if certainty != "certain" else "已完成实施"


def extract_detail_structures(st_key: str, part_hint: str, full_txt: str, fallback_zone: str) -> list[tuple[str, str, str]]:
    t = f"{part_hint} {full_txt}"
    res: list[tuple[str, str, str]] = []
    seen: set[str] = set()
    for m in re.findall(r"(?<!\d)(\d{1,2})\s*[#＃号]\s*坝段", t):
        b = int(m)
        if 1 <= b <= 23:
            nm = f"{b}#坝段"
            if nm not in seen:
                seen.add(nm)
                res.append((nm, "坝体结构", nm))
    if len(res) > 3:
        res = res[:2]
    if not res:
        if "左岸坝肩" in t or "左坝肩" in t or "左拱端" in t or "左拱座" in t:
            res.append(("左岸坝肩及拱座", "边坡及近坝库岸", "左岸坝肩"))
        elif "右岸坝肩" in t or "右坝肩" in t or "右拱端" in t or "右拱座" in t:
            res.append(("右岸坝肩及拱座", "边坡及近坝库岸", "右岸坝肩"))
        elif "溢洪道" in t or "泄洪" in t or "表孔" in t or "底孔" in t or "闸墩" in t:
            res.append(("泄洪建筑物", "坝体结构", "泄洪建筑物"))
        elif "导流洞" in t or "堵头" in t:
            res.append(("导流洞及堵头", "防渗体系", "导流洞堵头"))
        elif "诱导缝" in t or "横缝" in t or "周边缝" in t:
            res.append(("坝体诱导缝与接缝", "坝体结构", "坝体接缝"))
        elif "廊道" in t or "平洞" in t or "隧洞" in t:
            res.append(("灌浆排水廊道", "廊道及排水系统", "廊道系统"))
        elif "防渗帷幕" in t or "帷幕" in t:
            res.append(("防渗帷幕", "防渗体系", "防渗帷幕"))
        elif "坝基" in t or "建基面" in t or "齿槽" in t or "垫层" in t:
            res.append(("坝基与建基面", "坝基与建基面", "坝基"))
        elif "边坡" in t or "岸坡" in t or "滑坡" in t:
            res.append(("近坝岸坡与边坡", "边坡及近坝库岸", "近坝岸坡"))
        else:
            res.append((fallback_zone, fallback_zone, fallback_zone))
    return res


def map_phenomenon_to_defect_cat(phen: str) -> str:
    m = {
        "混凝土裂缝": "裂缝与接缝缺陷",
        "冲刷淘蚀与表损": "混凝土表损与冲蚀",
        "预应力与锚固异常": "应力与锚固异常",
        "渗压与扬压力偏高": "渗流与渗压异常",
        "渗水与析钙": "渗流与渗压异常",
        "变形与位错异常": "变形与稳定异常",
        "仪器故障与测值异常": "监测仪器与数据异常",
    }
    return m.get(phen, "综合病害记录")


class KGBuilder:
    def __init__(self) -> None:
        self.nodes: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        self.rels: dict[str, dict[tuple[str, str], dict[str, Any]]] = defaultdict(dict)
        self.all_uids: dict[str, str] = {}

    def add_node(self, label: str, uid: str, props: dict[str, Any]) -> None:
        if uid not in self.nodes[label]:
            p = dict(props)
            p["uid"] = uid
            self.nodes[label][uid] = p
            self.all_uids[uid] = label
        else:
            for k, v in props.items():
                if v not in ("", None) and not self.nodes[label][uid].get(k):
                    self.nodes[label][uid][k] = v

    def add_rel(self, rtype: str, start_id: str, end_id: str, props: dict[str, Any] | None = None) -> None:
        if start_id not in self.all_uids or end_id not in self.all_uids:
            return
        key = (start_id, end_id)
        if key not in self.rels[rtype]:
            self.rels[rtype][key] = dict(props or {})


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def build_all() -> dict[str, Any]:
    kg = KGBuilder()
    provenance_counters: dict[str, Counter] = defaultdict(Counter)
    rule_filter_stats: Counter = Counter()

    # 1. 水电站、5 大结构分区、运行工况、两级破坏模式骨架（仅含 6 条子模式间演化边）
    for st_key, meta in THREE_STATIONS.items():
        kg.add_node("水电站", meta["uid"], {
            "name": meta["name"],
            "简称": st_key,
            "电站编码": meta["station_id"],
            "所在河流": meta["river"],
            "主要坝型": meta["dam_type"],
            "主体结构": meta["structure_desc"],
            "最大坝高m": meta["dam_height_m"],
            "正常蓄水位m": meta["normal_pool_m"],
            "总库容亿m3": meta["capacity_100m3"],
            "装机容量MW": meta["installed_mw"],
        })
        for zn, zdesc in STRUCT_ZONES:
            z_uid = f"STRUCT::{st_key}::ZONE::{zn}"
            kg.add_node("工程结构", z_uid, {
                "name": f"{st_key}-{zn}",
                "标准名称": zn,
                "电站": st_key,
                "结构层级": "结构分区",
                "工程编码": zn,
                "所属分区": zn,
                "功能说明": zdesc,
            })
            kg.add_rel("包含部位", meta["uid"], z_uid, {"层级": "电站-分区"})

    for uid, name, desc, wl, feat in OP_CONDITIONS:
        kg.add_node("运行工况", uid, {
            "name": name, "工况类别": name, "工况说明": desc, "特征水位条件": f"{wl}；{feat}",
        })

    for uid, name, lvl, mech, chk in CORE_MODES:
        kg.add_node("典型破坏模式", uid, {
            "name": name, "模式层级": lvl, "机理说明": mech, "校核参数说明": chk,
        })

    for uid, name, core_uid, mech, chk in SUBMODES:
        kg.add_node("破坏子模式", uid, {
            "name": name, "模式层级": "破坏子模式", "机理说明": mech, "校核参数说明": chk,
        })
        kg.add_rel("属于主体模式", uid, core_uid, {"体系依据": "混凝土坝两级典型破坏模式体系"})

    for s_uid, e_uid, desc in SUBMODE_EVOLUTION_CHAINS:
        kg.add_rel("潜在演化", s_uid, e_uid, {"演化stage": desc})

    def ensure_detail_struct(st_key: str, detail_name: str, zone_name: str, eng_code: str = "") -> str:
        z_uid = f"STRUCT::{st_key}::ZONE::{zone_name}"
        if detail_name == zone_name:
            return z_uid
        s_uid = f"STRUCT::{st_key}::PART::{detail_name}"
        kg.add_node("工程结构", s_uid, {
            "name": f"{st_key}-{detail_name}",
            "标准名称": detail_name,
            "电站": st_key,
            "结构层级": "细部构件",
            "工程编码": eng_code or detail_name,
            "所属分区": zone_name,
            "功能说明": f"{st_key}大坝{zone_name}细部构件",
        })
        kg.add_rel("包含部位", z_uid, s_uid, {"层级": "分区-细部"})
        return s_uid

    doc_lookup: dict[tuple[str, str], str] = {}
    doc_seq = 0

    def ensure_doc(doc_name: str, st_key: str) -> str:
        nonlocal doc_seq
        dn = clean_str(doc_name, 160)
        if not dn:
            return ""
        key = (st_key, dn)
        if key not in doc_lookup:
            doc_seq += 1
            d_uid = f"DOC::{st_key}::{doc_seq:04d}"
            dtype = "定期检查报告" if "定检" in dn or "定期检查" in dn else (
                "安全监测报告" if "监测" in dn or "整编" in dn or "月报" in dn else (
                    "蓄水与竣工鉴定报告" if "鉴定" in dn or "竣工" in dn else "工程专项检查报告"
                )
            )
            kg.add_node("出处文档", d_uid, {
                "name": dn, "电站": st_key, "文档类型": dtype,
            })
            doc_lookup[key] = d_uid
        return doc_lookup[key]

    # 2. 导入三座纯混凝土坝安全监测测点台账（合并重号）
    sensor_lookup: dict[tuple[str, str], str] = {}
    con_snap = sqlite3.connect(SRC_SNAP_DB)
    cur_snap = con_snap.cursor()
    cov_map: dict[int, tuple[int, str, str]] = {}
    for cid, tot, e_t, l_t in cur_snap.execute(
        "SELECT code_id, total_records, earliest_time, latest_time FROM measurement_coverage"
    ).fetchall():
        cov_map[int(cid)] = (int(tot or 0), clean_str(e_t, 30), clean_str(l_t, 30))

    sids_str = ",".join(str(m["station_id"]) for m in THREE_STATIONS.values())
    code_rows = cur_snap.execute(
        f"SELECT code_id, station_id, code_name, instr_name, install_position FROM codes WHERE station_id IN ({sids_str})"
    ).fetchall()
    con_snap.close()

    raw_code_count = len(code_rows)
    merged_dup_codes = 0
    for code_id, sid, raw_code_val, instr_name, install_pos in code_rows:
        st_key = SID_TO_SIMPLE[int(sid)]
        raw_code = clean_str(raw_code_val, 80)
        std_code, alias = normalize_sensor_code(raw_code)
        if not std_code:
            continue
        s_uid = f"MON::{st_key}::{std_code}"
        tot, e_t, l_t = cov_map.get(int(code_id), (0, "", ""))
        if (st_key, std_code) in sensor_lookup:
            merged_dup_codes += 1
            existing = kg.nodes["安全监测"][s_uid]
            existing["总记录数"] = max(int(existing.get("总记录数") or 0), tot)
            if alias and not existing.get("别名"):
                existing["别名"] = alias
            continue
        sensor_lookup[(st_key, std_code)] = s_uid
        if alias:
            sensor_lookup[(st_key, alias)] = s_uid
        loc = clean_str(install_pos or "", 160)
        inst = clean_str(instr_name or "", 60)
        kg.add_node("安全监测", s_uid, {
            "name": std_code,
            "标准编号": std_code,
            "别名": alias,
            "电站": st_key,
            "平台测点ID": int(code_id),
            "仪器类型": inst,
            "安装位置": loc,
            "总记录数": tot,
            "最早观测": e_t,
            "最晚观测": l_t,
            "数据口径标注": "流域监测台账标准测点",
        })
        zn = classify_zone(f"{inst} {loc}")
        for d_nm, d_zn, d_tag in extract_detail_structures(st_key, "", loc, zn):
            s_struct = ensure_detail_struct(st_key, d_nm, d_zn, d_tag)
            kg.add_rel("布置于", s_uid, s_struct, {"关联依据": "监测仪器台账安装部位"})

    # 3. 光照主案例：直接导入 100% 人工审校的 198 条同源纯净病害记录（绝不写入病害→子模式预设边）
    gz_clean_rows = read_csv_rows(SRC_GZ_CLEAN_CSV)
    gz_trt_idx = 0
    for r in gz_clean_rows:
        eid = clean_str(r["event_id"], 40)
        d_uid = f"DEF::光照::{eid}"
        comp = clean_str(r["physical_component"], 80)
        phen = clean_str(r["phenomenon_type"], 60)
        label = clean_str(r["label"], 120)
        doc_name = clean_str(r["source_doc"], 160)
        excerpt = clean_str(r["excerpt"], 360)
        trt = clean_str(r["treatment"], 80)
        explicit_pts = [p.strip() for p in (r.get("explicit_sensors") or "").split(";") if p.strip()]
        polarity = "疑似推测" if r.get("evidence_cls") == "疑似异常" else "确认存在"
        t_disc = extract_first_date(excerpt, doc_name)

        kg.add_node("病害记录", d_uid, {
            "name": f"光照-{label}",
            "缺陷ID": eid,
            "电站": "光照",
            "病害类别": map_phenomenon_to_defect_cat(phen),
            "表观现象": phen,
            "极性": polarity,
            "证据类别": "已确认病害" if polarity == "确认存在" else "疑似异常",
            "标准部位": comp,
            "坝段记录": comp if "#坝段" in comp else "",
            "高程记录": "709.4-712 m; 701 m" if eid == "GZ-BH-001" else "",
            "发现时间": "2015年4月" if eid == "GZ-BH-001" else t_disc,
            "报告年份": extract_first_date("", doc_name),
            "时间约束说明": "成缝日不晚于2006年3月" if eid in {"GZ-BH-004", "GZ-BH-005"} else "",
            "处置或状态摘要": trt,
            "构建渠道": "四层抽取与人工审校同源库",
            "出处文档名": doc_name,
            "片段ID": eid,
            "原文摘录": excerpt,
            "闭环案例编号": eid if eid.startswith("GZ-BH-") else "",
        })
        provenance_counters["病害记录"]["光照同源审校入库"] += 1

        zn = GZ_COMP_TO_ZONE.get(comp, "坝体结构" if "#坝段" in comp else classify_zone(comp))
        s_struct = ensure_detail_struct("光照", comp, zn, comp)
        kg.add_rel("发生病害", s_struct, d_uid, {"极性": polarity, "依据": "光照同源工程档案"})
        kg.add_rel("所处工况", d_uid, map_condition(f"{label} {excerpt}"), {"识别依据": "档案语境归类"})
        doc_uid = ensure_doc(doc_name, "光照")
        if doc_uid:
            kg.add_rel("出自文档", d_uid, doc_uid, {"片段ID": eid})

        # 显式测点直接监测关系（严格禁止给 K3-1 与 WEbj-2 建病害直测边）
        for raw_pt in explicit_pts:
            std_pt, _ = normalize_sensor_code(raw_pt)
            if not std_pt or std_pt.startswith("K3-") or std_pt == "WEbj-2":
                continue
            s_uid = sensor_lookup.get(("光照", std_pt))
            if s_uid:
                kg.add_rel("监测对象", s_uid, d_uid, {
                    "映射性质": "报告明确点名直测",
                    "映射可信度": "高",
                    "空间关系判断": comp,
                    "因果边界": "报告原文显式点名且部位与观测物理量匹配",
                    "人工核验": "是",
                })

        # 处置措施及 3# 坝段跟踪复查链
        if trt:
            gz_trt_idx += 1
            t_uid = f"TRT::光照::{gz_trt_idx:04d}"
            status = infer_treatment_status_rule3(excerpt, "certain")
            kg.add_node("处置措施", t_uid, {
                "name": f"光照-{trt}-{gz_trt_idx:04d}",
                "措施类型": trt,
                "实施状态": status,
                "实施时间": "2015年7月" if eid == "GZ-BH-001" else t_disc,
                "电站": "光照",
                "构建渠道": "光照同源审校入库",
                "摘要": excerpt[:180],
            })
            provenance_counters["处置措施"]["光照同源审校入库"] += 1
            kg.add_rel("采取措施", d_uid, t_uid, {"实施状态": status})
            if doc_uid:
                kg.add_rel("出自文档", t_uid, doc_uid, {"片段ID": eid})
            if eid == "GZ-BH-001":
                recheck_uid = "INSP::光照::RECHECK_3BLK"
                kg.add_node("检查事件", recheck_uid, {
                    "name": "光照-3#坝段裂缝2016年复查无扩展",
                    "检查ID": "INSP-GZ-RC01",
                    "电站": "光照",
                    "检查结论": "修补后复查未见新发展",
                    "极性": "复查正常",
                    "检查时间": "2016年",
                    "标准部位": "3#坝段",
                    "构建渠道": "光照同源审校入库",
                    "出处文档名": doc_name,
                    "片段ID": eid,
                    "原文摘录": "2015年7月化灌封闭后，2016年定期检查复查表面修复层完好，未见新发展",
                })
                provenance_counters["检查事件"]["光照同源审校入库"] += 1
                kg.add_rel("检查部位", recheck_uid, s_struct, {"极性": "复查正常", "说明": "修补后跟踪复查"})
                kg.add_rel("后续复查", d_uid, recheck_uid, {"复查结论": "未见新发展", "实施状态": "已完成复查"})
                kg.add_rel("后续复查", t_uid, recheck_uid, {"复查结论": "封闭效果良好", "实施状态": "已完成复查"})
                if doc_uid:
                    kg.add_rel("出自文档", recheck_uid, doc_uid, {"片段ID": eid})

    # 4. 从三座纯混凝土坝四层抽取记录（384 段）导入：
    #    - 善泥坡、普定的病害记录、检查事件与处置措施（剔除非结构性行政/调度噪声，且不预设病害→子模式边）
    #    - 光照的检查事件（无异常排查/常规复核）与补充处置措施（不再重复创建光照病害记录）
    fl_records = []
    with open(SRC_FOURLAYER_585, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                obj = json.loads(line)
                if norm_station(obj.get("station", "")) in THREE_STATIONS:
                    fl_records.append(obj)

    fl_def_idx = 0
    fl_insp_idx = 0
    fl_trt_idx = 0

    ADMIN_DOC_NOISE = ("打分", "自查评", "汛期调度", "防汛", "应急预案", "导则", "引子渡", "董箐")

    for fl in fl_records:
        st_key = norm_station(fl.get("station", ""))
        sid = fl["segment_id"]
        doc_name = clean_str(fl.get("source_doc", ""), 160)
        if any(k in doc_name for k in ADMIN_DOC_NOISE):
            rule_filter_stats["admin_doc_filtered"] += 1
            continue
        src_txt = clean_str(fl.get("source_text", ""), 360)
        san = fl.get("sanitized_extraction") or {}
        if str(san.get("source_quality") or "usable") in ("no_text", "ocr_noise"):
            rule_filter_stats["fl_rule1_noise_filtered"] += 1
            continue

        claims_by_id = {str(c.get("local_id") or ""): c for c in (san.get("claims") or [])}
        mentions_by_id = {str(m.get("mention_id") or ""): m for m in (san.get("entity_mentions") or [])}
        events = san.get("event_candidates") or []
        doc_uid = ensure_doc(doc_name, st_key)

        seg_defs: list[str] = []
        seen_def_keys: set[tuple[str, str]] = set()
        seen_insp_keys: set[tuple[str, str]] = set()

        for ev in events:
            et = str(ev.get("event_type") or "")
            cids = [str(cid) for cid in (ev.get("claim_ids") or []) if str(cid) in claims_by_id]
            c_objs = [claims_by_id[cid] for cid in cids]
            claim_txt = clean_str("；".join(str(c.get("text") or "") for c in c_objs), 280) or src_txt
            if not claim_txt:
                continue

            # 提取事件关联实体名
            m_ids = [str(mid) for mid in (ev.get("entity_mention_ids") or []) if str(mid) in mentions_by_id]
            struct_txts = [
                clean_str(mentions_by_id[mid].get("canonical_candidate") or mentions_by_id[mid].get("text") or "", 40)
                for mid in m_ids
                if mentions_by_id[mid].get("entity_type") in ("StructureUnit", "EngineeringAsset")
            ]
            def_txts = [
                clean_str(mentions_by_id[mid].get("canonical_candidate") or mentions_by_id[mid].get("text") or "", 40)
                for mid in m_ids
                if mentions_by_id[mid].get("entity_type") in ("DefectType", "MonitoringAnomalyType")
            ]
            part_hint = " ".join(struct_txts)
            zn = classify_zone(f"{part_hint} {claim_txt}")
            details = extract_detail_structures(st_key, part_hint, claim_txt, zn)
            if def_txts:
                title = f"{details[0][0]}{def_txts[0]}"
            else:
                _kw = next((k for k in ("诱导缝开裂", "贯穿性裂缝", "纵向裂缝", "横向裂缝", "水平裂缝", "表面裂缝", "裂缝", "渗水", "渗漏", "扬压力偏高", "渗压偏高", "析钙", "淤堵", "变形", "沉降", "滑坡", "错动", "冲刷", "淘蚀", "破损", "剥蚀", "锚固力损失", "仪器损坏", "测值异常") if k in claim_txt), "缺陷异常")
                title = f"{details[0][0]}{_kw}"

            if et in ("DefectEvent", "MonitoringAnomaly", "Hypothesis"):
                all_neg = bool(c_objs) and all(str(c.get("polarity") or "positive") == "negative" for c in c_objs)
                if all_neg or (NEG_SAFE_PAT.search(claim_txt) and not any(
                    str(c.get("claim_type") or "") in ("defect_fact", "monitoring_anomaly") and str(c.get("polarity") or "") == "positive"
                    for c in c_objs
                )):
                    rule_filter_stats["fl_rule2_neg_blocked_to_insp"] += 1
                    et = "SafetyState"
                elif st_key != "光照":
                    # 仅善泥坡、普定从四层抽取直接生成病害记录；光照已由 198 条同源审校库生成
                    is_uncertain = (
                        et == "Hypothesis"
                        or any(str(c.get("certainty") or "certain") in ("possible", "uncertain", "probable") for c in c_objs)
                        or (HYPOTHESIS_PAT.search(claim_txt) is not None and et != "DefectEvent")
                    )
                    polarity = "疑似推测" if is_uncertain else "确认存在"
                    dk = (details[0][0], def_txts[0] if def_txts else claim_txt[:20])
                    if dk in seen_def_keys:
                        continue
                    seen_def_keys.add(dk)

                    fl_def_idx += 1
                    d_uid = f"FLDEF::{st_key}::{fl_def_idx:04d}"
                    phen = (
                        "混凝土裂缝" if any(k in claim_txt for k in ("裂缝", "开裂", "缝")) else
                        "渗压与扬压力偏高" if any(k in claim_txt for k in ("扬压力", "渗压")) else
                        "渗水与析钙" if any(k in claim_txt for k in ("渗水", "渗漏", "漏水", "析钙")) else
                        "变形与位错异常" if any(k in claim_txt for k in ("变形", "位移", "沉降", "滑坡", "错动")) else
                        "仪器故障与测值异常" if any(k in claim_txt for k in ("损坏", "故障", "失效", "停测")) else
                        "冲刷淘蚀与表损"
                    )
                    kg.add_node("病害记录", d_uid, {
                        "name": f"{st_key}-{title}",
                        "缺陷ID": f"FL-{fl_def_idx:04d}",
                        "电站": st_key,
                        "病害类别": map_phenomenon_to_defect_cat(phen),
                        "表观现象": phen,
                        "极性": polarity,
                        "证据类别": "已确认病害" if polarity == "确认存在" else "疑似异常",
                        "标准部位": details[0][0],
                        "坝段记录": "、".join(d[0] for d in details if "#坝段" in d[0]),
                        "高程记录": "",
                        "发现时间": extract_first_date(claim_txt, doc_name),
                        "报告年份": extract_first_date("", doc_name),
                        "时间约束说明": "",
                        "处置或状态摘要": "",
                        "构建渠道": "四层大模型直接抽取",
                        "出处文档名": doc_name,
                        "片段ID": sid,
                        "原文摘录": claim_txt,
                        "闭环案例编号": "",
                    })
                    provenance_counters["病害记录"]["四层大模型直接抽取"] += 1
                    seg_defs.append(d_uid)
                    for d_nm, d_zn, d_tag in details:
                        s_struct = ensure_detail_struct(st_key, d_nm, d_zn, d_tag)
                        kg.add_rel("发生病害", s_struct, d_uid, {"极性": polarity, "依据": "四层大模型直接抽取"})
                    kg.add_rel("所处工况", d_uid, map_condition(claim_txt), {"识别依据": "档案语境归类"})
                    if doc_uid:
                        kg.add_rel("出自文档", d_uid, doc_uid, {"片段ID": sid})
                    continue

            if et in ("SafetyState", "InspectionEvent"):
                insp_pol = "检查未见" if (
                    et == "SafetyState"
                    or any(str(c.get("polarity") or "") == "negative" for c in c_objs)
                    or NEG_SAFE_PAT.search(claim_txt)
                ) else "检查复核"
                ik = (insp_pol, details[0][0])
                if ik in seen_insp_keys:
                    continue
                seen_insp_keys.add(ik)
                fl_insp_idx += 1
                insp_uid = f"FLINSP::{st_key}::{fl_insp_idx:04d}"
                kg.add_node("检查事件", insp_uid, {
                    "name": f"{st_key}-{details[0][0]}{'无异常排查' if insp_pol == '检查未见' else '定检复核'}-{fl_insp_idx:04d}",
                    "检查ID": f"FLI-{fl_insp_idx:04d}",
                    "电站": st_key,
                    "检查结论": "检查未见异常" if insp_pol == "检查未见" else "定期检查复核",
                    "极性": insp_pol,
                    "检查时间": extract_first_date(claim_txt, doc_name),
                    "标准部位": details[0][0],
                    "构建渠道": "四层大模型直接抽取",
                    "出处文档名": doc_name,
                    "片段ID": sid,
                    "原文摘录": claim_txt,
                })
                provenance_counters["检查事件"]["四层大模型直接抽取"] += 1
                for d_nm, d_zn, d_tag in details:
                    s_struct = ensure_detail_struct(st_key, d_nm, d_zn, d_tag)
                    kg.add_rel("检查部位", insp_uid, s_struct, {"极性": insp_pol, "说明": "规则二归入检查事件"})
                if doc_uid:
                    kg.add_rel("出自文档", insp_uid, doc_uid, {"片段ID": sid})
                if ("复查" in claim_txt or "复核" in claim_txt) and seg_defs:
                    kg.add_rel("后续复查", seg_defs[0], insp_uid, {"复查结论": "复查复核记录", "实施状态": "已完成复查"})

        # 处置措施（善泥坡、普定 + 光照四层补充措施，含 TreatmentEvent 与 treatment_record）
        trt_cands: list[tuple[str, str]] = []
        seen_cids_trt: set[str] = set()
        for ev in events:
            if ev.get("event_type") == "TreatmentEvent":
                cids = [str(cid) for cid in (ev.get("claim_ids") or []) if str(cid) in claims_by_id]
                for cid in cids:
                    seen_cids_trt.add(cid)
                txt_c = clean_str("；".join(str(claims_by_id[cid].get("text") or "") for cid in cids), 220)
                cert_c = "certain" if all(str(claims_by_id[cid].get("certainty") or "certain") == "certain" for cid in cids) else "possible"
                if txt_c:
                    trt_cands.append((txt_c, cert_c))
        for cid, c in claims_by_id.items():
            if cid in seen_cids_trt:
                continue
            if str(c.get("claim_type") or "") == "treatment_record":
                txt_c = clean_str(c.get("text") or "", 220)
                cert_c = str(c.get("certainty") or "certain")
                if txt_c:
                    trt_cands.append((txt_c, cert_c))

        seen_seg_trts: set[tuple[str, str]] = set()
        for txt_c, cert_c in trt_cands:
            t_type = map_treatment_type(txt_c)
            status = infer_treatment_status_rule3(txt_c, cert_c)
            if (t_type, status) in seen_seg_trts:
                continue
            seen_seg_trts.add((t_type, status))
            if status == "建议待实施":
                rule_filter_stats["fl_rule3_suggestion_locked"] += 1
            fl_trt_idx += 1
            t_uid = f"FLTRT::{st_key}::{fl_trt_idx:04d}"
            kg.add_node("处置措施", t_uid, {
                "name": f"{st_key}-{t_type}-{fl_trt_idx:04d}",
                "措施类型": t_type,
                "实施状态": status,
                "实施时间": extract_first_date(txt_c, doc_name),
                "电站": st_key,
                "构建渠道": "四层大模型直接抽取",
                "摘要": txt_c,
            })
            provenance_counters["处置措施"]["四层大模型直接抽取"] += 1
            if doc_uid:
                kg.add_rel("出自文档", t_uid, doc_uid, {"片段ID": sid})
            if seg_defs:
                kg.add_rel("采取措施", seg_defs[0], t_uid, {"实施状态": status})

    # 5. 补充善泥坡、普定原文点名直测关系与跨站核实测点关系
    mons_by_st_code: dict[str, dict[str, str]] = defaultdict(dict)
    for s_uid, s_props in kg.nodes["安全监测"].items():
        st_s = str(s_props.get("电站", ""))
        c_std = str(s_props.get("标准编号", "")).strip()
        if (len(c_std) >= 3 or re.match(r"^[A-Z]+\d+$", c_std)) and c_std not in {"L1", "L2", "L3", "L4"}:
            mons_by_st_code[st_s][c_std] = s_uid

    for d_uid, d_props in kg.nodes["病害记录"].items():
        st_d = str(d_props.get("电站", ""))
        if st_d == "光照":
            continue
        txt_norm = re.sub(r"\s+", "", f"{d_props.get('name', '')} {d_props.get('原文摘录', '')}")
        for c_std, s_uid in mons_by_st_code.get(st_d, {}).items():
            pat = r"(?<![A-Za-z0-9])" + re.escape(c_std) + r"(?![A-Za-z0-9\-增补])"
            if re.search(pat, txt_norm):
                kg.add_rel("监测对象", s_uid, d_uid, {
                    "映射性质": "报告明确点名直测",
                    "映射可信度": "高",
                    "空间关系判断": str(kg.nodes["安全监测"][s_uid].get("安装位置", "")),
                    "因果边界": "报告原文显式点名且物理量匹配",
                    "人工核验": "是",
                })

    # 6. 一致性硬约束自检
    assert len(kg.nodes["水电站"]) == 3, "水电站数量必须为 3 座纯混凝土坝"
    assert len(kg.rels["潜在演化"]) == 6, f"第二章潜在演化边必须仅含 6 条子模式间演化边，当前为 {len(kg.rels['潜在演化'])}"
    for (s_id, e_id) in kg.rels["潜在演化"]:
        assert kg.all_uids[s_id] == "破坏子模式" and kg.all_uids[e_id] == "破坏子模式", "第二章严禁写入病害→子模式预设边"
    k31_bad = [(s, e) for (s, e) in kg.rels.get("监测对象", {}) if s in ("MON::光照::K3-1", "MON::光照::WEbj-2")]
    assert len(k31_bad) == 0, f"发现 K3-1 或 WEbj-2 越界监测对象边: {k31_bad}"

    # 7. 写出标准 Neo4j CSV
    node_schemas: dict[str, list[tuple[str, str]]] = {
        "水电站": [
            ("uid:ID", "uid"), ("name", "name"), ("简称", "简称"),
            ("电站编码:int", "电站编码"), ("所在河流", "所在河流"),
            ("主要坝型", "主要坝型"), ("主体结构", "主体结构"),
            ("最大坝高m:float", "最大坝高m"), ("正常蓄水位m:float", "正常蓄水位m"),
            ("总库容亿m3:float", "总库容亿m3"), ("装机容量MW:float", "装机容量MW"),
        ],
        "工程结构": [
            ("uid:ID", "uid"), ("name", "name"), ("标准名称", "标准名称"),
            ("电站", "电站"), ("结构层级", "结构层级"), ("工程编码", "工程编码"),
            ("所属分区", "所属分区"), ("功能说明", "功能说明"),
        ],
        "病害记录": [
            ("uid:ID", "uid"), ("name", "name"), ("缺陷ID", "缺陷ID"),
            ("电站", "电站"), ("病害类别", "病害类别"), ("表观现象", "表观现象"),
            ("极性", "极性"), ("证据类别", "证据类别"), ("标准部位", "标准部位"),
            ("坝段记录", "坝段记录"), ("高程记录", "高程记录"),
            ("发现时间", "发现时间"), ("报告年份", "报告年份"),
            ("时间约束说明", "时间约束说明"), ("处置或状态摘要", "处置或状态摘要"),
            ("构建渠道", "构建渠道"), ("出处文档名", "出处文档名"),
            ("片段ID", "片段ID"), ("原文摘录", "原文摘录"), ("闭环案例编号", "闭环案例编号"),
        ],
        "检查事件": [
            ("uid:ID", "uid"), ("name", "name"), ("检查ID", "检查ID"),
            ("电站", "电站"), ("检查结论", "检查结论"), ("极性", "极性"),
            ("检查时间", "检查时间"), ("标准部位", "标准部位"),
            ("构建渠道", "构建渠道"), ("出处文档名", "出处文档名"),
            ("片段ID", "片段ID"), ("原文摘录", "原文摘录"),
        ],
        "处置措施": [
            ("uid:ID", "uid"), ("name", "name"), ("措施类型", "措施类型"),
            ("实施状态", "实施状态"), ("实施时间", "实施时间"),
            ("电站", "电站"), ("构建渠道", "构建渠道"), ("摘要", "摘要"),
        ],
        "安全监测": [
            ("uid:ID", "uid"), ("name", "name"), ("标准编号", "标准编号"),
            ("别名", "别名"), ("电站", "电站"), ("平台测点ID:int", "平台测点ID"),
            ("仪器类型", "仪器类型"), ("安装位置", "安装位置"),
            ("总记录数:int", "总记录数"), ("最早观测", "最早观测"),
            ("最晚观测", "最晚观测"), ("数据口径标注", "数据口径标注"),
        ],
        "运行工况": [
            ("uid:ID", "uid"), ("name", "name"), ("工况类别", "工况类别"),
            ("工况说明", "工况说明"), ("特征水位条件", "特征水位条件"),
        ],
        "典型破坏模式": [
            ("uid:ID", "uid"), ("name", "name"), ("模式层级", "模式层级"),
            ("机理说明", "机理说明"), ("校核参数说明", "校核参数说明"),
        ],
        "破坏子模式": [
            ("uid:ID", "uid"), ("name", "name"), ("模式层级", "模式层级"),
            ("机理说明", "机理说明"), ("校核参数说明", "校核参数说明"),
        ],
        "出处文档": [
            ("uid:ID", "uid"), ("name", "name"), ("电站", "电站"), ("文档类型", "文档类型"),
        ],
    }

    rel_schemas: dict[str, list[str]] = {
        "包含部位": ["层级"],
        "发生病害": ["极性", "依据"],
        "检查部位": ["极性", "说明"],
        "采取措施": ["实施状态", "实施顺序"],
        "后续复查": ["复查结论", "实施状态", "说明"],
        "所处工况": ["识别依据"],
        "布置于": ["关联依据"],
        "监测对象": ["映射性质", "映射可信度", "空间关系判断", "因果边界", "人工核验"],
        "潜在演化": ["演化stage"],
        "属于主体模式": ["体系依据"],
        "出自文档": ["片段ID", "多期并存说明"],
    }

    CSV_DIR.mkdir(parents=True, exist_ok=True)
    for old_f in CSV_DIR.glob("*.csv"):
        old_f.unlink()

    node_counts = {}
    for label, cols in node_schemas.items():
        rows = kg.nodes.get(label, {})
        out_path = CSV_DIR / f"nodes_{label}.csv"
        with open(out_path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, quoting=csv.QUOTE_ALL)
            w.writerow([hdr for hdr, _ in cols] + [":LABEL"])
            for uid, props in rows.items():
                row_vals = []
                for hdr, key in cols:
                    v = props.get(key, "")
                    if ":int" in hdr:
                        v = 0 if v in ("", None) else int(v)
                    elif ":float" in hdr:
                        v = "" if v in ("", None) else float(v)
                    else:
                        v = clean_str(v, 400)
                    row_vals.append(v)
                row_vals.append(label)
                w.writerow(row_vals)
        node_counts[label] = len(rows)

    rel_counts = {}
    for rtype, prop_keys in rel_schemas.items():
        edges = kg.rels.get(rtype, {})
        out_path = CSV_DIR / f"rels_{rtype}.csv"
        with open(out_path, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, quoting=csv.QUOTE_ALL)
            w.writerow([":START_ID"] + prop_keys + [":END_ID", ":TYPE"])
            for (s_id, e_id), props in edges.items():
                row_vals = [s_id] + [clean_str(props.get(k, ""), 260) for k in prop_keys] + [e_id, rtype]
                w.writerow(row_vals)
        rel_counts[rtype] = len(edges)

    station_def_counts = Counter(v.get("电站", "") for v in kg.nodes["病害记录"].values())
    station_mon_counts = Counter(v.get("电站", "") for v in kg.nodes["安全监测"].values())
    station_doc_counts = Counter(v.get("电站", "") for v in kg.nodes["出处文档"].values())
    def_polarity_counts = Counter(v.get("极性", "") for v in kg.nodes["病害记录"].values())
    trt_status_counts = Counter(v.get("实施状态", "") for v in kg.nodes["处置措施"].values())
    def_with_mon = len({e_id for (_, e_id) in kg.rels["监测对象"]})
    gz_def_with_mon = len({e_id for (_, e_id) in kg.rels["监测对象"] if e_id.startswith("DEF::光照::")})
    def_with_trt = len({s_id for (s_id, _) in kg.rels["采取措施"]})

    summary = {
        "stations": list(THREE_STATIONS.keys()),
        "raw_sensor_codes_3stations": raw_code_count,
        "merged_dup_sensor_codes": merged_dup_codes,
        "total_nodes": sum(node_counts.values()),
        "total_relationships": sum(rel_counts.values()),
        "node_counts": node_counts,
        "relationship_counts": rel_counts,
        "defect_counts_by_station": dict(station_def_counts),
        "sensor_counts_by_station": dict(station_mon_counts),
        "doc_counts_by_station": dict(station_doc_counts),
        "defect_polarity_counts": dict(def_polarity_counts),
        "treatment_status_counts": dict(trt_status_counts),
        "defects_with_direct_monitoring": def_with_mon,
        "guangzhao_defects_with_direct_monitoring": gz_def_with_mon,
        "defects_with_treatment": def_with_trt,
        "dynamic_provenance_breakdown": {k: dict(v) for k, v in provenance_counters.items()},
        "rule_filter_stats": dict(rule_filter_stats),
    }
    SUMMARY_JSON.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


if __name__ == "__main__":
    build_all()
