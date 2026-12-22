# -*- coding: utf-8 -*-
"""
第二章三座混凝土坝（光照、善泥坡、普定及流域综合）59 段抽取评测金标准 v3.0 领域专家核定脚本。

设计原则：
1. 绝不覆盖既有冻结文件 `ch02_extraction_gold_100_human.json` 与 `ch02_extraction_gold_100_v21.json`；
2. 保留全部 59 个原始 sample_id（不删难样本），按统一的 7 条混凝土坝运行安全标注规范逐条核定；
3. 自动执行严格自洽性校验（原文逐字命中、关系端点类型与存在性、主张跨度精确对齐、禁用泛词拦截）；
4. 同步导出：
   - `data/ch02_extraction_gold_3dams_v3_clean.json`（干净版 v3.0 金标准 JSON）
   - `data/human_gold_annotation/ch02_gold_3dams_v3_修订对照表.csv`（Excel 可读逐条修订明细）
   - `data/human_gold_annotation/ch02_gold_3dams_v3_专家核定报告.md`（规则说明、统计对照与长段切分建议）
"""
from __future__ import annotations

import copy
import csv
import json
import re
from collections import Counter
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
HUMAN_DIR = DATA_DIR / "human_gold_annotation"

SRC_V21 = DATA_DIR / "ch02_extraction_gold_100_v21.json"
OUT_V3_JSON = DATA_DIR / "ch02_extraction_gold_3dams_v3_clean.json"
OUT_DIFF_CSV = HUMAN_DIR / "ch02_gold_3dams_v3_修订对照表.csv"
OUT_REPORT_MD = HUMAN_DIR / "ch02_gold_3dams_v3_专家核定报告.md"

THREE_PLUS = {"光照", "善泥坡", "普定", "未分类"}

# 规则 1：与既有 17 段废段保持同一口径，统一清零 11 段非混凝土坝运行安全事实段落
# （均为 0 关系、无运行期病害/监测/处置事件的行政回函、规范条文、力学教材、软件介绍、防汛宣传、建坝前选址比选）
NON_OPERATIONAL_WASTE_REASONS: dict[str, str] = {
    "KG2-0326": "行政启动回函格式表（与已清零的 KG2-0379 为同一份善泥坡回函，docx/pdf 重复抽取）",
    "KG2-0143": "地方卫生局医疗救治与防疫药品储备行政条款，与大坝结构及监测安全无关",
    "KG2-0016": "水利部导则 4.3.4 洪水风险图地形图制图规范条文，属通用标准引述",
    "KG2-0115": "材料力学平截面假定、SRSS 振型叠加原理与抗震计算程序开发史介绍，属纯计算理论背景",
    "KG2-0188": "韦斯特伽德附加质量模型与正交化计算原理（与 KG2-0115 高度重复），无具体运行事实",
    "KG2-0133": "平差软件鉴定证书介绍及截断半句通用测量常识，非具体测点异常记录",
    "KG2-0094": "大坝安全现场检查基本要求第十六条评分标准与通用检查清单引述，非实测缺陷结论",
    "KG2-0216": "DL/T 5166-2002 溢洪道设计规范护坦抗浮荷载组合条文及表头，属纯设计计算规范",
    "KG2-0547": "运行设计报告通用巡视管理原则要求（遇地震暴雨加强观测），无具体检查事实",
    "KG2-0412": "年度防汛宣传教育、进校慰问、手册发放与军地演练总结，属行政防汛管理内容",
    "KG2-0191": "1965年初步设计 220kV 变电所出线方案与建坝前三个未选定坝线区地质选址比选，非建成运行期大坝安全资料",
}

# 禁止单独作为实体抽取的空泛泛指词（严格对齐标注手册与提示词规矩 3）
FORBIDDEN_VAGUE_ENTITIES = {"缺陷", "工程缺陷", "施工缺陷", "处理", "加强处理", "异常", "措施"}

# 规则 2：补全后的监测仪器/测点/遥测设备识别正则
V3_INSTRUMENT_PAT = re.compile(
    r"(?:渗压计|测压管|量水堰|测缝计|正垂线|倒垂线|多点位移计|水平位移计|垂直位移仪|沉降仪|"
    r"土压力计|锚索测力计|真空激光准直系统|静力水准|压力表|监测仪器|安全监测设施|渗流监测设施|"
    r"扬压力观测孔|地下水位孔|绕坝渗流监测孔|观测孔|检查孔|读数尺|传感器|"
    r"北盘江台网|水情站网|地震计|数据采集器|授时器|CDMA|数据卡|蓄电池|太阳能控制器)$"
)


def norm_ws(s: str | None) -> str:
    return re.sub(r"\s+", "", s or "").strip()


def find_ws_span(text: str, sub: str) -> tuple[int, int]:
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


def make_entity(norm_text: str, entity_type: str, source_text: str, sid: str) -> dict[str, Any]:
    st, ed = find_ws_span(source_text, norm_text)
    if st < 0:
        raise ValueError(f"[{sid}] 实体原文未在报告原文中命中: '{norm_text}' ({entity_type})")
    grounded = source_text[st:ed]
    return {
        "mention_id": "",
        "text": grounded,
        "norm_text": norm_ws(grounded),
        "entity_type": entity_type,
        "span": [st, ed],
    }


def make_claim_item(claim_id: str, snippet: str, label_key: str, label_val: str, source_text: str, sid: str) -> dict[str, Any]:
    st, ed = find_ws_span(source_text, snippet)
    if st < 0:
        raise ValueError(f"[{sid}] 主张子句未在原文中命中 ({claim_id}): '{snippet[:40]}'")
    return {
        "claim_id": claim_id,
        "text": source_text[st:ed],
        "span": [st, ed],
        label_key: label_val,
    }


# 逐样本领域专家审校修订指令（基于对全部 59 段原文的逐字核查）
EXPERT_PATCHES: dict[str, dict[str, Any]] = {
    "KG2-0322": {
        "reason": "规则3：拆分并列设备‘泄洪弧门启闭机’为‘泄洪弧门’与‘启闭机’，拆分‘故障闸门’为‘闸门’+‘故障(DefectType)’，补齐险情词‘水淹’",
        "remove_ents": [("泄洪弧门启闭机", "StructureUnit"), ("故障闸门", "StructureUnit")],
        "add_ents": [
            ("泄洪弧门", "StructureUnit"),
            ("启闭机", "StructureUnit"),
            ("闸门", "StructureUnit"),
            ("故障", "DefectType"),
            ("水淹", "DefectType"),
        ],
    },
    "KG2-0023": {
        "reason": "规则2：地震台网及遥测监测设备（北盘江台网、地震计、数据采集器、授时器、CDMA、数据卡、蓄电池、太阳能控制器）由误归的 StructureUnit 归正为 MonitoringPoint",
        "retype_by_pat": True,
    },
    "KG2-0337": {
        "reason": "规则5：补齐原文明确统计的监测指标‘年变幅’，与 KG2-0522 保持口径一致",
        "add_ents": [("年变幅", "MonitoringIndicator")],
    },
    "KG2-0262": {
        "reason": "规则5：将电站简称‘普定’规范为原文完整枢纽名‘普定碾压混凝土拱坝’，补齐原文明确分析的指标、工况与设计建议措施",
        "remove_ents": [("普定", "HydropowerStation")],
        "add_ents": [
            ("普定碾压混凝土拱坝", "HydropowerStation"),
            ("坝体温度场", "MonitoringIndicator"),
            ("坝体应力", "MonitoringIndicator"),
            ("蓄水", "OperationCondition"),
            ("温升", "OperationCondition"),
            ("库空", "OperationCondition"),
            ("设置周边缝", "TreatmentType"),
        ],
    },
    "KG2-0105": {
        "reason": "规则3+5：剔除计划清单中的空泛词‘工程缺陷’，补齐原文明确出现的监测孔‘绕坝渗流监测孔’、‘渗流监测设施’及结构部位‘永久堵头’",
        "remove_ents": [("工程缺陷", "DefectType")],
        "add_ents": [
            ("绕坝渗流监测孔", "MonitoringPoint"),
            ("渗流监测设施", "MonitoringPoint"),
            ("永久堵头", "StructureUnit"),
        ],
    },
    "KG2-0044": {
        "reason": "规则4+6：统一否定排查句不抽病害实体（剔除‘并无涌水’‘无明显渗漏’中的涌水、渗漏），保留推测成因‘渗透’；统一 ASSERTS_STATE 仅指向受检部位‘597m层面’",
        "remove_ents": [("涌水", "DefectType"), ("渗漏", "DefectType")],
        "remove_rels": [
            ("ASSERTS_STATE", "SafetyState", "涌水"),
            ("ASSERTS_STATE", "SafetyState", "渗漏"),
        ],
    },
    "KG2-0030": {
        "reason": "规则5：补齐水下检查原文明确记载的确认病害与构件（二期混凝土、门槽钢衬、门槽埋件、钢衬、门体、毁坏、弯曲、卷起）及其显式缺陷/定位关系，补齐正常排查结论中的泄水建筑物、事故门门槽状态边",
        "add_ents": [
            ("门体", "StructureUnit"),
            ("二期混凝土", "StructureUnit"),
            ("门槽钢衬", "StructureUnit"),
            ("门槽埋件", "StructureUnit"),
            ("钢衬", "StructureUnit"),
            ("毁坏", "DefectType"),
            ("弯曲", "DefectType"),
            ("卷起", "DefectType"),
        ],
        "add_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "毁坏"),
            ("ASSERTS_DEFECT", "DefectEvent", "弯曲"),
            ("ASSERTS_DEFECT", "DefectEvent", "卷起"),
            ("INSTANCE_OF", "DefectEvent", "毁坏"),
            ("INSTANCE_OF", "DefectEvent", "弯曲"),
            ("INSTANCE_OF", "DefectEvent", "卷起"),
            ("LOCATED_AT", "DefectEvent", "二期混凝土"),
            ("LOCATED_AT", "DefectEvent", "门槽钢衬"),
            ("LOCATED_AT", "DefectEvent", "门槽埋件"),
            ("LOCATED_AT", "DefectEvent", "钢衬"),
            ("ASSERTS_STATE", "SafetyState", "泄水建筑物"),
            ("ASSERTS_STATE", "SafetyState", "事故门门槽"),
        ],
    },
    "KG2-0026": {
        "reason": "规则2+5：将‘压力表’由 StructureUnit 归正为 MonitoringPoint，补齐原文漏标的‘左岸’‘右岸’‘Pk380岩溶管道’‘帷幕灌浆’‘渗水’及对应显式处置与定位关系",
        "retype_by_pat": True,
        "add_ents": [
            ("左岸", "StructureUnit"),
            ("右岸", "StructureUnit"),
            ("Pk380岩溶管道", "StructureUnit"),
            ("帷幕灌浆", "TreatmentType"),
            ("渗水", "DefectType"),
        ],
        "add_rels": [
            ("ASSERTS_TREATMENT", "TreatmentEvent", "帷幕灌浆"),
            ("LOCATED_AT", "TreatmentEvent", "Pk380岩溶管道"),
        ],
    },
    "KG2-0123": {
        "reason": "规则5：补齐具体病害词‘贯穿性裂缝’、受检对象‘古滑坡体’及已实施维护‘定期维护’与对应显式关系",
        "add_ents": [
            ("贯穿性裂缝", "DefectType"),
            ("古滑坡体", "StructureUnit"),
            ("定期维护", "TreatmentType"),
        ],
        "add_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "贯穿性裂缝"),
            ("INSTANCE_OF", "DefectEvent", "贯穿性裂缝"),
            ("TREATS", "化学灌浆", "贯穿性裂缝"),
            ("ASSERTS_STATE", "SafetyState", "古滑坡体"),
            ("ASSERTS_TREATMENT", "TreatmentEvent", "定期维护"),
        ],
    },
    "KG2-0154": {
        "reason": "规则3+5：剔除空泛处置词‘加强处理’及对应关系，改以同句具体施工手段‘清除洞内积渣’及‘辅助帷幕孔’体现实体与关系；补齐‘河床悬挂式帷幕’‘检查孔’‘右岸高程612m帷幕灌浆施工支洞’",
        "remove_ents": [("加强处理", "TreatmentType")],
        "remove_rels": [
            ("ASSERTS_TREATMENT", "TreatmentEvent", "加强处理"),
            ("TREATS", "加强处理", "溶洞"),
        ],
        "add_ents": [
            ("河床悬挂式帷幕", "StructureUnit"),
            ("辅助帷幕孔", "StructureUnit"),
            ("检查孔", "MonitoringPoint"),
            ("右岸高程612m帷幕灌浆施工支洞", "StructureUnit"),
            ("清除洞内积渣", "TreatmentType"),
        ],
        "add_rels": [
            ("ASSERTS_TREATMENT", "TreatmentEvent", "清除洞内积渣"),
            ("TREATS", "清除洞内积渣", "溶洞"),
            ("ASSERTS_STATE", "SafetyState", "防渗帷幕"),
        ],
    },
    "KG2-0061": {
        "reason": "规则3+5：剔除空泛病害词‘缺陷’及对应 3 条关系，补齐原文明确提到的测孔‘地下水位孔’及明确正常的‘帷幕’‘闸门’‘启闭机’状态边",
        "remove_ents": [("缺陷", "DefectType")],
        "remove_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "缺陷"),
            ("INSTANCE_OF", "DefectEvent", "缺陷"),
            ("LOCATED_AT", "DefectEvent", "溢流表孔"),
        ],
        "add_ents": [("地下水位孔", "MonitoringPoint")],
        "add_rels": [
            ("ASSERTS_STATE", "SafetyState", "帷幕"),
            ("ASSERTS_STATE", "SafetyState", "闸门"),
            ("ASSERTS_STATE", "SafetyState", "启闭机"),
        ],
    },
    "KG2-0027": {
        "reason": "规则3：将空泛词‘缺陷’精确还原为原文具体病害词‘混凝土缺陷’，同步更新关系尾实体",
        "remove_ents": [("缺陷", "DefectType")],
        "remove_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "缺陷"),
            ("INSTANCE_OF", "DefectEvent", "缺陷"),
        ],
        "add_ents": [("混凝土缺陷", "DefectType")],
        "add_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "混凝土缺陷"),
            ("INSTANCE_OF", "DefectEvent", "混凝土缺陷"),
        ],
    },
    "KG2-0179": {
        "reason": "规则2：统一‘渗漏’归为 DefectType（与全库一致），‘水情站网’由 StructureUnit 归正为 MonitoringPoint",
        "remove_ents": [("渗漏", "MonitoringIndicator"), ("水情站网", "StructureUnit")],
        "add_ents": [("渗漏", "DefectType"), ("水情站网", "MonitoringPoint")],
    },
    "KG2-0204": {
        "reason": "规则3+4+5+6：剔除空泛词‘处理’‘施工缺陷’及否定句中的‘涌水’‘渗漏’，统一 ASSERTS_STATE 指向受检部位‘597m层面’；补齐‘597m层面’‘渗透’‘扬压力强度系数’‘上游水位’",
        "remove_ents": [
            ("处理", "TreatmentType"),
            ("施工缺陷", "DefectType"),
            ("涌水", "DefectType"),
            ("渗漏", "DefectType"),
        ],
        "remove_rels": [
            ("ASSERTS_TREATMENT", "TreatmentEvent", "处理"),
            ("LOCATED_AT", "TreatmentEvent", "7号、8#坝段"),
            ("LOCATED_AT", "TreatmentEvent", "坝基"),
            ("ASSERTS_STATE", "SafetyState", "涌水"),
            ("ASSERTS_STATE", "SafetyState", "渗漏"),
        ],
        "add_ents": [
            ("597m层面", "StructureUnit"),
            ("渗透", "DefectType"),
            ("扬压力强度系数", "MonitoringIndicator"),
            ("上游水位", "MonitoringIndicator"),
        ],
        "add_rels": [
            ("ASSERTS_STATE", "SafetyState", "597m层面"),
        ],
    },
    "KG2-0334": {
        "reason": "规则5+6：补齐主论断受检邻谷‘乌图河邻谷’，统一 ASSERTS_STATE 指向受检区域‘库区’与‘乌图河邻谷’（移除指向病害词‘渗漏’的状态边）",
        "remove_rels": [("ASSERTS_STATE", "SafetyState", "渗漏")],
        "add_ents": [("乌图河邻谷", "StructureUnit")],
        "add_rels": [("ASSERTS_STATE", "SafetyState", "乌图河邻谷")],
    },
    "KG2-0101": {
        "reason": "规则5：补齐原文明确的空间定位实体‘北盘江右岸’‘大坝’‘高程700m～730m’及高程定位边（与 KG2-0455 保持一致）",
        "add_ents": [
            ("北盘江右岸", "StructureUnit"),
            ("大坝", "StructureUnit"),
            ("高程700m～730m", "StructureUnit"),
        ],
        "add_rels": [
            ("LOCATED_AT", "DefectEvent", "高程700m～730m"),
        ],
    },
    "KG2-0487": {
        "reason": "规则4+5：剔除 18 行巡检模板表中随机单留的‘土质边坡’，保留宏观受检分区与明确标记‘正常’的排水设施",
        "remove_ents": [("土质边坡", "StructureUnit")],
    },
    "KG2-0583": {
        "reason": "规则4+5：补齐搬迁高程控制线‘750m高程’与汛期明确监测的风险情景‘库岸失稳’",
        "add_ents": [
            ("750m高程", "StructureUnit"),
            ("库岸失稳", "DefectType"),
        ],
    },
    "KG2-0568": {
        "reason": "规则2：将‘垂直位移仪’由 StructureUnit 归正为 MonitoringPoint",
        "retype_by_pat": True,
    },
    "KG2-0455": {
        "reason": "规则3：将‘混凝土缺失’拆分为构件‘二期混凝土(StructureUnit)’与病害‘缺失(DefectType)’（与 KG2-0030 及本段其余病害拆分口径统一），同步更新关系",
        "remove_ents": [("混凝土缺失", "DefectType")],
        "remove_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "混凝土缺失"),
            ("INSTANCE_OF", "DefectEvent", "混凝土缺失"),
        ],
        "add_ents": [
            ("二期混凝土", "StructureUnit"),
            ("缺失", "DefectType"),
        ],
        "add_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "缺失"),
            ("INSTANCE_OF", "DefectEvent", "缺失"),
            ("LOCATED_AT", "DefectEvent", "二期混凝土"),
        ],
    },
    "KG2-0555": {
        "reason": "规则5+7：补齐原文确认持续病害‘蠕动变形’及对应关系，补齐核心岩土指标‘抗剪强度’、工况‘多日连续降雨’‘水库水位持续涨落’与演进失稳现象‘失稳’‘局部垮塌’‘滑移变形’；修复 c2b、c5 退化为整段的错误主张跨度",
        "add_ents": [
            ("蠕动变形", "DefectType"),
            ("抗剪强度", "MonitoringIndicator"),
            ("多日连续降雨", "OperationCondition"),
            ("水库水位持续涨落", "OperationCondition"),
            ("失稳", "DefectType"),
            ("局部垮塌", "DefectType"),
            ("滑移变形", "DefectType"),
        ],
        "add_rels": [
            ("ASSERTS_DEFECT", "DefectEvent", "蠕动变形"),
            ("INSTANCE_OF", "DefectEvent", "蠕动变形"),
        ],
        "fix_pol_items": {
            "c2b": (
                "在雨季时则处于不稳定~基本稳定状态，且在暴雨工 况下的稳定系数均小于一级边坡所要求的边坡稳定安全系数，表明边 坡在雨季处于不安全状态。",
                "confirmed_issue",
            ),
            "c5": (
                "因此，该边坡在水库水位持续涨落过程中，在多日连续降雨的激 发作用下，随着时间的推移，坡体前缘岩土体发生局部垮塌或滑移变 形后，形成新的临空面，并由此导致紧邻前缘的岩土体又发生局部垮 塌或滑移变形，依此类推，在宏观上表现出从前向后扩展的“渐进后 退式”变形和滑动。",
                "hypothetical_uncertain",
            ),
        },
    },
}

# 标注需在二次重抽取前拆分为子段的超长/混杂段落（不改动 v3.0 原始 59 ID，供后续切段版与重抽取使用）
LONG_SPLIT_RECOMMENDATIONS: dict[str, str] = {
    "KG2-0487": "1803字 Word 合并单元格 3 倍重复巡检表，建议先在预处理中按单元格去重并压缩为巡检结论摘要",
    "KG2-0026": "920字横跨‘溶洞堵漏/灌浆成果/效果检验/存在问题’4 节，建议按原节号切为 3 至 4 个独立子段",
    "KG2-0262": "911字含 5 条仿真结论（①至⑤），建议按编号切为‘开裂成因仿真(①②)’与‘温控及运行建议(③④⑤)’两段",
    "KG2-0322": "796字应急预案第 2 至 10 条，建议切为‘险情监测与抢修(4-7条)’与‘撤离及终止流程(2-3,8-10条)’",
    "KG2-0105": "752字蓄水三阶段后续工作计划，建议按第一/第二/第三阶段切为 3 段（约 250 字/段）",
    "KG2-0027": "735字考核表第 1 至 7 项，前 6 项多为行政管理打分，建议按条目切分使第 4、7 项独立成段",
    "KG2-0030": "662字合并 2022 检查、2023 水下检查、2017 泄洪检查、2019 地形测量 4 次独立事件，建议按事件切为 3 至 4 段",
    "KG2-0154": "643字含防渗方案、平洞揭露溶洞、回填封堵处理、压水试验 4 个自然段，建议按原自然段切为 3 段",
    "KG2-0204": "519字含 7#/8#坝段渗压、右岸2#岩溶管道、11#坝段597m层面 3 处独立隐患，建议按原小标题 3)、4) 切为 3 段",
    "KG2-0334": "533字邻谷渗漏论证，建议按‘渗漏假设提出’与‘地质论证及否定结论’切为 2 段",
    "KG2-0179": "502字稀遇洪水调度，建议按‘常规调度监测’与‘超标准漫坝/溃坝应急’切为 2 段",
    "KG2-0555": "497字田坝边坡稳定性分析，建议按‘实测变形现状’与‘水位涨落失稳演进及治理建议’切为 2 段",
}


def validate_sample(s: dict[str, Any]) -> list[str]:
    errs: list[str] = []
    sid = s["sample_id"]
    src = s["source_text"]
    L = len(src)

    if not s["source_usable"]:
        if s["gold_entities"] or s["gold_relations"] or s["gold_polarity_items"] or s["gold_treatment_items"]:
            errs.append(f"[{sid}] usable=False 但仍有非空标注")
        return errs

    ent_map: dict[str, set[str]] = {}
    seen_ent: set[tuple[str, str]] = set()
    for e in s["gold_entities"]:
        nt = e["norm_text"]
        tp = e["entity_type"]
        sp = e["span"]
        if sp[0] < 0 or sp[1] <= sp[0] or sp[1] > L:
            errs.append(f"[{sid}] 实体下标无效: {nt}({tp}) span={sp}")
        if nt in FORBIDDEN_VAGUE_ENTITIES:
            errs.append(f"[{sid}] 残留禁用空泛词: {nt}({tp})")
        if tp == "StructureUnit" and V3_INSTRUMENT_PAT.search(nt):
            errs.append(f"[{sid}] 监测仪器误标为 StructureUnit: {nt}")
        if (nt, tp) in seen_ent:
            errs.append(f"[{sid}] 重复实体: {nt}({tp})")
        seen_ent.add((nt, tp))
        ent_map.setdefault(nt, set()).add(tp)

    seen_rel: set[tuple[str, str, str]] = set()
    for r in s["gold_relations"]:
        rt, sk, tk = r["relation_type"], r["source_key"], r["target_key"]
        if (rt, sk, tk) in seen_rel:
            errs.append(f"[{sid}] 重复关系: {rt}({sk}->{tk})")
        seen_rel.add((rt, sk, tk))
        if rt == "TREATS":
            if sk not in ent_map or "TreatmentType" not in ent_map[sk]:
                errs.append(f"[{sid}] TREATS 头实体缺失或类型非 TreatmentType: {sk}")
            if tk not in ent_map or "DefectType" not in ent_map[tk]:
                errs.append(f"[{sid}] TREATS 尾实体缺失或类型非 DefectType: {tk}")
        else:
            if tk not in ent_map:
                errs.append(f"[{sid}] 关系尾实体不在 gold_entities 中: {rt}({sk}->{tk})")
            else:
                tps = ent_map[tk]
                if rt in {"ASSERTS_DEFECT"} and "DefectType" not in tps:
                    errs.append(f"[{sid}] ASSERTS_DEFECT 尾实体类型不符: {tk} -> {tps}")
                if rt == "ASSERTS_ANOMALY" and "MonitoringAnomalyType" not in tps:
                    errs.append(f"[{sid}] ASSERTS_ANOMALY 尾实体类型不符: {tk} -> {tps}")
                if rt == "ASSERTS_TREATMENT" and "TreatmentType" not in tps:
                    errs.append(f"[{sid}] ASSERTS_TREATMENT 尾实体类型不符: {tk} -> {tps}")
                if rt == "ASSERTS_STATE" and not (tps & {"StructureUnit", "MonitoringPoint", "HydropowerStation"}):
                    errs.append(f"[{sid}] ASSERTS_STATE 尾实体应为工程对象而非病害/异常: {tk} -> {tps}")
                if rt == "LOCATED_AT" and "StructureUnit" not in tps:
                    errs.append(f"[{sid}] LOCATED_AT 尾实体类型非 StructureUnit: {tk} -> {tps}")
                if rt == "INSTANCE_OF":
                    if sk == "DefectEvent" and "DefectType" not in tps:
                        errs.append(f"[{sid}] INSTANCE_OF(DefectEvent) 尾实体非 DefectType: {tk} -> {tps}")
                    if sk == "MonitoringAnomaly" and "MonitoringAnomalyType" not in tps:
                        errs.append(f"[{sid}] INSTANCE_OF(MonitoringAnomaly) 尾实体非 MonitoringAnomalyType: {tk} -> {tps}")

    for item in s["gold_polarity_items"]:
        sp = item["span"]
        if sp[0] < 0 or sp[1] <= sp[0] or (sp == [0, L] and L > 80):
            errs.append(f"[{sid}] 极性主张跨度异常: {item['claim_id']} span={sp} len={L}")
    for item in s["gold_treatment_items"]:
        sp = item["span"]
        if sp[0] < 0 or sp[1] <= sp[0] or (sp == [0, L] and L > 80):
            errs.append(f"[{sid}] 处置主张跨度异常: {item['claim_id']} span={sp} len={L}")

    return errs


def main() -> None:
    raw_v21 = json.loads(SRC_V21.read_text(encoding="utf-8"))
    g59_v21 = [s for s in raw_v21["samples"] if s.get("station") in THREE_PLUS]
    assert len(g59_v21) == 59, f"Expected 59 concrete-dam samples, got {len(g59_v21)}"

    v3_samples: list[dict[str, Any]] = []
    diff_rows: list[dict[str, Any]] = []
    all_errors: list[str] = []

    old_usable = sum(1 for s in g59_v21 if s["source_usable"])
    old_ents = sum(len(s["gold_entities"]) for s in g59_v21)
    old_rels = sum(len(s["gold_relations"]) for s in g59_v21)

    ent_type_cnt = Counter()
    rel_type_cnt = Counter()
    pol_cnt = Counter()
    trt_cnt = Counter()

    for old_s in g59_v21:
        s = copy.deepcopy(old_s)
        sid = s["sample_id"]
        src = s["source_text"]
        old_e_set = {(e["norm_text"], e["entity_type"]) for e in old_s["gold_entities"]}
        old_r_set = {(r["relation_type"], r["source_key"], r["target_key"]) for r in old_s["gold_relations"]}
        change_type = "无变动"
        change_reason = ""

        if sid in NON_OPERATIONAL_WASTE_REASONS:
            change_type = "规则1-废段清零"
            change_reason = NON_OPERATIONAL_WASTE_REASONS[sid]
            s["source_usable"] = False
            s["segment_polarity"] = "no_safety_claim"
            s["segment_treatment_status"] = "none"
            s["gold_entities"] = []
            s["gold_relations"] = []
            s["gold_polarity_items"] = []
            s["gold_treatment_items"] = []
            s["v3_audit_note"] = f"[v3.0规则1] {change_reason}"
        elif sid in EXPERT_PATCHES:
            patch = EXPERT_PATCHES[sid]
            change_type = "规则2-7-实体关系精修"
            change_reason = patch["reason"]

            # 1) Retype instruments if flagged
            cur_ents: list[dict[str, Any]] = []
            for e in s["gold_entities"]:
                ne = dict(e)
                if patch.get("retype_by_pat") and ne["entity_type"] == "StructureUnit" and V3_INSTRUMENT_PAT.search(ne["norm_text"]):
                    ne["entity_type"] = "MonitoringPoint"
                cur_ents.append(ne)

            # 2) Remove specified entities
            rm_e = set(patch.get("remove_ents") or [])
            cur_ents = [e for e in cur_ents if (e["norm_text"], e["entity_type"]) not in rm_e]

            # 3) Add specified entities (deduped & grounded verbatim)
            seen_e = {(e["norm_text"], e["entity_type"]) for e in cur_ents}
            for nt, tp in (patch.get("add_ents") or []):
                if (norm_ws(nt), tp) not in seen_e:
                    cur_ents.append(make_entity(nt, tp, src, sid))
                    seen_e.add((norm_ws(nt), tp))

            # Renumber mention_id cleanly
            for idx, e in enumerate(cur_ents, 1):
                e["mention_id"] = f"m{idx}"
            s["gold_entities"] = cur_ents

            # 4) Update relations
            rm_r = set(patch.get("remove_rels") or [])
            cur_rels = [
                r for r in s["gold_relations"]
                if (r["relation_type"], r["source_key"], r["target_key"]) not in rm_r
            ]
            seen_r = {(r["relation_type"], r["source_key"], r["target_key"]) for r in cur_rels}
            for rt, sk, tk in (patch.get("add_rels") or []):
                k = (rt, sk, norm_ws(tk))
                if k not in seen_r:
                    cur_rels.append({"relation_type": rt, "source_key": sk, "target_key": norm_ws(tk)})
                    seen_r.add(k)
            cur_rels.sort(key=lambda r: (r["relation_type"], r["source_key"], r["target_key"]))
            s["gold_relations"] = cur_rels

            # 5) Fix broken claim spans if specified
            if patch.get("fix_pol_items"):
                new_pitems = []
                for item in s["gold_polarity_items"]:
                    cid = item["claim_id"]
                    if cid in patch["fix_pol_items"]:
                        snip, pcls = patch["fix_pol_items"][cid]
                        new_pitems.append(make_claim_item(cid, snip, "gold_polarity_class", pcls, src, sid))
                    else:
                        new_pitems.append(item)
                s["gold_polarity_items"] = new_pitems

            s["v3_audit_note"] = f"[v3.0专家核定] {change_reason}"
        else:
            s["v3_audit_note"] = "[v3.0专家核定] 原标注与 7 条规范完全一致，维持不变"

        if sid in LONG_SPLIT_RECOMMENDATIONS:
            s["v3_long_split_note"] = LONG_SPLIT_RECOMMENDATIONS[sid]

        # Validate strictly
        errs = validate_sample(s)
        all_errors.extend(errs)

        # Stats
        if s["source_usable"]:
            for e in s["gold_entities"]:
                ent_type_cnt[e["entity_type"]] += 1
            for r in s["gold_relations"]:
                rel_type_cnt[r["relation_type"]] += 1
            for p in s["gold_polarity_items"]:
                pol_cnt[p["gold_polarity_class"]] += 1
            for t in s["gold_treatment_items"]:
                trt_cnt[t["gold_status"]] += 1

        new_e_set = {(e["norm_text"], e["entity_type"]) for e in s["gold_entities"]}
        new_r_set = {(r["relation_type"], r["source_key"], r["target_key"]) for r in s["gold_relations"]}
        if change_type != "无变动":
            added_e = sorted(new_e_set - old_e_set)
            removed_e = sorted(old_e_set - new_e_set)
            added_r = sorted(new_r_set - old_r_set)
            removed_r = sorted(old_r_set - new_r_set)
            diff_rows.append({
                "sample_id": sid,
                "电站": s["station"],
                "盲测集": "是" if s.get("is_blind30") else "否",
                "字数": len(src),
                "修订类别": change_type,
                "可用性变化": f"{old_s['source_usable']} -> {s['source_usable']}",
                "实体数变化": f"{len(old_e_set)} -> {len(new_e_set)}",
                "关系数变化": f"{len(old_r_set)} -> {len(new_r_set)}",
                "删去或改类实体": "; ".join(f"{t}({tp})" for t, tp in removed_e) or "无",
                "新增或归正实体": "; ".join(f"{t}({tp})" for t, tp in added_e) or "无",
                "删去关系": "; ".join(f"{rt}({sk}->{tk})" for rt, sk, tk in removed_r) or "无",
                "新增关系": "; ".join(f"{rt}({sk}->{tk})" for rt, sk, tk in added_r) or "无",
                "专家修订依据": change_reason,
                "长段切分建议": LONG_SPLIT_RECOMMENDATIONS.get(sid, "无需切分"),
            })

        v3_samples.append(s)

    if all_errors:
        print("VALIDATION ERRORS DETECTED:")
        for e in all_errors:
            print("  ERROR:", e)
        raise SystemExit(1)

    new_usable = sum(1 for s in v3_samples if s["source_usable"])
    new_blind_usable = sum(1 for s in v3_samples if s["source_usable"] and s.get("is_blind30"))
    new_ents = sum(len(s["gold_entities"]) for s in v3_samples)
    new_rels = sum(len(s["gold_relations"]) for s in v3_samples)

    out_payload = {
        "meta": {
            "benchmark_version": "ch02-concrete-3dams-gold-59/v3.0-expert-clean",
            "derived_from": SRC_V21.name,
            "sample_count": len(v3_samples),
            "usable_count": new_usable,
            "non_usable_count": len(v3_samples) - new_usable,
            "blind20_total": sum(1 for s in v3_samples if s.get("is_blind30")),
            "blind20_usable": new_blind_usable,
            "unified_entity_classes": 8,
            "unified_relation_classes": 7,
            "total_gold_entities": new_ents,
            "total_gold_relations": new_rels,
            "entity_type_distribution": dict(ent_type_cnt),
            "relation_type_distribution": dict(rel_type_cnt),
            "total_gold_polarity_items": sum(pol_cnt.values()),
            "polarity_item_distribution": dict(pol_cnt),
            "total_gold_treatment_items": sum(trt_cnt.values()),
            "treatment_item_distribution": dict(trt_cnt),
            "modified_samples_count": len(diff_rows),
            "self_check_errors": 0,
        },
        "samples": v3_samples,
    }
    OUT_V3_JSON.write_text(json.dumps(out_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    with OUT_DIFF_CSV.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(diff_rows[0].keys()))
        w.writeheader()
        w.writerows(diff_rows)

    md_lines = [
        "# 第二章三座混凝土坝 59 段抽取金标准（v3.0 领域专家核定版）审校报告",
        "",
        "本版本基于既有冻结文件 `ch02_extraction_gold_100_v21.json` 中的 59 段三坝及流域综合样本逐字审校生成，保留全部 59 个原始样本编号，不覆盖旧版冻结文件。",
        "",
        "## 一、核心统计对比（v2.1 vs v3.0）",
        "",
        "| 统计项 | v2.1 原版（59 段） | v3.0 干净版（59 段） | 变化说明 |",
        "|---|---:|---:|---|",
        f"| 有效工程运行段（usable=True） | {old_usable} | {new_usable} | 统一清零 11 段无运行事件的行政/规范/教材/选址段 |",
        f"| 废段/负对照段（usable=False） | {59 - old_usable} | {59 - new_usable} | 与原有 17 段废段保持同一过滤标准 |",
        f"| 20 段盲测子集有效段数 | 15 | {new_blind_usable} | 剔除 KG2-0094（检查条文）与 KG2-0216（设计规范） |",
        f"| 标注实体总数 | {old_ents} | {new_ents} | 剔除废段与空泛词，补齐漏标构件/病害/仪器 |",
        f"| 标注显式关系总数 | {old_rels} | {new_rels} | 补齐显式缺陷与处置边，统一安全状态锚点 |",
        f"| 修订样本数 | — | {len(diff_rows)} / 59 | 11 段废段清零 + 21 段精修，27 段原样保留 |",
        "| 程序自洽性错误数 | — | 0 | 全部实体逐字命中、关系端点合法、主张跨度精确 |",
        "",
        "## 二、七条核定规则汇总",
        "",
        "1. **规则 1（运行安全范围统一）**：行政回函（KG2-0326）、地方卫生条款（KG2-0143）、通用国标/行标条文（KG2-0016、KG2-0094、KG2-0216）、通用力学计算原理与软件介绍（KG2-0115、KG2-0188、KG2-0133）、通用原则与防汛宣传（KG2-0547、KG2-0412）及建坝前选址比选（KG2-0191）统一置 `source_usable=False` 并清零实体。",
        "2. **规则 2（监测仪器归类闭环）**：将漏归为 `StructureUnit` 的地震台网与遥测设备（KG2-0023）、压力表（KG2-0026）、垂直位移仪（KG2-0568）、水情站网（KG2-0179）统一归正为 `MonitoringPoint`；将 KG2-0179 中的`渗漏`由 `MonitoringIndicator` 归正为 `DefectType`。",
        "3. **规则 3（构件与病害分家 + 清除空泛词）**：拆分`泄洪弧门启闭机`、`故障闸门`、`二期混凝土缺失`；删除与手册冲突的裸泛词`缺陷`、`工程缺陷`、`施工缺陷`、`处理`、`加强处理`，并将 KG2-0027 中的`缺陷`还原为原文`混凝土缺陷`。",
        "4. **规则 4（否定排查句病害词口径统一）**：统一否定排查短语（并无涌水、无明显渗漏、未见变形开裂）不抽为 `DefectType`，仅保留已确认病害与明确讨论的假设风险词。",
        "5. **规则 5（补齐原文显式漏标）**：补齐 KG2-0030 水下检查遗漏的 8 项构件与病害及对应关系、KG2-0555 遗漏的`蠕动变形`及岩土核心词、KG2-0123 的`贯穿性裂缝`与`定期维护`、KG2-0154 的`河床悬挂式帷幕`/`检查孔`/`清除洞内积渣`、KG2-0026 的`帷幕灌浆`/`Pk380岩溶管道`、KG2-0061 的`地下水位孔`、KG2-0105 的`绕坝渗流监测孔`/`永久堵头`等。",
        "6. **规则 6（SafetyState 锚点统一）**：清理 KG2-0044、KG2-0204、KG2-0334 中挂向病害词（涌水/渗漏）的 `ASSERTS_STATE`，全库 100% 指向受检工程对象。",
        "7. **规则 7（主张跨度与程序零报错）**：修复 KG2-0555 中退化为整段的 `c2b`、`c5` 跨度，程序全量检验 0 错误。",
        "",
        "## 三、逐条修订明细",
        "",
        "| 样本 | 电站 | 盲测 | 修订类别 | 实体数 | 关系数 | 修订依据 |",
        "|---|---|---|---|:---:|:---:|---|",
    ]
    for r in diff_rows:
        md_lines.append(
            f"| {r['sample_id']} | {r['电站']} | {r['盲测集']} | {r['修订类别']} | {r['实体数变化']} | {r['关系数变化']} | {r['专家修订依据']} |"
        )

    md_lines += [
        "",
        "## 四、下一步重抽取前的超长段切分建议（共 12 段超过 450 字）",
        "",
        "当前 v3.0 保留全部 59 个原始编号以便与 v2.1 直接对照。若进入下一步两步重抽取，建议在文本预处理环节对以下 12 段超长或合并单元格段落执行规则切分（控制在 150 至 300 字每段）：",
        "",
        "| 样本 | 原字数 | 切分建议 |",
        "|---|---:|---|",
    ]
    for sid, note in LONG_SPLIT_RECOMMENDATIONS.items():
        orig_len = next(len(x["source_text"]) for x in v3_samples if x["sample_id"] == sid)
        md_lines.append(f"| {sid} | {orig_len} | {note} |")

    OUT_REPORT_MD.write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    print("SUCCESS: v3.0 gold standard built and passed ALL strict consistency checks (0 errors)!")
    print(f"  JSON:   {OUT_V3_JSON}")
    print(f"  CSV:    {OUT_DIFF_CSV}")
    print(f"  Report: {OUT_REPORT_MD}")
    print(f"  Stats:  usable {old_usable} -> {new_usable} | ents {old_ents} -> {new_ents} | rels {old_rels} -> {new_rels} | modified {len(diff_rows)}/59")
    print(f"  Entity dist:   {dict(ent_type_cnt)}")
    print(f"  Relation dist: {dict(rel_type_cnt)}")
    print(f"  Polarity dist: {dict(pol_cnt)}")
    print(f"  Treat dist:    {dict(trt_cnt)}")


if __name__ == "__main__":
    main()
