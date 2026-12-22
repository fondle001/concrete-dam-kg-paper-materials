# -*- coding: utf-8 -*-
r"""
第二章全量人工复核成果封版脚本（严格执行《第二章精修与跨章对齐正式执行方案.md》指令 1～3）：
1. 读取 outputs/人工复核工作台/ 下已由人工完整核定的 5 张复核表；
2. 封版全库 342 条病害统一核定底表：论文LaTeX/scripts/data/ch02_all342_physical_audit.csv；
3. 备份并同步更新 知识图谱/第二章知识图谱Neo4j导出/csv/ 中的 nodes_病害记录.csv、
   nodes_破坏子模式.csv（方案 B 更名）与 rels_潜在演化.csv（收紧适用范围）；
4. 冻结 238 对实体对齐静态基准：论文LaTeX/scripts/data/ch02_alignment_benchmark_238_frozen.json
   （将人工标注为“替换”的 3 对污染负例替换为来自清洗后三坝图谱的 3 对纯净真实异体对）；
5. 封版 90 对跨期同源盲态重审基准：论文LaTeX/scripts/data/ch02_cp_human90_audited.json；
6. 输出完整核定统计摘要：论文LaTeX/scripts/data/ch02_audit_summary_stats.json。
"""
from __future__ import annotations

import csv
import json
import re
import shutil
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT = Path(r"d:\2026-5-12大论文")
WORK_DIR = ROOT / "outputs" / "人工复核工作台"
NEO_DIR = ROOT / "知识图谱" / "第二章知识图谱Neo4j导出" / "csv"
NEO_BACKUP_DIR = ROOT / "知识图谱" / "第二章知识图谱Neo4j导出" / "csv_backup_pre_audit"
DATA_DIR = ROOT / "论文LaTeX" / "scripts" / "data"

T1_PATH = WORK_DIR / "01_全库342条病害记录性质范围与物理归属复核表.csv"
T2_PATH = WORK_DIR / "02_跨期同源90对真值重审与17对分组差异表.csv"
T3_PATH = WORK_DIR / "03_光照独立物理病害四档处置与复查状态核定表.csv"
T4_PATH = WORK_DIR / "04_光照病害与测点三层观测对应核实表.csv"
T5_PATH = WORK_DIR / "05_实体对齐238对静态冻结基准复核表.csv"

OUT_AUDIT_342 = DATA_DIR / "ch02_all342_physical_audit.csv"
OUT_ALIGN_238 = DATA_DIR / "ch02_alignment_benchmark_238_frozen.json"
OUT_CP_90 = DATA_DIR / "ch02_cp_human90_audited.json"
OUT_STATS = DATA_DIR / "ch02_audit_summary_stats.json"

# 经核查，Table 03 中标注为“复查仍存异常”但档案明确记载曾实施局部工程修补/灌浆/增设补强堵头的 4 处物理病害
PARTIAL_TREATED_STILL_ABNORMAL = {
    "CLU_010",                # 2015~2016事故门门槽修补及水下清理（主检修门槽仍待修）
    "PHY_78_UPLIFT_CURTAIN",  # 7#坝段早期曾作局部处理，其余段未新补灌
    "PHY_DIV_PLUG_SEEP",      # 蓄水期下游增设补强堵头段、联系段与平压堵头段
    "CLU_013",                # 2014年首次泄洪溢流面破损经化灌修补
}

# Table 05 中 3 对人工标注为“替换”的污染 G_real_neg 负例 -> 替换为来自清洗后三坝图谱的 3 对纯净真实异体对
ALIGN_REPLACEMENTS: dict[str, dict[str, Any]] = {
    "AL-027": {
        "split": "验证",
        "stratum": "G_real_neg",
        "station_a": "普定",
        "text_a": "边坡及近坝库岸",
        "station_b": "普定",
        "text_b": "右岸坝肩及拱座",
        "label": 0,
        "replaced_reason": "原样本左侧[普定:3#坝段裂缝](FL-0094)经表01核定为他坝文献剔除，替换为普定纯净图谱工程结构异体对（字符重叠2字，δ=1）",
    },
    "AL-113": {
        "split": "测试",
        "stratum": "G_real_neg",
        "station_a": "光照",
        "text_a": "16#坝段",
        "station_b": "光照",
        "text_b": "17#坝段",
        "label": 0,
        "replaced_reason": "原样本为3#坝段竖向裂缝截断长句假负例污染，替换为光照纯净图谱相邻坝段异体对（字符重叠2字，δ=0）",
    },
    "AL-128": {
        "split": "测试",
        "stratum": "G_real_neg",
        "station_a": "光照",
        "text_a": "表底孔泄洪建筑物",
        "station_b": "光照",
        "text_b": "引水发电建筑物",
        "label": 0,
        "replaced_reason": "原样本左侧为不完整截断长句噪声，替换为光照纯净图谱不同枢纽建筑物异体对（字符重叠3字，δ=1）",
    },
}


def read_csv(path: Path) -> list[dict[str, str]]:
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def extract_joint_subtype(submode: str, remark: str) -> str:
    if submode != "坝基垫层及坝体接缝开裂渗水":
        return ""
    for jt in ("齿槽垫层裂缝", "建基面接触缝", "坝体横缝", "水平施工缝"):
        if jt in remark:
            return jt
    return ""


def map_dual_status(phy_id: str, t3_status: str, nature: str, scope: str, submode: str) -> tuple[str, str, str]:
    """将表 03 核定状态映射为正交双属性：(工程处置状态, 档案复查结论, 综合状态)。"""
    if nature in ("检查正常", "仿真预测", "他坝文献"):
        return ("非病害剥离", "非病害剥离", "非病害剥离")
    if nature == "金结设备":
        return ("非结构设备归档", "非结构设备归档", "非结构设备归档")
    if submode == "仪器基准跳变与数据质量异常":
        return ("仪器异常分流", "仪器异常分流", "仪器异常分流")
    if scope == "库区远岸隐患":
        return ("库区远岸归档", "库区远岸归档", "库区远岸归档")

    if t3_status == "已处理且复查稳定":
        return ("已实施处理", "复查确认稳定", "已处理且复查稳定")
    if t3_status == "已处理待复查":
        return ("已实施处理", "尚未复查或现状不明", "已处理待复查")
    if t3_status == "未处理且复查稳定":
        return ("未实施处理", "复查确认稳定", "未处理且复查稳定")
    if t3_status == "复查仍存异常":
        trt_state = "已实施处理" if phy_id in PARTIAL_TREATED_STILL_ABNORMAL else "未实施处理"
        return (trt_state, "复查仍存异常", "复查仍存异常")
    if t3_status == "处置或现状不明":
        return ("处置情况不明", "尚未复查或现状不明", "处置或现状不明")
    if t3_status == "非病害剥离":
        return ("非病害剥离", "非病害剥离", "非病害剥离")
    # 普定与善泥坡（未入光照表 03）：如实按档案核定状态留为“未纳入光照专项复查”或按原文措施标记
    return ("待专题核查", "尚未复查或现状不明", "他坝档案归档")


def map_granularity(nature: str) -> str:
    if nature == "有效病害":
        return "具体病害记录"
    if nature == "宏观汇总":
        return "宏观汇总记录"
    if nature == "金结设备":
        return "金结设备记录"
    if nature == "检查正常":
        return "无异常排查记录"
    if nature == "仿真预测":
        return "仿真与风险预测"
    if nature == "他坝文献":
        return "他坝文献综述"
    return nature


def main() -> None:
    # 0. 备份 Neo4j 原始 CSV
    if not NEO_BACKUP_DIR.exists():
        shutil.copytree(NEO_DIR, NEO_BACKUP_DIR)
        print(f"Backed up Neo4j CSV dir to: {NEO_BACKUP_DIR}")
    else:
        print(f"Neo4j CSV backup already exists: {NEO_BACKUP_DIR}")

    r1 = read_csv(T1_PATH)
    r2 = read_csv(T2_PATH)
    r3 = read_csv(T3_PATH)
    r4 = read_csv(T4_PATH)
    r5 = read_csv(T5_PATH)

    assert len(r1) == 342, f"Expected 342 rows in T1, got {len(r1)}"
    assert len(r2) == 90, f"Expected 90 rows in T2, got {len(r2)}"
    assert len(r3) == 105, f"Expected 105 rows in T3, got {len(r3)}"
    assert len(r4) == 386, f"Expected 386 rows in T4, got {len(r4)}"
    assert len(r5) == 238, f"Expected 238 rows in T5, got {len(r5)}"

    c1_nat = "【人工核定：记录性质(有效病害/宏观汇总/检查正常/仿真预测/他坝文献/金结设备)】"
    c1_rng = "【人工核定：工程范围(枢纽主体与近坝区/库区远岸隐患/非本工程剔除)】"
    c1_phy = "【人工核定：最终物理病害编号(或同源待核)】"
    c1_sub = "【人工核定：结构子模式(光照样本填)】"
    c1_rem = "【人工复核备注】"

    c3_st = [c for c in r3[0].keys() if "人工核定状态" in c][0]
    c3_doc = [c for c in r3[0].keys() if "依据文档名" in c][0]
    c3_yr = [c for c in r3[0].keys() if "年份" in c and "必填" in c][0]
    c3_txt = [c for c in r3[0].keys() if "原文依据" in c][0]
    t3_by_phy = {r["物理病害编号"].strip(): r for r in r3}

    # 1. 构建全库 342 条统一核定底表
    audit_rows: list[dict[str, str]] = []
    audit_by_uid: dict[str, dict[str, str]] = {}

    for row in r1:
        uid = row["图谱UID"].strip()
        rec_id = row["记录编号"].strip()
        sta = row["电站"].strip()
        nat = row[c1_nat].strip()
        rng = row[c1_rng].strip()
        phy = row[c1_phy].strip()
        sub = row[c1_sub].strip()
        rem = row[c1_rem].strip()
        gran = map_granularity(nat)
        jtype = extract_joint_subtype(sub, rem)

        t3_row = t3_by_phy.get(phy) if sta == "光照" else None
        t3_status = t3_row[c3_st].strip() if t3_row else ""
        trt_state, rev_state, comb_state = map_dual_status(phy, t3_status, nat, rng, sub)

        if t3_row:
            basis_doc = t3_row[c3_doc].strip()
            basis_yr = t3_row[c3_yr].strip()
            basis_txt = t3_row[c3_txt].strip()
        elif sta == "光照" and rng == "库区远岸隐患":
            basis_doc = row["出处文档名"].strip()
            basis_yr = row["报告年份"].strip() or "2017/2024"
            basis_txt = rem
        else:
            basis_doc = row["出处文档名"].strip()
            basis_yr = row["报告年份"].strip()
            basis_txt = rem

        # 对光照剥离项（原 CLU_xxx 在 T3 中已填写剥离依据），尝试按旧临时编号回填精确剥离依据
        if sta == "光照" and not t3_row and nat in ("检查正常", "仿真预测"):
            old_clu = row["第三章临时物理编号"].strip()
            if old_clu in t3_by_phy:
                basis_doc = t3_by_phy[old_clu][c3_doc].strip()
                basis_yr = t3_by_phy[old_clu][c3_yr].strip()
                basis_txt = t3_by_phy[old_clu][c3_txt].strip()

        out_row = {
            "记录编号": rec_id,
            "图谱UID": uid,
            "电站": sta,
            "标准部位": row["标准部位"].strip(),
            "图谱病害类别": row["图谱病害类别"].strip(),
            "表观现象": row["表观现象"].strip(),
            "证据类别": row["证据类别"].strip(),
            "发现时间": row["发现时间"].strip(),
            "报告年份": row["报告年份"].strip(),
            "出处文档名": row["出处文档名"].strip(),
            "节点名称": row["节点名称"].strip(),
            "原文摘录": row["原文摘录"].strip(),
            "冲突候选组": row["冲突候选组"].strip(),
            "旧临时物理编号": row["第三章临时物理编号"].strip(),
            "记录性质": nat,
            "记录粒度": gran,
            "工程范围标识": rng,
            "物理病害编号": phy,
            "核定结构子模式": sub,
            "接缝细类": jtype,
            "工程处置状态": trt_state,
            "档案复查结论": rev_state,
            "综合核定状态": comb_state,
            "核定依据文档": basis_doc,
            "核定依据年份": basis_yr,
            "核定依据": basis_txt,
            "人工复核备注": rem,
        }
        audit_rows.append(out_row)
        audit_by_uid[uid] = out_row

    # 校验：全部光照枢纽主体结构有效/宏观记录均无空白依据且零默认兜底
    for r in audit_rows:
        if r["电站"] == "光照" and r["记录性质"] in ("有效病害", "宏观汇总") and r["工程范围标识"] == "枢纽主体与近坝区" and r["核定结构子模式"] != "仪器基准跳变与数据质量异常":
            assert r["核定依据"].strip(), f"Empty basis for {r['记录编号']}"
            assert r["工程处置状态"] in ("已实施处理", "未实施处理", "处置情况不明"), f"Invalid trt state for {r['记录编号']}: {r['工程处置状态']}"
            assert r["档案复查结论"] in ("复查确认稳定", "复查仍存异常", "尚未复查或现状不明"), f"Invalid rev state for {r['记录编号']}: {r['档案复查结论']}"

    with open(OUT_AUDIT_342, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(audit_rows[0].keys()))
        w.writeheader()
        w.writerows(audit_rows)
    print(f"Saved sealed 342-record master audit table: {OUT_AUDIT_342}")

    # 2. 同步更新 Neo4j 导出 CSV（保留原列完全兼容，补充核定属性；更新方案 B 名称）
    neo_def_path = NEO_DIR / "nodes_病害记录.csv"
    neo_def_rows = read_csv(neo_def_path)
    orig_cols = [c for c in neo_def_rows[0].keys() if c not in {
        "物理病害编号", "记录性质", "记录粒度", "工程范围标识", "接缝细类",
        "工程处置状态", "档案复查结论", "核定依据文档", "核定依据年份", "核定依据",
    }]
    new_cols = [
        "物理病害编号", "记录性质", "记录粒度", "工程范围标识", "接缝细类",
        "工程处置状态", "档案复查结论", "核定依据文档", "核定依据年份", "核定依据",
    ]
    # 保持 :LABEL 在最后一列，符合 neo4j-admin import 习惯
    if ":LABEL" in orig_cols:
        orig_cols.remove(":LABEL")
        final_cols = orig_cols + new_cols + [":LABEL"]
    else:
        final_cols = orig_cols + new_cols

    updated_neo_def = []
    for nr in neo_def_rows:
        uid = nr["uid:ID"].strip()
        ar = audit_by_uid[uid]
        row_out = {k: nr.get(k, "") for k in final_cols}
        row_out["物理病害编号"] = ar["物理病害编号"]
        row_out["记录性质"] = ar["记录性质"]
        row_out["记录粒度"] = ar["记录粒度"]
        row_out["工程范围标识"] = ar["工程范围标识"]
        row_out["接缝细类"] = ar["接缝细类"]
        row_out["工程处置状态"] = ar["工程处置状态"]
        row_out["档案复查结论"] = ar["档案复查结论"]
        row_out["核定依据文档"] = ar["核定依据文档"]
        row_out["核定依据年份"] = ar["核定依据年份"]
        row_out["核定依据"] = ar["核定依据"]
        updated_neo_def.append(row_out)

    with open(neo_def_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=final_cols)
        w.writeheader()
        w.writerows(updated_neo_def)
    print(f"Updated Neo4j nodes_病害记录.csv ({len(updated_neo_def)} rows, +{len(new_cols)} audited columns)")

    # 更新 nodes_破坏子模式.csv（方案 B 更名）
    sub_path = NEO_DIR / "nodes_破坏子模式.csv"
    sub_rows = read_csv(sub_path)
    for sr in sub_rows:
        if sr["uid:ID"] == "MODE::SUB_2":
            sr["name"] = "坝基垫层及坝体接缝开裂渗水"
            sr["机理说明"] = "坝基齿槽垫层裂缝、建基面接触缝、坝体横缝及水平施工缝开裂张开或渗水"
            sr["校核参数说明"] = "区分四类接缝细类开展应力与开合趋势校核"
    with open(sub_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(sub_rows[0].keys()))
        w.writeheader()
        w.writerows(sub_rows)
    print("Updated Neo4j nodes_破坏子模式.csv (Plan B joint submode name)")

    # 更新 rels_潜在演化.csv（方案 B 更名 + 收紧适用范围）
    evo_path = NEO_DIR / "rels_潜在演化.csv"
    evo_rows = read_csv(evo_path)
    for er in evo_rows:
        if er[":START_ID"] == "MODE::SUB_2" and er[":END_ID"] == "MODE::SUB_4":
            er["演化stage"] = "坝基垫层及坝体接缝开裂渗水演进至坝基扬压力抬升与排水退化（仅限建基面、齿槽及上游防渗帷幕前缘具备渗流连通条件的部位）"
    with open(evo_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(evo_rows[0].keys()))
        w.writeheader()
        w.writerows(evo_rows)
    print("Updated Neo4j rels_潜在演化.csv (Plan B name & narrowed scope)")

    # 3. 冻结 238 对实体对齐静态基准
    frozen_pairs: list[dict[str, Any]] = []
    replaced_log: list[dict[str, Any]] = []
    for row in r5:
        pid = row["样本序号"].strip()
        lbl_raw = row["【人工确认冻结标签(1/0/替换)】"].strip()
        if lbl_raw == "替换":
            rep = ALIGN_REPLACEMENTS[pid]
            replaced_log.append({
                "pair_id": pid,
                "old_pair": f"{row['电站甲']}:{row['实体表述甲']} vs {row['电站乙']}:{row['实体表述乙']}",
                "new_pair": f"{rep['station_a']}:{rep['text_a']} vs {rep['station_b']}:{rep['text_b']}",
                "reason": rep["replaced_reason"],
            })
            frozen_pairs.append({
                "pair_id": pid,
                "split": rep["split"],
                "stratum": rep["stratum"],
                "station_a": rep["station_a"],
                "text_a": f"{rep['station_a']} {rep['text_a']}",
                "raw_text_a": rep["text_a"],
                "station_b": rep["station_b"],
                "text_b": f"{rep['station_b']} {rep['text_b']}",
                "raw_text_b": rep["text_b"],
                "label": int(rep["label"]),
                "is_replaced": True,
                "audit_note": rep["replaced_reason"],
            })
        else:
            sa, sb = row["电站甲"].strip(), row["电站乙"].strip()
            ta, tb = row["实体表述甲"].strip(), row["实体表述乙"].strip()
            frozen_pairs.append({
                "pair_id": pid,
                "split": row["数据集用途"].strip(),
                "stratum": row["样本分层"].strip(),
                "station_a": sa,
                "text_a": f"{sa} {ta}",
                "raw_text_a": ta,
                "station_b": sb,
                "text_b": f"{sb} {tb}",
                "raw_text_b": tb,
                "label": int(lbl_raw),
                "is_replaced": False,
                "audit_note": row["【人工备注】"].strip(),
            })

    val_pairs = [p for p in frozen_pairs if p["split"] == "验证"]
    test_pairs = [p for p in frozen_pairs if p["split"] == "测试"]
    assert len(frozen_pairs) == 238 and len(val_pairs) == 99 and len(test_pairs) == 139
    align_payload = {
        "benchmark_version": "ch02-alignment-238-frozen-v2.0-audited",
        "source_review_table": str(T5_PATH.name),
        "total_pairs": len(frozen_pairs),
        "val_pairs": len(val_pairs),
        "test_pairs": len(test_pairs),
        "test_pos": sum(p["label"] for p in test_pairs),
        "test_neg": sum(1 - p["label"] for p in test_pairs),
        "val_pos": sum(p["label"] for p in val_pairs),
        "val_neg": sum(1 - p["label"] for p in val_pairs),
        "replaced_pairs_count": len(replaced_log),
        "replaced_pairs_log": replaced_log,
        "pairs": frozen_pairs,
    }
    OUT_ALIGN_238.write_text(json.dumps(align_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Saved frozen 238-pair alignment benchmark: {OUT_ALIGN_238} (val={len(val_pairs)}, test={len(test_pairs)}, replaced={len(replaced_log)})")

    # 4. 封版 90 对跨期同源盲态重审真值集
    c2_old = "原人工打分(1同源/0异源)"
    c2_new = "【人工重审最终打分(1/0/剔除非病害)】"
    c2_why = "【人工核定依据】"
    cp90_items = []
    for row in r2:
        new_val = row[c2_new].strip()
        cp90_items.append({
            "pair_id": row["配对编号"].strip(),
            "station": row["电站"].strip(),
            "part": row["标准部位"].strip(),
            "category": row["病害类别"].strip(),
            "is_diff17": row["是否17对差异"].strip(),
            "old_label": int(row[c2_old].strip()),
            "audited_status": "excluded_non_defect" if new_val == "剔除非病害" else "valid_pair",
            "audited_label": None if new_val == "剔除非病害" else int(new_val),
            "uid_a": row["记录甲UID"].strip(),
            "uid_b": row["记录乙UID"].strip(),
            "audit_basis": row[c2_why].strip(),
        })
    valid_cp90 = [x for x in cp90_items if x["audited_status"] == "valid_pair"]
    excl_cp90 = [x for x in cp90_items if x["audited_status"] == "excluded_non_defect"]
    cp90_payload = {
        "benchmark_version": "ch02-cp-human90-blind-audited-v2.0",
        "source_review_table": str(T2_PATH.name),
        "raw_pair_count": len(cp90_items),
        "valid_pair_count": len(valid_cp90),
        "valid_pos_count": sum(x["audited_label"] for x in valid_cp90),
        "valid_neg_count": sum(1 - x["audited_label"] for x in valid_cp90),
        "excluded_non_defect_count": len(excl_cp90),
        "pairs": cp90_items,
    }
    OUT_CP_90.write_text(json.dumps(cp90_payload, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Saved audited 90-pair cross-period benchmark: {OUT_CP_90} (valid={len(valid_cp90)} [pos={cp90_payload['valid_pos_count']}, neg={cp90_payload['valid_neg_count']}], excluded={len(excl_cp90)})")

    # 5. 生成全量精确统计摘要（供正文与跨章门禁直接核验）
    def summarize_station(rows_st: list[dict[str, str]], sta_name: str) -> dict[str, Any]:
        nat_cnt = Counter(r["记录性质"] for r in rows_st)
        rng_cnt = Counter(r["工程范围标识"] for r in rows_st)
        # 三层口径：
        # 层 1：原始抽取归档记录数（raw）
        # 层 2：知识图谱有效保留记录数（剔除他坝文献，保留本工程枢纽主体、库区远岸隐患、金结设备及转入检查正常/仿真背景）
        kg_this_dam = [r for r in rows_st if r["工程范围标识"] != "非本工程剔除"]
        # 本工程实际病害与异常记录（有效病害 + 宏观汇总，含远岸隐患、仪器异常）
        real_defect_all = [r for r in rows_st if r["记录性质"] in ("有效病害", "宏观汇总")]
        # 枢纽主体与近坝区实际病害记录（含有效病害 + 宏观汇总，不含远岸/金结/检查正常/仿真/他坝文献）
        hub_defect_all = [r for r in real_defect_all if r["工程范围标识"] == "枢纽主体与近坝区"]
        hub_specific = [r for r in hub_defect_all if r["记录性质"] == "有效病害"]
        hub_macro = [r for r in hub_defect_all if r["记录性质"] == "宏观汇总"]
        # 区分结构病害 vs 非结构仪器异常
        hub_ins = [r for r in hub_defect_all if r["图谱病害类别"] == "监测仪器与数据异常" or r["核定结构子模式"] == "仪器基准跳变与数据质量异常"]
        hub_struct = [r for r in hub_defect_all if r not in hub_ins]
        hub_struct_spec = [r for r in hub_struct if r["记录性质"] == "有效病害"]
        hub_struct_macro = [r for r in hub_struct if r["记录性质"] == "宏观汇总"]
        hub_ins_spec = [r for r in hub_ins if r["记录性质"] == "有效病害"]

        # 远岸隐患
        far_bank_valid = [r for r in real_defect_all if r["工程范围标识"] == "库区远岸隐患" and r["记录性质"] == "有效病害"]
        far_bank_all = [r for r in rows_st if r["工程范围标识"] == "库区远岸隐患"]

        # 待核记录
        pending_rows = [r for r in rows_st if r["物理病害编号"] == "同源待核"]

        # 物理病害唯一处数（不含同源待核、非病害剥离、非本工程剔除）
        def uniq_phy(rs):
            return sorted({r["物理病害编号"] for r in rs if r["物理病害编号"] not in ("非病害剥离", "非本工程剔除", "同源待核", "")})

        # 独立物理病害状态统计（针对光照枢纽主体结构有效病害）
        phy_status_spec = {}
        for r in hub_struct_spec:
            pid = r["物理病害编号"]
            if pid not in ("同源待核", "非病害剥离", "非本工程剔除", ""):
                phy_status_spec[pid] = (r["综合核定状态"], r["工程处置状态"], r["档案复查结论"])
        phy_status_all_struct = dict(phy_status_spec)
        for r in hub_struct_macro:
            pid = r["物理病害编号"]
            if pid not in phy_status_all_struct and pid not in ("同源待核", "非病害剥离", "非本工程剔除", ""):
                phy_status_all_struct[pid] = (r["综合核定状态"], r["工程处置状态"], r["档案复查结论"])

        return {
            "station": sta_name,
            "raw_records": len(rows_st),
            "by_nature": dict(nat_cnt),
            "by_scope": dict(rng_cnt),
            "kg_this_dam_records": len(kg_this_dam),
            "real_defect_and_macro_records": len(real_defect_all),
            "hub_defect_and_macro_records": len(hub_defect_all),
            "hub_specific_records": len(hub_specific),
            "hub_macro_records": len(hub_macro),
            "hub_struct_records": len(hub_struct),
            "hub_struct_specific_records": len(hub_struct_spec),
            "hub_struct_macro_records": len(hub_struct_macro),
            "hub_instrument_records": len(hub_ins),
            "hub_instrument_specific_records": len(hub_ins_spec),
            "far_bank_records_all": len(far_bank_all),
            "far_bank_specific_records": len(far_bank_valid),
            "pending_homologous_records": [r["记录编号"] for r in pending_rows],
            "unique_phy_hub_specific_total": len(uniq_phy(hub_specific)),
            "unique_phy_hub_struct_specific": len(uniq_phy(hub_struct_spec)),
            "unique_phy_hub_struct_macro_only": len(set(uniq_phy(hub_struct_macro)) - set(uniq_phy(hub_struct_spec))),
            "unique_phy_hub_instrument": len(uniq_phy(hub_ins_spec)),
            "unique_phy_far_bank_specific": len(uniq_phy(far_bank_valid)),
            "unique_phy_mech_equip": len(uniq_phy([r for r in rows_st if r["记录性质"] == "金结设备"])),
            "struct_spec_status_dist": dict(Counter(v[0] for v in phy_status_spec.values())),
            "struct_spec_dual_status_dist": {f"{v[0]}|{v[1]}": c for v, c in Counter((x[1], x[2]) for x in phy_status_spec.values()).items()},
            "struct_all_incl_macro_status_dist": dict(Counter(v[0] for v in phy_status_all_struct.values())),
        }

    stats_by_station = {}
    for sta in ("光照", "普定", "善泥坡"):
        stats_by_station[sta] = summarize_station([r for r in audit_rows if r["电站"] == sta], sta)
    stats_all = summarize_station(audit_rows, "三座混凝土坝合计")

    # 光照 10 类子模式有效样本与独立物理病害组分布（含门禁 6 少数类检验）
    gz_hub_rows = [r for r in audit_rows if r["电站"] == "光照" and r["记录性质"] in ("有效病害", "宏观汇总") and r["工程范围标识"] == "枢纽主体与近坝区"]
    gz_submode_dist = {}
    for sub_name, cnt in Counter(r["核定结构子模式"] for r in gz_hub_rows).most_common():
        sub_rs = [r for r in gz_hub_rows if r["核定结构子模式"] == sub_name]
        spec_rs = [r for r in sub_rs if r["记录性质"] == "有效病害"]
        macro_rs = [r for r in sub_rs if r["记录性质"] == "宏观汇总"]
        gz_submode_dist[sub_name] = {
            "total_records": cnt,
            "specific_records": len(spec_rs),
            "macro_records": len(macro_rs),
            "unique_phy_all": len({r["物理病害编号"] for r in sub_rs}),
            "unique_phy_specific": len({r["物理病害编号"] for r in spec_rs}),
        }

    # 接缝细类统计
    joint_rows = [r for r in audit_rows if r["接缝细类"]]
    joint_subtype_dist = dict(Counter(r["接缝细类"] for r in joint_rows))

    # 表 04 测点三层对应统计
    c4_old = "当前预设观测层级"
    c4_new = "【人工核定层级(直接观测/相关观测/部位参考/剔除无关)】"
    t4_stats = {
        "total_rows": len(r4),
        "audited_tier_dist": dict(Counter(r[c4_new].strip() for r in r4)),
        "old_to_new_transitions": {f"{k[0]}->{k[1]}": v for k, v in Counter((r[c4_old].strip(), r[c4_new].strip()) for r in r4).items()},
    }

    summary = {
        "all_3dams": stats_all,
        "by_station": stats_by_station,
        "guangzhao_hub_submodes": gz_submode_dist,
        "joint_subtype_dist": joint_subtype_dist,
        "sensor_mapping_t4_stats": t4_stats,
        "alignment_238_meta": {k: v for k, v in align_payload.items() if k != "pairs"},
        "cp_human90_meta": {k: v for k, v in cp90_payload.items() if k != "pairs"},
    }
    OUT_STATS.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Saved full audit summary stats: {OUT_STATS}")
    print("\n=== KEY SUMMARY ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
