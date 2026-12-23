# -*- coding: utf-8 -*-
"""
生成《三座混凝土坝全量建图与补充核查清单》第 5、6 项当前可即刻交付的统计表、案例查询表与全流程人工复核工作量总表
（同时刷新第 4 项修复 PDF 换行空格后的自动关联对比表）。
"""
from __future__ import annotations

import csv
import importlib.util
import json
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(r"d:\2026-5-12大论文")
SCRIPTS_DIR = ROOT / "论文LaTeX" / "scripts"
DATA_DIR = SCRIPTS_DIR / "data"
KG_DIR = ROOT / "知识图谱" / "第二章知识图谱Neo4j导出" / "csv"
OUT_DIR = ROOT / "outputs" / "v3_supplement_check"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> None:
    # 1. Re-run Task 4 cleanly after fixing PDF whitespace in `一支 测缝计JLC-2`
    t14 = load_mod("t14", SCRIPTS_DIR / "run_v3_supplement_tasks_1_to_4.py")
    r4 = t14.run_task4_six_cracks_audit()
    sum_path = OUT_DIR / "00_已完成核查任务1至4汇总摘要.json"
    if sum_path.exists():
        all_out = json.loads(sum_path.read_text(encoding="utf-8"))
        all_out["task4"] = r4
        sum_path.write_text(json.dumps(all_out, ensure_ascii=False, indent=2), encoding="utf-8")

    # 2. Task 5a: Engineering Case Fig 6(a) — Guangzhao 3# block upstream vertical crack multi-period tracing
    audit_rows = list(csv.DictReader(open(DATA_DIR / "ch02_all342_physical_audit.csv", encoding="utf-8-sig")))
    nodes_def = {r["uid:ID"]: r for r in csv.DictReader(open(KG_DIR / "nodes_病害记录.csv", encoding="utf-8-sig"))}
    nodes_trt = {r["uid:ID"]: r for r in csv.DictReader(open(KG_DIR / "nodes_处置措施.csv", encoding="utf-8-sig"))}
    nodes_insp = {r["uid:ID"]: r for r in csv.DictReader(open(KG_DIR / "nodes_检查事件.csv", encoding="utf-8-sig"))}
    rels_trt = list(csv.DictReader(open(KG_DIR / "rels_采取措施.csv", encoding="utf-8-sig")))
    rels_rc = list(csv.DictReader(open(KG_DIR / "rels_后续复查.csv", encoding="utf-8-sig")))

    trt_by_def = defaultdict(list)
    for r in rels_trt:
        if r[":END_ID"] in nodes_trt:
            trt_by_def[r[":START_ID"]].append(nodes_trt[r[":END_ID"]])
    rc_by_src = defaultdict(list)
    for r in rels_rc:
        if r[":END_ID"] in nodes_insp:
            rc_by_src[r[":START_ID"]].append(nodes_insp[r[":END_ID"]])

    with open(OUT_DIR / "05a_图6a案例_光照3号坝段上游面裂缝历次检查与处置追溯查询表.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "病害组编号", "图谱节点UID", "记录编号", "时间节点/报告年份", "出处报告",
            "记载部位与高程", "记录类型", "关联处置措施节点", "关联后续复查节点",
            "同坝段邻近参考测点(非直测)", "原文摘录", "来源与人工核查标注"
        ])
        for ar in audit_rows:
            if ar.get("物理病害编号") == "PHY_3BLK_CRACK":
                uid = ar["图谱UID"]
                nd = nodes_def.get(uid, {})
                trts = "; ".join(f"{t['uid:ID']}({t.get('措施类型','')}:{t.get('实施状态','')},{t.get('实施时间','')})" for t in trt_by_def.get(uid, []))
                rcs = "; ".join(f"{i['uid:ID']}({i.get('检查结论','')},{i.get('检查时间','')})" for i in rc_by_src.get(uid, []))
                w.writerow([
                    "PHY_3BLK_CRACK", uid, ar["记录编号"],
                    nd.get("发现时间") or ar.get("发现时间") or ar.get("报告年份"),
                    ar["出处文档名"],
                    f"{ar['标准部位']}（{nd.get('高程记录') or '详见原文高程701~712m'}）",
                    ar["记录粒度"],
                    trts or "—",
                    rcs or "—",
                    "MON::光照::K3-1（布置于3#坝段690m岸坡基岩接触缝，始测2007-07，早于2015表面缝且跨界面，仅作邻近部位参考，禁建监测对象直测边）",
                    ar["原文摘录"],
                    "主记录GZ-BH-001含2016年复查节点INSP::光照::RECHECK_3BLK（人工审校补建复查边）；其余跨报告记录经跨期辨识归入同一物理病害组PHY_3BLK_CRACK"
                ])

    # 3. Task 5b: Engineering Case Fig 6(b) — Guangzhao 10# block two internal cracks direct vs adjacent sensors
    nodes_mon = [m for m in csv.DictReader(open(KG_DIR / "nodes_安全监测.csv", encoding="utf-8-sig")) if m["电站"] == "光照"]
    rels_loc = list(csv.DictReader(open(KG_DIR / "rels_布置于.csv", encoding="utf-8-sig")))
    mon_in_10 = {r[":START_ID"] for r in rels_loc if r[":END_ID"] == "STRUCT::光照::PART::10#坝段"}

    with open(OUT_DIR / "05b_图6b案例_光照10号坝段两条内部裂缝直接监测与邻近测点查询表.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "测点UID", "标准编号", "台账别名", "仪器类型", "台账安装位置", "附表或空间解析高程(m)",
            "埋设桩号", "图谱关联关系类型", "关联目标对象", "监测层级分类", "旧图(e018d5a)状态与新版补建说明"
        ])
        for m in sorted(nodes_mon, key=lambda x: x["标准编号"]):
            if m["uid:ID"] not in mon_in_10:
                continue
            std_c = m["标准编号"]
            inst = m.get("仪器类型", "")
            if std_c in {"JLA-1增", "JLA-2增", "JLA-3增"}:
                rel_tp = "监测对象（同时保留布置于10#坝段）"
                target = "10#坝段 555.00m 齿槽垫层内部缺陷缝（PHY_10_CUSHION_555）"
                tier = "直接监测（所跨缝面与高程555.00m完全一致）"
                note = "旧图已有JLA-3增；补齐seg_587与表5.7-1/附表4.5-3后程序自动检出JLA-1增、JLA-2增（无需人工硬塞）" if std_c != "JLA-3增" else "旧图已有且新版程序自动检出一致"
                elev = "555.00"
                stake = {"JLA-1增": "坝左0+002.67 坝纵0-002.58", "JLA-2增": "坝左0+009.00 坝纵0+002.52", "JLA-3增": "坝左0+013.04 坝纵0+007.90"}[std_c]
            elif std_c == "JLE-1增":
                rel_tp = "监测对象（同时保留布置于10#坝段）"
                target = "10#坝段 559.50m 基础垫层内部缺陷缝（独立建档 PHY_10_CUSHION_559_5）"
                tier = "直接监测（所跨缝面与高程559.50m完全一致，与555.00m缝独立区分）"
                note = "旧图未建559.50m缝节点故遗漏；补齐seg_587与表5.7-1/附表4.5-3后程序自动独立建缝并直连JLE-1增"
                elev = "559.50"
                stake = "坝左0+002.50 坝纵0+080.00"
            elif "测缝计" in inst or "裂缝计" in inst:
                rel_tp = "布置于（仅连STRUCT::光照::PART::10#坝段）"
                target = "10#坝段（实测10#/11#坝体横缝或上部结构缝，其中J10-10直测CLU_083横缝开度4.27mm）"
                tier = "同坝段邻近测缝计（物理量相同但所跨缝面/高程不同，非上述两条内部缺陷缝直测）"
                note = "仅按坝段+测缝计类型筛选会误连至上述两条内部裂缝；核对观测缝面与埋设高程后正确保留在[布置于]层级"
                elev = "563.0~643.0(横缝) / 557.0(JJ-2)"
                stake = "—"
            else:
                rel_tp = "布置于（仅连STRUCT::光照::PART::10#坝段）"
                target = "10#坝段（变形/渗流/温度等其他物理量测点）"
                tier = "同坝段其他物理量邻近测点"
                note = "按表1病害特征—监测物理量映射在第一步即过滤，不进入裂缝开合度直测候选"
                elev = "—"
                stake = "—"
            w.writerow([m["uid:ID"], std_c, m.get("别名", ""), inst, m.get("安装位置", ""), elev, stake, rel_tp, target, tier, note])

    # 4. Task 5c: Graph statistics strictly mapped to Fig 2 (8 entity types, 9 relation types) + defect record stratification
    node_files = {p.stem.replace("nodes_", ""): list(csv.DictReader(open(p, encoding="utf-8-sig"))) for p in sorted(KG_DIR.glob("nodes_*.csv"))}
    rel_files = {p.stem.replace("rels_", ""): list(csv.DictReader(open(p, encoding="utf-8-sig"))) for p in sorted(KG_DIR.glob("rels_*.csv"))}

    uid_station = {}
    for lbl, rows in node_files.items():
        for r in rows:
            uid_station[r["uid:ID"]] = r.get("电站", "领域公共概念")

    with open(OUT_DIR / "05c_现有图谱按电站及图2八类实体九类关系分类统计表.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["统计维度", "图2对应类别", "CSV存储表名", "光照", "善泥坡", "普定", "公共本体层", "合计", "口径说明"])
        fig2_node_map = [
            ("8类核心实体", "1. 水电站", ["水电站"], "3座混凝土坝根节点"),
            ("8类核心实体", "2. 工程结构", ["工程结构"], "含5大结构分区+各坝细部构件"),
            ("8类核心实体", "3. 安全监测(测点)", ["安全监测"], "流域监测平台去重后标准测点(1014个)"),
            ("8类核心实体", "4. 检查事件", ["检查事件"], "现场排查、未见异常记录与跟踪复查事件"),
            ("8类核心实体", "5. 病害记录", ["病害记录"], "全库342条候选记录（细分有效病害、归并后实际物理病害及非病害单列见下表）"),
            ("8类核心实体", "6. 处置措施", ["处置措施"], "区分已完成实施与建议待实施"),
            ("8类核心实体", "7. 运行工况", ["运行工况"], "6类典型运行荷载工况公共节点"),
            ("8类核心实体", "8. 典型破坏模式体系", ["典型破坏模式", "破坏子模式"], "图2合并为1类本体概念；Neo4j分存4个顶层模式+10个破坏子模式共14节点"),
            ("溯源元数据节点", "（附）出处文档节点", ["出处文档"], "原稿1834总节点未计入或单列统计；Neo4j另存47个挂载实体的出处文档节点"),
        ]
        for dim, fig2_cls, tbls, note in fig2_node_map:
            c_st = Counter()
            tot = 0
            for tb in tbls:
                for r in node_files.get(tb, []):
                    st = r.get("电站") or "公共"
                    c_st[st] += 1
                    tot += 1
            w.writerow([dim, fig2_cls, "+".join(f"nodes_{t}.csv" for t in tbls), c_st["光照"], c_st["善泥坡"], c_st["普定"], c_st["公共"], tot, note])

        fig2_rel_map = [
            ("9类核心关系", "1. 包含部位", ["包含部位"], "水电站->结构分区->细部构件"),
            ("9类核心关系", "2. 布置于", ["布置于"], "测点->所在工程结构（台账安装部位）"),
            ("9类核心关系", "3. 检查部位", ["检查部位"], "检查事件->受检工程结构"),
            ("9类核心关系", "4. 发生病害", ["发生病害"], "工程结构->病害记录"),
            ("9类核心关系", "5. 监测对象", ["监测对象"], "测点->直接反映变化的病害记录（补齐6缝后光照新增7条在册直测边）"),
            ("9类核心关系", "6. 采取措施", ["采取措施"], "病害记录->处置措施"),
            ("9类核心关系", "7. 后续复查", ["后续复查"], "病害记录/处置措施->后续复查检查事件"),
            ("9类核心关系", "8. 所处工况", ["所处工况"], "病害记录->运行工况"),
            ("9类核心关系", "9. 破坏模式层级与演化", ["属于主体模式", "潜在演化"], "子模式->主体模式(10条) + 子模式间潜在演化(6条)"),
            ("溯源元数据关系", "（附）出自文档", ["出自文档"], "病害/检查/处置节点->出处文档溯源边"),
        ]
        for dim, fig2_cls, tbls, note in fig2_rel_map:
            c_st = Counter()
            tot = 0
            for tb in tbls:
                for r in rel_files.get(tb, []):
                    st = uid_station.get(r[":START_ID"], "公共")
                    if st == "领域公共概念":
                        st = uid_station.get(r[":END_ID"], "公共")
                    if st == "领域公共概念":
                        st = "公共"
                    c_st[st] += 1
                    tot += 1
            w.writerow([dim, fig2_cls, "+".join(f"rels_{t}.csv" for t in tbls), c_st["光照"], c_st["善泥坡"], c_st["普定"], c_st["公共"], tot, note])

    # Defect stratification summary (342 candidate records -> valid defects vs unique physical defects vs non-defect single-listed)
    # Using updated group IDs (FL-0134 -> PD-CRACK-4, RPT_189 -> PHY_ANC_SPILL_MACRO)
    upd_342 = list(csv.DictReader(open(OUT_DIR / "03b_342条病害记录新旧分组编号对照表_含两对分歧修订.csv", encoding="utf-8-sig")))
    audit_by_rid = {r["记录编号"]: r for r in audit_rows}
    with open(OUT_DIR / "05d_病害记录分层统计_候选记录与有效病害及归并后实际病害数.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["水电站", "候选病害记录总数", "具体有效病害记录数", "宏观汇总记录数", "金结机电设备记录数",
                    "其中疑似异常记录数(单列)", "单列:检查正常记录数", "单列:仿真预测记录数", "剔除:他坝文献记录数",
                    "归并后实际具体物理病害数(枢纽主体结构+仪器+远岸)", "其中枢纽主体结构独立物理病害数", "说明"])
        for st in ["光照", "善泥坡", "普定", "合计"]:
            sub = [r for r in upd_342 if (st == "合计" or r["电站"] == st)]
            n_tot = len(sub)
            n_eff = sum(1 for r in sub if r["本次核定记录性质"] == "有效病害")
            n_mac = sum(1 for r in sub if r["本次核定记录性质"] == "宏观汇总")
            n_me = sum(1 for r in sub if r["本次核定记录性质"] == "金结设备")
            n_norm = sum(1 for r in sub if r["本次核定记录性质"] == "检查正常")
            n_sim = sum(1 for r in sub if r["本次核定记录性质"] == "仿真预测")
            n_oth = sum(1 for r in sub if r["本次核定记录性质"] == "他坝文献")
            n_susp = sum(1 for r in sub if audit_by_rid[r["记录编号"]].get("证据类别") == "疑似异常" and r["本次核定记录性质"] == "有效病害")
            phy_all_valid = {
                (r["电站"], r["本次核定后最终物理病害编号"])
                for r in sub
                if r["本次核定记录性质"] == "有效病害" and r["本次核定记录粒度"] == "具体病害记录"
                and r["本次核定后最终物理病害编号"] not in {"", "非病害剥离", "非本工程剔除"}
            }
            phy_hub_struct = {
                (r["电站"], r["本次核定后最终物理病害编号"])
                for r in sub
                if r["本次核定记录性质"] == "有效病害" and r["本次核定记录粒度"] == "具体病害记录"
                and audit_by_rid[r["记录编号"]].get("工程范围标识") == "枢纽主体与近坝区"
                and audit_by_rid[r["记录编号"]].get("核定结构子模式") != "仪器基准跳变与数据质量异常"
            }
            note = "光照补齐6条内部裂缝中缺失的4条在册缝节点后，枢纽主体结构独立物理病害将由59处增至63处（另12# 554.66m报废JLC-2缝单列）" if st in {"光照", "合计"} else "按修订FL-0134->PD-CRACK-4后统计"
            w.writerow([st, n_tot, n_eff, n_mac, n_me, n_susp, n_norm, n_sim, n_oth, len(phy_all_valid), len(phy_hub_struct), note])

    # 5. Task 6: Complete Human Review Workload Accounting Table across all pipeline stages
    align_sum = json.loads((OUT_DIR / "02b_建图实体对齐方法使用统计.json").read_text(encoding="utf-8"))
    ch_cnt = align_sum["by_channel"]
    tot_align = align_sum["total_unique_mentions_audited"]
    auto_direct_align = (
        ch_cnt.get("台账标准编号直接匹配", 0)
        + ch_cnt.get("编号后缀规范化后精确匹配台账", 0)
        + ch_cnt.get("标准构件名称精确匹配", 0)
        + ch_cnt.get("工程编号与同义词规范化后直接匹配", 0)
    )
    auto_sim_align = ch_cnt.get("综合相似度双通道对齐(δ=1且S>=0.28)", 0)
    auto_blocked_or_cat = (
        ch_cnt.get("显式测点编号不在现行平台台账（δ2编号约束拦截防误配）", 0)
        + ch_cnt.get("工程约束因子δ=0拦截高相似冲突项（保留独立细部部位）", 0)
        + ch_cnt.get("通用仪器类别词（不直接对齐单支测点，转属性或类型过滤）", 0)
        + ch_cnt.get("低于阈值τ=0.28（按结构分区挂载新建细部构件）", 0)
    )

    with open(OUT_DIR / "06_各环节自动处理与人工复核工作量统计总表.csv", "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "流程环节", "统计对象单位", "输入处理总数", "程序自动通过/采纳数", "程序自动拦截/剔除/分流数",
            "转入人工复核数", "人工实际修改或补录数", "口径与核查依据说明"
        ])
        w.writerows([
            [
                "1. 建图报告与段落筛选", "来源文件名 / 文本段落", "82 份文件（384 段）",
                "63 份文件（325 段有效技术语料；进一步合并多稿后为 47 份独立报告）",
                "自动剔除 17 份行政防汛/导则/他站文件（57 段）+ 2 份跨站误挂文件（2 段）",
                "19 份多稿或边界文件核对",
                "合并 13 份同报告多版本、标记 3 份评分/空白草稿；另从索引补齐 13 段裂缝布置前文与附表",
                "见 01a/01b/01c 核查表"
            ],
            [
                "2a. 知识抽取规则校验（现有384段四层日志）", "建图段落 / 抽取候选对象", "384 段（共自动机械修复 5929 次）",
                "195 段零报错直接通过；189 段保留合规对象入库",
                "自动隔离剔除 876 个违规及级联依赖对象（字符区间不符/端点越界/缺实施证据等）",
                "0 个被隔离对象逐项人工改写（人工审校在入库后342条病害记录层统一开展）",
                "待新版两阶段方法重跑 384 段后同步更新本行自动与人工差异数",
                "见 ch02_full_source_fourlayer.jsonl"
            ],
            [
                "2b. 入库病害记录人工审校（全库342条记录）", "候选病害记录", "342 条",
                "257 条确认为本坝具体有效病害 + 43 条宏观汇总 + 13 条金结设备",
                "—",
                "342 条全量人工建档核查（其中光照198条与310段语料逐条比对）",
                "剥离非病害/非本坝记录 29 条（他坝文献12、检查正常9、仿真预测8）",
                "见 01d 与 03b 核查表"
            ],
            [
                "3. 工程实体对齐（冻结参数 α=0.55, τ=0.28）", "去重实体提及（结构+测点）", f"{tot_align} 项",
                f"直接编号/规范名精确匹配 {auto_direct_align} 项 + 双通道综合相似度(δ=1,S>=0.28)对齐 {auto_sim_align} 项（共 {auto_direct_align + auto_sim_align} 项）",
                f"δ=0编号高程方位冲突自动拦截与未达阈值分区挂载共 {auto_blocked_or_cat} 项（其中拦截不在册测点编码40项、高相似冲突构件24项）",
                "64 项（40项不在册测点编码 + 24项高相似冲突构件复核确认）",
                "0 项误配需推翻（缺失现台账历史报废测点如 JLC-2 单列建档）",
                "见 02b 明细表与统计 JSON"
            ],
            [
                "4a. 跨期病害成对辨识（全库候选对）", "同电站同部位同类候选对", "1739 对（有效病害间 1208 对）",
                "自动归并 224 对（初筛规则63对 + 大模型高置信161对）",
                "自动排除 1486 对（初筛排除1443对 + 大模型高置信排除43对）",
                "29 对（占比 1.67%，有效病害间 19 对）",
                "29 对待复核中人工确认归并 5 对、确认排除 24 对（含他坝文献10对及FL-0134改归4#缝1对）",
                "见 06_专项核查明细导出/02 与本次 03a/03b"
            ],
            [
                "4b. 跨期连通分组冲突消解", "自动连通候选病害组", "40 个连通组（涉及 157 条记录）",
                "27 个无内部冲突连通组直接成组（63 条记录）",
                "程序自动检出内部传递冲突组 13 个（涉及 94 条记录、262 对内部配对）",
                "13 个冲突候选组（94 条记录）转人工逐组核对原报告",
                "人工拆离宏观汇总与单点记录、拆分同部位异缝（含本次订正 FL-0134->PD-CRACK-4、RPT_189->PHY_ANC_SPILL_MACRO 共 2 条分歧记录）",
                "见 03b 新旧分组编号对照表"
            ],
            [
                "5a. 光照6条内部裂缝×9#~12#坝段全部测缝计关联核查", "同坝段裂缝—测缝计候选对（在册46对+报告记载缺失台账2对）", "48 对（在册同坝段候选46对 + JLC-2同坝段候选2对）",
                "程序自动建立在册直测关联 8 对（100% 正确，0 错连）",
                "程序自动排除同坝段横缝/岸坡接触缝/异高程缝干扰 39 对（在册38对+JLC-2异缝1对）+ 自动单列提示缺失现台账仪器 1 对（JLC-2对应554.66m缝）",
                "2 项重点人工核实（损坏停测测点 JLC-1增 可用时段核实 + 缺失现台账 JLC-2 历史台账溯源）",
                "0 条错误边需删改；人工补充标注 JLC-1增 可用测值期(2006~2022共504条)并将 JLC-2(2012损坏/2017报废)单列保留报告记载",
                "见 04a/04b/04c 三张裂缝测点核查表"
            ],
            [
                "5b. 光照全坝诊断单元—测点三层观测核实（第三章衔接底表）", "部位-子模式-测点候选映射", "386 条",
                "自动维持核定层级 292 条（直接观测61 + 相关观测179 + 部位参考52）",
                "—",
                "386 条按优先级 P0/P1/P2 分级人工复核台账与布置图",
                "人工降级修正 94 条（1 条直接观测->相关观测，93 条跨高程或下游排测点由相关观测->部位参考）",
                "见 04_光照病害与测点三层观测对应核实表.csv"
            ],
        ])

    print("Tasks 5 & 6 ready tables generated cleanly!")


if __name__ == "__main__":
    main()
