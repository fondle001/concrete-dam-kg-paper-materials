# -*- coding: utf-8 -*-
"""
第二章三座纯混凝土坝（光照、善泥坡、普定）跨期病害整合复算脚本（修订封版）：
1. 统一增补测点编号正则（完整保留 增/补/补埋 及其括号形式后缀）并加载 nodes_安全监测.csv 别名表；
2. 在全部 1739 对原始候选对及有效病害候选子集上执行三级初筛与大模型语义复判统计，
   分列同文档重述、跨文档已知不同年份、同年与缺年份对数；
3. 在经表 02 盲态重审的 68 对有效病害基准集上（单独剔除 22 对他坝文献与地震仿真预测）
   重算三键直并、仅初筛规则与完整方法的精确率、召回率与 F1 值，并输出初筛漏判明细；
4. 合并三项工程落地成果统计并写入 ch02_experiments_3dams_results.json。
"""
from __future__ import annotations

import csv
import json
import os
import re
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
ROOT = SCRIPT_DIR.parent.parent
NEO_DIR = ROOT / "知识图谱" / "第二章知识图谱Neo4j导出" / "csv"
sys.path.insert(0, str(SCRIPT_DIR))

import eval_ch02_experiments as ev
import run_ch02_crossperiod_llm_judge as llmj
from eval_ch02_3dams_cp_human90 import (
    EXCLUDED_NON_DEFECT_22,
    HUMAN_GOLD_VALID_68,
    load_audited_cp90,
    prf,
)

OUT_VERDICTS = DATA_DIR / "ch02_3dams_cp_llm_verdicts.json"
OUT_RESULTS = SCRIPT_DIR / "ch02_experiments_3dams_results.json"
AUDIT_342_CSV = DATA_DIR / "ch02_all342_physical_audit.csv"
AUDIT_STATS_JSON = DATA_DIR / "ch02_audit_summary_stats.json"


def _load_sensor_alias_map() -> dict[str, str]:
    alias_map: dict[str, str] = dict(ev.ALIAS_EXACT)
    sen_path = NEO_DIR / "nodes_安全监测.csv"
    if sen_path.exists():
        with open(sen_path, "r", encoding="utf-8-sig", newline="") as f:
            for r in csv.DictReader(f):
                std = (r.get("标准编号") or "").strip()
                al = (r.get("别名") or "").strip()
                if std and al:
                    for part in re.split(r"[;；,，、/\s]+", al):
                        p = part.strip()
                        if len(p) >= 3:
                            alias_map[p] = std
    return alias_map


_SENSOR_ALIAS_MAP = _load_sensor_alias_map()


def _side_conflict_strict(ta: str, tb: str) -> bool:
    """仅当双侧同时出现相反方位词时才判方位冲突（单侧缺失方位不判冲突）。"""
    la, ra = ("左岸" in ta or "坝左" in ta), ("右岸" in ta or "坝右" in ta)
    lb, rb = ("左岸" in tb or "坝左" in tb), ("右岸" in tb or "坝右" in tb)
    if (la and not ra) and (rb and not lb):
        return True
    if (ra and not la) and (lb and not rb):
        return True
    ua, da = ("上游" in ta), ("下游" in ta)
    ub, db = ("上游" in tb), ("下游" in tb)
    if (ua and not da) and (db and not ub):
        return True
    if (da and not ua) and (ub and not db):
        return True
    return False


def _blocks_strict(txt: str) -> set[str]:
    return set(re.findall(r"(?<!\d)(\d{1,2})\s*[#号]?\s*坝段", txt or ""))


def _elevs_strict(txt: str) -> list[float]:
    vals = []
    for m in re.findall(r"(?:EL\.?|高程)\s*(\d{3,4}(?:\.\d+)?)\s*m?", txt or ""):
        v = float(m)
        if 400.0 <= v <= 1500.0:
            vals.append(v)
    return vals


def _sensors_strict(txt: str) -> set[str]:
    """与 eval_ch02_experiments.py 统一的测点编号提取：先做别名标准化，完整保留 增/补/补埋 后缀。"""
    t = txt or ""
    # 按别名长度降序替换，防止短前缀先命中
    for k in sorted(_SENSOR_ALIAS_MAP.keys(), key=len, reverse=True):
        if k in t:
            t = t.replace(k, _SENSOR_ALIAS_MAP[k])
    t = re.sub(r"[（(](补埋|增|补)[）)]", r"\1", t)
    pat = (
        r"(?<![A-Za-z0-9])"
        r"(?:UPB\d+-\d+|PB\d+-\d+|Pm[LR]\d+-\d+|PD[A-Z]?\d*-\d+|PRD-\d+|PRBk[zc]-\d+|"
        r"PL\d+-\d+|LS\d+-\d+|J[A-Z]{1,2}\d*-\d+|K\d+-\d+|M\d+-\d+-\d+-\d+|SR-\d+|"
        r"TP\d+|WE[A-Za-z0-9\-]+|S\d+-\d+|T\d+-\d+|GB\d+-\d+|IP\d+)"
        r"(?:补埋|增|补)?"
        r"(?![A-Za-z0-9])"
    )
    return set(re.findall(pat, t))


def reclassify_tier(p: dict[str, Any]) -> str:
    ta = f"{p['name_a']} {p['excerpt_a']}"
    tb = f"{p['name_b']} {p['excerpt_b']}"
    ba, bb = _blocks_strict(ta), _blocks_strict(tb)
    ea, eb = _elevs_strict(ta), _elevs_strict(tb)
    sa, sb = _sensors_strict(ta), _sensors_strict(tb)
    blk_conf = bool(ba and bb and ba.isdisjoint(bb))
    min_ediff = min((abs(x - y) for x in ea for y in eb), default=None)
    elev_conf = bool(min_ediff is not None and min_ediff > 15.0)
    side_conf = _side_conflict_strict(ta, tb)
    sen_conf = bool(sa and sb and sa.isdisjoint(sb))
    shared_sen = bool(sa & sb)

    if blk_conf or elev_conf or side_conf or sen_conf:
        return "tier3_auto_reject"
    if (p["ex_jac"] >= 0.40 and (p["nm_jac"] >= 0.30 or p["sem_nm"] >= 0.30)) or (shared_sen and p["ex_jac"] >= 0.32):
        return "tier1_auto_merge"
    if shared_sen or p["ex_jac"] >= 0.25 or (p["sem_ctx"] >= 0.42 and p["ex_jac"] >= 0.17):
        return "tier2_review"
    return "tier3_auto_reject"


def _doc_year_breakdown(pair_list: list[dict[str, Any]], uid_to_audit: dict[str, dict[str, str]]) -> dict[str, int]:
    same_doc = 0
    cross_doc_diff_yr = 0
    cross_doc_same_yr = 0
    cross_doc_missing_yr = 0
    for p in pair_list:
        da = (p.get("doc_a") or "").strip()
        db = (p.get("doc_b") or "").strip()
        if da and db and da == db:
            same_doc += 1
            continue
        ya = (uid_to_audit.get(p["uid_a"], {}).get("报告年份") or "").strip()
        yb = (uid_to_audit.get(p["uid_b"], {}).get("报告年份") or "").strip()
        if ya and yb:
            if ya != yb:
                cross_doc_diff_yr += 1
            else:
                cross_doc_same_yr += 1
        else:
            cross_doc_missing_yr += 1
    return {
        "total": len(pair_list),
        "same_document": same_doc,
        "cross_document_total": len(pair_list) - same_doc,
        "cross_doc_distinct_year": cross_doc_diff_yr,
        "cross_doc_same_year": cross_doc_same_yr,
        "cross_doc_missing_year": cross_doc_missing_yr,
    }


def main() -> None:
    pack = json.loads((DATA_DIR / "ch02_3dams_clean_cp_pairs.json").read_text(encoding="utf-8"))
    pairs = pack["pairs"]
    sample_90 = pack["sample_100"]

    uid_to_audit: dict[str, dict[str, str]] = {}
    with open(AUDIT_342_CSV, "r", encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            uid_to_audit[r["图谱UID"].strip()] = r

    for p in pairs:
        p["tier_v2"] = reclassify_tier(p)
    pid_to_tier = {p["pair_id"]: p["tier_v2"] for p in pairs}
    for s in sample_90:
        s["tier_v2"] = pid_to_tier[s["pair_id"]]

    t_cnt = Counter(p["tier_v2"] for p in pairs)
    verdicts: dict[str, dict[str, Any]] = {}
    if OUT_VERDICTS.exists():
        verdicts = json.loads(OUT_VERDICTS.read_text(encoding="utf-8")).get("verdicts", {})

    to_judge = [p for p in pairs if p["tier_v2"] == "tier2_review" and p["pair_id"] not in verdicts]
    print(f"All 1739 pairs tier_v2: {dict(t_cnt)} | cached={len(verdicts)} | to_call_api={len(to_judge)}")

    if to_judge:
        llmj.load_local_env()
        base_url = os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
        api_key = os.environ["DEEPSEEK_API_KEY"]
        model = os.environ.get("DEEPSEEK_MODEL", "deepseek-flash")
        t0 = time.time()

        def _worker(p: dict[str, Any]):
            uc = (
                f"水电站：{p['station']}｜标准部位：{p['part']}｜病害类别：{p['category']}\n"
                f"记录 A（出处：{p['doc_a']}）：标题【{p['name_a']}】原文：{p['excerpt_a']}\n"
                f"记录 B（出处：{p['doc_b']}）：标题【{p['name_b']}】原文：{p['excerpt_b']}"
            )
            for attempt in range(4):
                try:
                    res = llmj.call_judge_api(base_url, api_key, model, uc)
                    args_str = res["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
                    return p["pair_id"], json.loads(args_str)
                except Exception as exc:
                    if attempt == 3:
                        return p["pair_id"], {"verdict": "uncertain_need_human", "confidence": 0.5, "reason": f"api_err:{exc}"}
                    time.sleep(1.5 * (attempt + 1))

        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = [ex.submit(_worker, p) for p in to_judge]
            for fut in as_completed(futs):
                pid, parsed = fut.result()
                verdicts[pid] = parsed
        print(f"Finished {len(to_judge)} LLM judgments in {round(time.time() - t0, 2)}s")
        OUT_VERDICTS.write_text(
            json.dumps({"model": model, "count": len(verdicts), "verdicts": verdicts}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    tau_llm = 0.70

    def _final_decision(p: dict[str, Any]) -> str:
        if p["tier_v2"] == "tier1_auto_merge":
            return "tier1_auto_merge"
        if p["tier_v2"] == "tier3_auto_reject":
            return "tier3_auto_reject"
        v = verdicts.get(p["pair_id"], {})
        conf = float(v.get("confidence", 0))
        if v.get("verdict") == "same_defect" and conf >= tau_llm:
            return "tier2_llm_merge"
        if v.get("verdict") == "distinct_defect" and conf >= tau_llm:
            return "tier2_llm_reject"
        return "tier2_manual_review"

    # 1. 在 68 对盲态重审有效基准集上评测
    valid_samples = [s for s in sample_90 if s["pair_id"] in HUMAN_GOLD_VALID_68]
    y_true = [HUMAN_GOLD_VALID_68[s["pair_id"]] for s in valid_samples]
    pred_naive = [1] * len(valid_samples)
    pred_tier1 = [1 if s["tier_v2"] == "tier1_auto_merge" else 0 for s in valid_samples]
    pred_llm = [
        1 if _final_decision(s) in ("tier1_auto_merge", "tier2_llm_merge") else 0
        for s in valid_samples
    ]

    tier_cross_tab: Counter = Counter()
    missed_pos_details: list[dict[str, Any]] = []
    fp_details: list[dict[str, Any]] = []
    for s, yt, yp in zip(valid_samples, y_true, pred_llm):
        dec = _final_decision(s)
        tier_cross_tab[(dec, yt)] += 1
        if yt == 1 and yp == 0:
            missed_pos_details.append({
                "pair_id": s["pair_id"],
                "station": s["station"],
                "decision": dec,
                "tier_v2": s["tier_v2"],
                "ex_jac": s["ex_jac"],
                "nm_jac": s["nm_jac"],
                "sem_ctx": s["sem_ctx"],
                "name_a": s["name_a"],
                "name_b": s["name_b"],
                "doc_a": s["doc_a"],
                "doc_b": s["doc_b"],
            })
        elif yt == 0 and yp == 1:
            fp_details.append({
                "pair_id": s["pair_id"],
                "station": s["station"],
                "decision": dec,
                "name_a": s["name_a"],
                "name_b": s["name_b"],
            })

    # 2. 全部 1739 对候选对与清洗后有效病害候选子集的总体统计
    def _pop_summary(plist: list[dict[str, Any]]) -> dict[str, Any]:
        dec_cnt = Counter(_final_decision(p) for p in plist)
        merged = [p for p in plist if _final_decision(p) in ("tier1_auto_merge", "tier2_llm_merge")]
        rejected = [p for p in plist if _final_decision(p) in ("tier3_auto_reject", "tier2_llm_reject")]
        manual = [p for p in plist if _final_decision(p) == "tier2_manual_review"]
        return {
            "total_pairs": len(plist),
            "decision_counts": dict(dec_cnt),
            "auto_merge": len(merged),
            "auto_reject": len(rejected),
            "manual_review": len(manual),
            "manual_review_pct": round(len(manual) / max(1, len(plist)) * 100.0, 2),
            "manual_reduction_pct": round((1 - len(manual) / max(1, len(plist))) * 100.0, 2),
            "all_pairs_doc_year": _doc_year_breakdown(plist, uid_to_audit),
            "auto_merged_doc_year": _doc_year_breakdown(merged, uid_to_audit),
        }

    # 仅保留两侧均为真实病害/宏观汇总记录（排除他坝文献、仿真预测、检查正常、金结设备）的子集
    valid_natures = {"有效病害", "宏观汇总"}
    pairs_valid_defects = [
        p for p in pairs
        if uid_to_audit.get(p["uid_a"], {}).get("记录性质") in valid_natures
        and uid_to_audit.get(p["uid_b"], {}).get("记录性质") in valid_natures
    ]

    audit_stats = json.loads(AUDIT_STATS_JSON.read_text(encoding="utf-8"))

    summary = {
        "benchmark_version": load_audited_cp90()["benchmark_version"],
        "total_pairs_3dams": len(pairs),
        "valid_defect_pairs_3dams": len(pairs_valid_defects),
        "multi_groups_3dams": pack["multi_groups"],
        "human_gold_raw_size": 90,
        "human_gold_excluded_non_defect": len(EXCLUDED_NON_DEFECT_22),
        "human_gold_valid_size": len(valid_samples),
        "human_gold_valid_pos": sum(y_true),
        "human_gold_valid_neg": len(y_true) - sum(y_true),
        "tier_v2_population": dict(t_cnt),
        "population_all_1739": _pop_summary(pairs),
        "population_valid_defects_only": _pop_summary(pairs_valid_defects),
        "eval_on_valid68": {
            "naive_3key": prf(y_true, pred_naive),
            "tier1_rules_only": prf(y_true, pred_tier1),
            "tier1_plus_llm_judge": prf(y_true, pred_llm),
            "decision_by_gold": {f"{k[0]}|gold={k[1]}": v for k, v in sorted(tier_cross_tab.items())},
            "missed_pos_details": missed_pos_details,
            "false_pos_details": fp_details,
        },
        "engineering_landing_summary": {
            "all_3dams_raw_records": audit_stats["all_3dams"]["raw_records"],
            "all_3dams_by_nature": audit_stats["all_3dams"]["by_nature"],
            "all_3dams_by_scope": audit_stats["all_3dams"]["by_scope"],
            "all_3dams_kg_this_dam": audit_stats["all_3dams"]["kg_this_dam_records"],
            "all_3dams_hub_struct_specific_records": audit_stats["all_3dams"]["hub_struct_specific_records"],
            "all_3dams_unique_phy_hub_struct": audit_stats["all_3dams"]["unique_phy_hub_struct_specific"],
            "all_3dams_unique_phy_hub_instrument": audit_stats["all_3dams"]["unique_phy_hub_instrument"],
            "all_3dams_unique_phy_far_bank": audit_stats["all_3dams"]["unique_phy_far_bank_specific"],
            "all_3dams_unique_phy_mech_equip": audit_stats["all_3dams"]["unique_phy_mech_equip"],
            "guangzhao_hub_struct_specific_phy": audit_stats["by_station"]["光照"]["unique_phy_hub_struct_specific"],
            "guangzhao_hub_struct_status_dist": audit_stats["by_station"]["光照"]["struct_spec_status_dist"],
            "guangzhao_hub_struct_dual_status_dist": audit_stats["by_station"]["光照"]["struct_spec_dual_status_dist"],
            "guangzhao_hub_struct_all_incl_macro_status_dist": audit_stats["by_station"]["光照"]["struct_all_incl_macro_status_dist"],
            "guangzhao_hub_instrument_phy": audit_stats["by_station"]["光照"]["unique_phy_hub_instrument"],
            "guangzhao_sensor_t4_stats": audit_stats["sensor_mapping_t4_stats"],
        },
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))

    if OUT_RESULTS.exists():
        res = json.loads(OUT_RESULTS.read_text(encoding="utf-8"))
        res["crossperiod_human_audited_3dams"] = summary
        # 保留旧键兼容（指向新口径摘要）
        res["crossperiod_human90_3dams"] = summary
        OUT_RESULTS.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
        print("Updated:", OUT_RESULTS)


if __name__ == "__main__":
    main()
