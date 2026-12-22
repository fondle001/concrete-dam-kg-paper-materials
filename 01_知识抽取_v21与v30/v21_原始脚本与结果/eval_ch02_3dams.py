# -*- coding: utf-8 -*-
"""
第二章三座纯混凝土坝（光照、善泥坡、普定）全流程实验重算脚本（修订封版）：
1. 语料要素统计；
2. 仲裁前双人独立标注一致性（30 段全样本与 20 段三坝子集）；
3. 59 段与 20 段盲测实体关系抽取及单列“未识别/漏抽”的状态识别评测；
4. 基于静态冻结 238 对基准集（ch02_alignment_benchmark_238_frozen.json）的多源工程实体对齐评测
   （含“名称规范化且无编号空间冲突”严格规则对照、负例分渠道拦截拆解、误判明细及 UPB1-8/UPB1-8增 实例重算）；
5. 终审边抽检与图数据库查询延迟基准。
输出：scripts/ch02_experiments_3dams_results.json
"""
from __future__ import annotations

import csv
import json
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import numpy as np

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
PKG_DIR = DATA_DIR / "human_gold_annotation"
sys.path.insert(0, str(SCRIPT_DIR))

import compute_human_iaa_and_build_gold as iaa
import eval_ch02_experiments as ev

THREE = {"光照", "善泥坡", "普定"}
THREE_PLUS = {"光照", "善泥坡", "普定", "未分类"}
THREE_SIDS = (1400, 1784, 1148)

NEO4J_CSV_DIR = ev.NEO4J_CSV_DIR
NEO4J_SUMMARY = ev.NEO4J_SUMMARY
OUT_JSON = SCRIPT_DIR / "ch02_experiments_3dams_results.json"
FROZEN_ALIGN_JSON = DATA_DIR / "ch02_alignment_benchmark_238_frozen.json"


def run_corpus_stats_3dams() -> dict[str, Any]:
    con = sqlite3.connect(ev.IDX_DB)
    rows = con.execute(
        "SELECT station, source_doc, text_excerpt FROM segments WHERE station IN ('光照','善泥坡','普定','未分类')"
    ).fetchall()
    con.close()

    doc_set = set()
    ext_cnt = Counter()
    raw_seg_cnt = len(rows)
    seen_hash = set()
    valid_segs = []
    bad_noise_cnt = 0

    for st, doc, txt in rows:
        if doc not in doc_set:
            doc_set.add(doc)
            ext_cnt[Path(doc).suffix.lower()] += 1
        t = (txt or "").strip()
        if len(t) < 10:
            bad_noise_cnt += 1
            continue
        norm_t = re.sub(r"\s+", "", t)
        if not norm_t:
            bad_noise_cnt += 1
            continue
        digit_ratio = sum(ch.isdigit() or ch in ".-+/%" for ch in norm_t) / max(1, len(norm_t))
        if digit_ratio > 0.72 and len(norm_t) < 60:
            bad_noise_cnt += 1
            continue
        h = (st, norm_t[:120])
        if h in seen_hash:
            continue
        seen_hash.add(h)
        valid_segs.append((st, doc, norm_t))

    struct_kws = ("坝体", "坝段", "坝基", "建基面", "齿槽", "垫层", "廊道", "平洞", "隧洞", "帷幕", "排水孔", "防渗", "坝肩", "岸坡", "边坡", "拱坝", "拱座", "表孔", "底孔", "闸墩", "溢洪道", "横缝", "诱导缝", "止水", "堵头")
    cond_mon_kws = ("库水位", "蓄水", "泄洪", "汛期", "暴雨", "洪水", "扬压力", "渗压", "渗流量", "量水堰", "测缝计", "裂缝计", "垂线", "静力水准", "多点位移", "应变计", "锚索测力计", "温度计", "测压管", "测点")
    defect_kws = ("裂缝", "开裂", "渗水", "渗漏", "漏水", "扬压力偏高", "渗压偏高", "析钙", "钙化", "淤堵", "变形", "沉降", "位移", "错动", "滑坡", "冲刷", "淘蚀", "破损", "剥蚀", "露筋", "锚固力", "损失", "松弛", "失效", "损坏", "故障", "跳变", "异常")

    st_counts: dict[str, Counter] = defaultdict(Counter)
    for st, doc, t in valid_segs:
        label_st = "流域综合资料" if st == "未分类" else st
        if any(k in t for k in struct_kws):
            st_counts[label_st]["struct"] += 1
        if any(k in t for k in cond_mon_kws):
            st_counts[label_st]["cond_mon"] += 1
        if any(k in t for k in defect_kws):
            st_counts[label_st]["defect"] += 1

    return {
        "unique_docs_3dams": len(doc_set),
        "images": sum(ext_cnt[e] for e in (".jpg", ".jpeg", ".tif", ".tiff", ".png", ".bmp")),
        "sheets": sum(ext_cnt[e] for e in (".xls", ".xlsx")),
        "cad": ext_cnt[".dwg"],
        "text_reports": sum(ext_cnt[e] for e in (".pdf", ".doc", ".docx")),
        "raw_segments": raw_seg_cnt,
        "noise_filtered": bad_noise_cnt,
        "valid_dedup_segments": len(valid_segs),
        "element_stats_by_station": {k: dict(v) for k, v in st_counts.items()},
        "element_totals": {
            "struct": sum(v["struct"] for v in st_counts.values()),
            "cond_mon": sum(v["cond_mon"] for v in st_counts.values()),
            "defect": sum(v["defect"] for v in st_counts.values()),
        },
    }


def run_pre_arbitration_iaa() -> dict[str, Any]:
    """严格采用仲裁前作者初审冻结版与第二标注人独立盲标表计算双人一致性。"""
    raw_by_sid = {
        json.loads(ln)["sample_id"]: json.loads(ln)
        for ln in (DATA_DIR / "ch02_benchmark_100_raw.jsonl").read_text(encoding="utf-8").splitlines()
        if ln.strip()
    }
    with open(PKG_DIR / "01_作者100段独立初审冻结版_AnnotatorA_Raw.csv", "r", encoding="utf-8-sig", newline="") as f:
        ann_a = {r["sample_id"]: r for r in csv.DictReader(f)}
    with open(PKG_DIR / "02_第二标注人30段独立盲标表_AnnotatorB_Blind30.csv", "r", encoding="utf-8-sig", newline="") as f:
        ann_b = {r["sample_id"]: r for r in csv.DictReader(f)}

    sids_30 = sorted(sid for sid in ann_b if (ann_b[sid].get("盲标B_文本可用(填1或0)") or "").strip())
    sids_20 = [sid for sid in sids_30 if raw_by_sid[sid].get("station") in THREE_PLUS]

    def _calc(sids: list[str]) -> dict[str, Any]:
        warns: list[str] = []
        u1, u2, p1, p2, t1, t2 = [], [], [], [], [], []
        ea_cnt = eb_cnt = e_ex = e_bp = 0
        ra_cnt = rb_cnt = r_ex = r_bp = 0
        for sid in sids:
            src = raw_by_sid[sid]["source_text"]
            ra, rb = ann_a[sid], ann_b[sid]
            u1.append(iaa.parse_usable(ra.get("核定A_文本可用(填1或0)")))
            u2.append(iaa.parse_usable(rb.get("盲标B_文本可用(填1或0)")))
            p1.append(iaa.parse_polarity(ra.get("核定A_安全极性(填1/2/3/4)")))
            p2.append(iaa.parse_polarity(rb.get("盲标B_安全极性(填1/2/3/4)")))
            t1.append(iaa.parse_treatment(ra.get("核定A_处置状态(填1/2/0)")))
            t2.append(iaa.parse_treatment(rb.get("盲标B_处置状态(填1/2/0)")))
            ea = {(e["norm_text"], e["entity_type"]) for e in iaa.parse_entities(ra.get("核定A_实体清单(简码)"), src, sid, warns)}
            eb = {(e["norm_text"], e["entity_type"]) for e in iaa.parse_entities(rb.get("盲标B_实体清单(原文(简码);分号分隔)"), src, sid, warns)}
            ea_cnt += len(ea); eb_cnt += len(eb)
            e_ex += len(ea & eb)
            e_bp += iaa._bipartite_entity_tp(ea, eb)
            rla = {(r["relation_type"], r["source_key"], r["target_key"]) for r in iaa.parse_relations(ra.get("核定A_显式关系清单"), sid, warns)}
            rlb = {(r["relation_type"], r["source_key"], r["target_key"]) for r in iaa.parse_relations(rb.get("盲标B_显式关系清单(按指南填写)"), sid, warns)}
            ra_cnt += len(rla); rb_cnt += len(rlb)
            r_ex += len(rla & rlb)
            r_bp += iaa._bipartite_relation_tp(rla, rlb)
        return {
            "n": len(sids),
            "usable_2cls": iaa.cohen_kappa_detail(u1, u2),
            "polarity_4cls": iaa.cohen_kappa_detail(p1, p2),
            "treatment_3cls": iaa.cohen_kappa_detail(t1, t2),
            "entity_pairwise": {
                "count_A": ea_cnt,
                "count_B": eb_cnt,
                "exact_overlap": e_ex,
                "exact_f1_pct": round(2 * e_ex / max(1, ea_cnt + eb_cnt) * 100.0, 2),
                "bipartite_overlap": e_bp,
                "bipartite_f1_pct": round(2 * e_bp / max(1, ea_cnt + eb_cnt) * 100.0, 2),
            },
            "relation_pairwise": {
                "count_A": ra_cnt,
                "count_B": rb_cnt,
                "exact_overlap": r_ex,
                "exact_f1_pct": round(2 * r_ex / max(1, ra_cnt + rb_cnt) * 100.0, 2),
                "bipartite_overlap": r_bp,
                "bipartite_f1_pct": round(2 * r_bp / max(1, ra_cnt + rb_cnt) * 100.0, 2),
            },
        }

    return {
        "annotator_A_file": "01_作者100段独立初审冻结版_AnnotatorA_Raw.csv",
        "annotator_B_file": "02_第二标注人30段独立盲标表_AnnotatorB_Blind30.csv",
        "all_30_overlap": _calc(sids_30),
        "concrete_3dams_20_overlap": _calc(sids_20),
    }


def run_extraction_eval_3dams() -> dict[str, Any]:
    gold_path = DATA_DIR / "ch02_extraction_gold_100_v21.json"
    ds_four_path = DATA_DIR / "ch02_deepseek_100_fourlayer_v21.jsonl"
    ds_blind_path = DATA_DIR / "ch02_deepseek_100_fourlayer_blind30_fs3.jsonl"

    gold_all = json.loads(gold_path.read_text(encoding="utf-8"))["samples"]
    gold_59 = [s for s in gold_all if s.get("station") in THREE_PLUS]
    sids_59 = {s["sample_id"] for s in gold_59}
    sids_b20 = {s["sample_id"] for s in gold_59 if s.get("is_blind30")}

    res_59 = ev.run_exp1_extraction_gold_eval(
        fourlayer_jsonl=ds_four_path,
        unified_v21=True,
        gold_json=gold_path,
        subset_sids=sids_59,
    )
    res_b20 = ev.run_exp1_extraction_gold_eval(
        fourlayer_jsonl=ds_blind_path if ds_blind_path.exists() else ds_four_path,
        unified_v21=True,
        gold_json=gold_path,
        subset_sids=sids_b20,
    )
    return {
        "sample_count": len(sids_59),
        "station_dist": dict(Counter(s.get("station") for s in gold_59)),
        "blind_subset_count": len(sids_b20),
        "eval_59": res_59,
        "eval_blind20": res_b20,
    }


def _constraint_reason(sta1: str, t1: str, sta2: str, t2: str) -> str:
    if sta1 != sta2:
        return "station_conflict"
    c1 = ev.extract_constraints(sta1, t1)
    c2 = ev.extract_constraints(sta2, t2)
    if c1["sec_nums"] and c2["sec_nums"] and c1["sec_nums"] != c2["sec_nums"]:
        return "section_num_conflict"
    if c1["elevs"] and c2["elevs"] and c1["elevs"] != c2["elevs"]:
        return "elev_conflict"
    if c1["sensor_codes"] and c2["sensor_codes"] and c1["sensor_codes"] != c2["sensor_codes"]:
        return "sensor_code_conflict"
    if c1["all_nums"] and c2["all_nums"] and set(c1["all_nums"]) != set(c2["all_nums"]):
        return "other_num_conflict"
    d1, d2 = c1["sides"], c2["sides"]
    if ("左" in d1 and "右" in d2) or ("右" in d1 and "左" in d2) or ("上游" in d1 and "下游" in d2) or ("下游" in d1 and "上游" in d2) or ("进口" in d1 and "出口" in d2) or ("出口" in d1 and "进口" in d2):
        return "direction_conflict"
    return "pass"


def run_alignment_eval_3dams() -> dict[str, Any]:
    """在人工核定并静态冻结的 238 对三坝基准集上统一重算全部对照方法（含严格规则对照与实例相似度）。"""
    frozen = json.loads(FROZEN_ALIGN_JSON.read_text(encoding="utf-8"))
    pairs = frozen["pairs"]
    val_3 = [p for p in pairs if p["split"] == "验证"]
    test_3 = [p for p in pairs if p["split"] == "测试"]

    # 额外将 2.5.2 节示例文本并入编码查询集（不进入白化协方差背景统计）
    case_pairs = [
        ("case_block_alias", "光照", "12号坝段", "光照", "12#坝段"),
        ("case_block_curtain", "光照", "12号坝段防渗帷幕", "光照", "12#坝段防渗帷幕"),
        ("case_sensor_supp", "光照", "12#坝段 UPB1-8", "光照", "12#坝段 UPB1-8增"),
        ("case_sensor_supp_bare", "光照", "UPB1-8", "光照", "UPB1-8增"),
    ]

    raw_texts = [p["raw_text_a"] for p in pairs] + [p["raw_text_b"] for p in pairs]
    norm_texts = [ev.normalize_text(t) for t in raw_texts]

    # TF-IDF 仅由 238 对基准集文本构造（与原协议一致）
    cos_lex_raw = ev.build_char_12gram_tfidf(raw_texts)
    cos_lex_norm = ev.build_char_12gram_tfidf(norm_texts)

    # RoBERTa 白化由修复后的全库无监督领域词库估计（含 nodes_安全监测.csv 的“安装位置”）
    bg_corpus = ev._load_background_whitening_corpus()
    extra_case_texts = []
    for _, _, a1, _, a2 in case_pairs:
        extra_case_texts.extend([a1, a2, ev.normalize_text(a1), ev.normalize_text(a2)])
    emb_map = ev.build_roberta_encoder(raw_texts + norm_texts + extra_case_texts, whiten_dim=256)

    def sem_cos(a: str, b: str) -> float:
        return float(max(0.0, np.dot(emb_map[a], emb_map[b])))

    def get_scores(dataset: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows = []
        for p in dataset:
            s1, a1, s2, a2 = p["station_a"], p["raw_text_a"], p["station_b"], p["raw_text_b"]
            nt1, nt2 = ev.normalize_text(a1), ev.normalize_text(a2)
            reason = _constraint_reason(s1, a1, s2, a2)
            rows.append({
                "pair_id": p["pair_id"],
                "label": int(p["label"]),
                "stratum": p["stratum"],
                "s1": s1, "t1": a1, "s2": s2, "t2": a2,
                "nt1": nt1, "nt2": nt2,
                "lex_raw": cos_lex_raw(a1, a2),
                "sem_raw": sem_cos(a1, a2),
                "lex_norm": cos_lex_norm(nt1, nt2),
                "sem_norm": sem_cos(nt1, nt2),
                "delta": ev.constraint_indicator(s1, a1, s2, a2),
                "constraint_reason": reason,
            })
        return rows

    val_scores = get_scores(val_3)
    test_scores = get_scores(test_3)
    y_test = [r["label"] for r in test_scores]
    cross_idx = [
        i for i, r in enumerate(test_scores)
        if "跨源" in str(r["stratum"]) or "cross" in str(r["stratum"]).lower() or "real" in str(r["stratum"]).lower()
    ]

    taus = [round(0.10 + 0.02 * i, 2) for i in range(44)]
    alphas = [round(0.05 * i, 2) for i in range(21)]

    def _eval_pred(scores: list[dict[str, Any]], yp: list[int], is_test: bool) -> dict[str, Any]:
        m = ev._compute_cls_metrics([r["label"] for r in scores], yp)
        if cross_idx and is_test:
            yc = [y_test[i] for i in cross_idx]
            ypc = [yp[i] for i in cross_idx]
            mc = ev._compute_cls_metrics(yc, ypc)
            m["cross_f1"] = mc["f1"]
        return m

    def eval_rule_exact(name: str) -> dict[str, Any]:
        yp_val = [1 if (r["delta"] == 1 and r["nt1"] == r["nt2"]) else 0 for r in val_scores]
        yp_test = [1 if (r["delta"] == 1 and r["nt1"] == r["nt2"]) else 0 for r in test_scores]
        mv = _eval_pred(val_scores, yp_val, False)
        mt = _eval_pred(test_scores, yp_test, True)
        return {"method": name, "alpha": None, "tau": None, "val_f1": mv["f1"], **mt}

    def tune_1d(name: str, fn) -> dict[str, Any]:
        best = None
        for tau in taus:
            yp_v = [1 if fn(r) >= tau else 0 for r in val_scores]
            m = _eval_pred(val_scores, yp_v, False)
            key = (m["f1"], m["precision"], tau)
            if best is None or key > best[0]:
                best = (key, tau, m["f1"])
        tau_star = best[1]
        yp_t = [1 if fn(r) >= tau_star else 0 for r in test_scores]
        mt = _eval_pred(test_scores, yp_t, True)
        return {"method": name, "tau": tau_star, "alpha": None, "val_f1": best[2], **mt}

    def tune_2d(name: str, fn_alpha) -> tuple[dict[str, Any], float, float]:
        best = None
        for alpha in alphas:
            for tau in taus:
                yp_v = [1 if fn_alpha(r, alpha) >= tau else 0 for r in val_scores]
                m = _eval_pred(val_scores, yp_v, False)
                key = (m["f1"], m["precision"], tau, -abs(alpha - 0.5))
                if best is None or key > best[0]:
                    best = (key, alpha, tau, m["f1"])
        a_star, tau_star = best[1], best[2]
        yp_t = [1 if fn_alpha(r, a_star) >= tau_star else 0 for r in test_scores]
        mt = _eval_pred(test_scores, yp_t, True)
        return {"method": name, "alpha": a_star, "tau": tau_star, "val_f1": best[3], **mt}, a_star, tau_star

    m_tfidf = tune_1d("字符 TF-IDF 基线", lambda r: r["lex_raw"])
    m_rob = tune_1d("白化 RoBERTa 基线", lambda r: r["sem_raw"])
    m_nodelta, _, _ = tune_2d("无编号约束的双通道方法", lambda r, a: a * r["lex_norm"] + (1 - a) * r["sem_norm"])
    m_strict_rule = eval_rule_exact("名称规范化且无编号空间冲突")
    m_raw_delta, _, _ = tune_2d("未规范双通道 + 编号约束", lambda r, a: r["delta"] * (a * r["lex_raw"] + (1 - a) * r["sem_raw"]))
    m_lex_only = tune_1d("仅含字面相似度方法", lambda r: r["delta"] * r["lex_norm"])
    m_sem_only = tune_1d("仅含语义相似度方法", lambda r: r["delta"] * r["sem_norm"])
    m_full, full_a, full_tau = tune_2d("本文完整方法", lambda r, a: r["delta"] * (a * r["lex_norm"] + (1 - a) * r["sem_norm"]))

    # 验证集最优平稳区间检查（与最优验证 F1 相等的 (alpha, tau) 组合及固定 full_a 下 tau 区间）
    val_best_f1 = m_full["val_f1"]
    tau_plateau_at_best_a = []
    for tau in taus:
        yp_v = [1 if (r["delta"] * (full_a * r["lex_norm"] + (1 - full_a) * r["sem_norm"]) >= tau) else 0 for r in val_scores]
        mv = _eval_pred(val_scores, yp_v, False)
        if mv["f1"] == val_best_f1:
            tau_plateau_at_best_a.append(tau)

    # 完整方法在 139 对测试集上的负例拦截拆解 + FP / FN 明细
    neg_total = sum(1 for r in test_scores if r["label"] == 0)
    neg_blocked_delta = 0
    neg_blocked_by_reason: Counter = Counter()
    neg_excluded_tau = 0
    neg_fp_list = []
    pos_fn_list = []
    pos_fn_delta_zero = 0

    for r in test_scores:
        sim_pre = full_a * r["lex_norm"] + (1 - full_a) * r["sem_norm"]
        sim_final = r["delta"] * sim_pre
        pred = 1 if sim_final >= full_tau else 0
        if r["label"] == 0:
            if r["delta"] == 0:
                neg_blocked_delta += 1
                neg_blocked_by_reason[r["constraint_reason"]] += 1
            elif pred == 0:
                neg_excluded_tau += 1
            else:
                neg_fp_list.append({
                    "pair_id": r["pair_id"], "stratum": r["stratum"],
                    "pair": f"{r['s1']}:{r['t1']} vs {r['s2']}:{r['t2']}",
                    "lex_norm": round(r["lex_norm"], 4), "sem_norm": round(r["sem_norm"], 4),
                    "sim": round(sim_final, 4),
                })
        else:
            if pred == 0:
                if r["delta"] == 0:
                    pos_fn_delta_zero += 1
                pos_fn_list.append({
                    "pair_id": r["pair_id"], "stratum": r["stratum"],
                    "pair": f"{r['s1']}:{r['t1']} vs {r['s2']}:{r['t2']}",
                    "delta": r["delta"], "reason": r["constraint_reason"],
                    "lex_norm": round(r["lex_norm"], 4), "sem_norm": round(r["sem_norm"], 4),
                    "sim": round(sim_final, 4),
                })

    # 也检查三类无编号约束基线的负例拦截率区间，供正文对比
    nodelta_neg_interceptions = {}
    for m_obj in (m_tfidf, m_rob, m_nodelta):
        nodelta_neg_interceptions[m_obj["method"]] = round(m_obj["TN"] / max(1, neg_total) * 100.0, 2)

    # 重算 2.5.2 节对齐实例在修复白化语料与新选定 alpha 下的精确相似度
    case_examples = {}
    for cid, s1, a1, s2, a2 in case_pairs:
        nt1, nt2 = ev.normalize_text(a1), ev.normalize_text(a2)
        d = ev.constraint_indicator(s1, a1, s2, a2)
        lx = cos_lex_norm(nt1, nt2)
        sm = sem_cos(nt1, nt2)
        weighted = full_a * lx + (1 - full_a) * sm
        case_examples[cid] = {
            "t1": a1, "t2": a2, "nt1": nt1, "nt2": nt2,
            "norm_equal": nt1 == nt2,
            "delta": d,
            "constraint_reason": _constraint_reason(s1, a1, s2, a2),
            "lex_norm": round(lx, 4),
            "sem_norm": round(sm, 4),
            "weighted_before_delta_at_best_alpha": round(weighted, 4),
            "weighted_before_delta_at_030": round(0.30 * lx + 0.70 * sm, 4),
            "final_sim": round(d * weighted, 4),
        }

    return {
        "benchmark_version": frozen["benchmark_version"],
        "whitening_bg_corpus_size": len(bg_corpus),
        "total_pairs": len(pairs),
        "val_pairs": len(val_3),
        "test_pairs": len(test_3),
        "test_pos": sum(y_test),
        "test_neg": neg_total,
        "test_cross_pairs": len(cross_idx),
        "stratum_test_dist": dict(Counter(r["stratum"] for r in test_scores)),
        "selected_params": {
            "alpha": full_a,
            "tau": full_tau,
            "val_best_f1": val_best_f1,
            "val_tau_plateau_at_best_alpha": tau_plateau_at_best_a,
        },
        "methods": [
            m_tfidf,
            m_rob,
            m_nodelta,
            m_strict_rule,
            m_raw_delta,
            m_lex_only,
            m_sem_only,
            m_full,
        ],
        "negative_interception_breakdown": {
            "test_neg_total": neg_total,
            "blocked_by_delta_zero": neg_blocked_delta,
            "blocked_by_delta_zero_pct": round(neg_blocked_delta / max(1, neg_total) * 100.0, 2),
            "delta_zero_reasons": dict(neg_blocked_by_reason),
            "excluded_by_threshold_tau": neg_excluded_tau,
            "excluded_by_threshold_tau_pct": round(neg_excluded_tau / max(1, neg_total) * 100.0, 2),
            "total_intercepted": neg_blocked_delta + neg_excluded_tau,
            "total_interception_rate_pct": round((neg_blocked_delta + neg_excluded_tau) / max(1, neg_total) * 100.0, 2),
            "nodelta_baselines_interception_pct": nodelta_neg_interceptions,
            "false_positives": neg_fp_list,
            "false_negatives": pos_fn_list,
            "pos_fn_delta_zero": pos_fn_delta_zero,
        },
        "case_examples": case_examples,
    }


def run_terminal_audit_3dams() -> dict[str, Any]:
    with open(DATA_DIR / "ch02_terminal_100_edge_audit.csv", encoding="utf-8-sig") as f:
        rows = [r for r in csv.DictReader(f) if r.get("电站") in THREE]
    by_rel: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        by_rel[r["关系类型"]][r["核验结论"]] += 1
    return {
        "total_audited_3dams": len(rows),
        "by_station": dict(Counter(r["电站"] for r in rows)),
        "by_rel": {k: dict(v) for k, v in by_rel.items()},
    }


def main() -> None:
    print("1. Corpus stats (3 concrete dams)...")
    c_stats = run_corpus_stats_3dams()

    print("2. Pre-arbitration dual-annotator IAA...")
    pre_iaa = run_pre_arbitration_iaa()
    print("  All 30 rel exact F1:", pre_iaa["all_30_overlap"]["relation_pairwise"]["exact_f1_pct"])
    print("  3-dam 20 rel exact F1:", pre_iaa["concrete_3dams_20_overlap"]["relation_pairwise"]["exact_f1_pct"])

    print("3. Extraction & status eval (59 segs + 20 blind)...")
    ext_res = run_extraction_eval_3dams()
    for row in ext_res["eval_59"]["method_comparisons"]:
        print(f"  [59] {row['method']:26s} | EntF1={row['entity']['f1']:5.2f} RelF1={row['relation']['f1']:5.2f} | PolF1={row['polarity']['f1']:5.2f} unrec={row['polarity']['unrecognized_total']} | TrtF1={row['treatment_status']['f1']:5.2f} unrec={row['treatment_status']['unrecognized_total']}")
    b20_last = ext_res["eval_blind20"]["method_comparisons"][-1]
    print(f"  [B20] full: EntF1={b20_last['entity']['f1']} RelF1={b20_last['relation']['f1']} Pol={b20_last['polarity']['confusion']} Trt={b20_last['treatment_status']['confusion']}")

    print("\n4. Entity alignment eval on static frozen 238 pairs...")
    aln_res = run_alignment_eval_3dams()
    print(f"  bg_corpus={aln_res['whitening_bg_corpus_size']}, selected={aln_res['selected_params']}")
    for m in aln_res["methods"]:
        print(f"  {m['method']:26s} | a={str(m['alpha']):4s} t={str(m['tau']):4s} | P={m['precision']:6.2f} R={m['recall']:6.2f} F1={m['f1']:6.2f} Acc={m['accuracy']:6.2f} CrossF1={m.get('cross_f1', 0):6.2f}")
    print("  Neg breakdown:", json.dumps(aln_res["negative_interception_breakdown"], ensure_ascii=False))
    print("  Case examples:", json.dumps(aln_res["case_examples"], ensure_ascii=False))

    print("\n5. Terminal edge audit (3 concrete dams)...")
    t_audit = run_terminal_audit_3dams()

    print("\n6. Storage query latency benchmark...")
    lat = ev.run_exp3_storage_query_benchmark(n_runs=50)

    out = {
        "corpus_stats": c_stats,
        "pre_arbitration_iaa": pre_iaa,
        "extraction_59": ext_res,
        "alignment_3dams": aln_res,
        "terminal_audit_3dams": t_audit,
        "storage_latency": lat,
    }
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\nSaved:", OUT_JSON)


if __name__ == "__main__":
    main()
