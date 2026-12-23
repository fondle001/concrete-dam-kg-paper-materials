# -*- coding: utf-8 -*-
"""
小论文终版实体对齐 7 方法统一对比脚本（零大论文文件改动）：
- 统一 1,208 条无标注领域背景词库（零配对标签）；
- 统一 99 对验证集网格寻优及平局打破规则（F1 最大 -> 精确率最大 -> |alpha-0.5| 最小 -> tau 较大，对全部方法一视同仁）；
- 完整输出 7 种方法在 139 对冻结测试集（含 62 对跨源子集）上的验证参数、TP/FP/FN/TN、P/R/F1/Acc/Cross-F1，以及本文方法（五项工程判据＋字面相似度）的 85 对负例分渠道拦截拆解与误判明细。
"""
from __future__ import annotations

import csv
import importlib.util
import json
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(r"d:\2026-5-12大论文")
SCRIPTS_DIR = ROOT / "论文LaTeX" / "scripts"
DATA_DIR = SCRIPTS_DIR / "data"
FROZEN_ALIGN_JSON = DATA_DIR / "ch02_alignment_benchmark_238_frozen.json"
OUT_DIR = ROOT / "outputs" / "paper_v4_final_rebuild"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> None:
    ev = load_mod("ev", SCRIPTS_DIR / "eval_ch02_experiments.py")
    frozen = json.loads(FROZEN_ALIGN_JSON.read_text(encoding="utf-8"))
    pairs = frozen["pairs"]
    val_3 = [p for p in pairs if p["split"] == "验证"]
    test_3 = [p for p in pairs if p["split"] == "测试"]

    raw_texts = [p["raw_text_a"] for p in pairs] + [p["raw_text_b"] for p in pairs]
    norm_texts = [ev.normalize_text(t) for t in raw_texts]

    # 统一无标注领域背景短语词库（1,208 条）
    bg_corpus = ev._load_background_whitening_corpus()
    cos_lex = ev.build_char_12gram_tfidf(bg_corpus)
    emb_map = ev.build_roberta_encoder(raw_texts + norm_texts, whiten_dim=256)

    def sem_cos(a: str, b: str) -> float:
        return float(max(0.0, np.dot(emb_map[a], emb_map[b])))

    def score_dataset(ds: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows = []
        for p in ds:
            s1, a1, s2, a2 = p["station_a"], p["raw_text_a"], p["station_b"], p["raw_text_b"]
            nt1, nt2 = ev.normalize_text(a1), ev.normalize_text(a2)
            rsn = ev.constraint_reason(s1, a1, s2, a2, require_target_specificity=False)
            rows.append({
                "pair_id": p["pair_id"],
                "label": int(p["label"]),
                "stratum": p["stratum"],
                "s1": s1, "t1": a1, "s2": s2, "t2": a2,
                "nt1": nt1, "nt2": nt2,
                "lex_norm": float(max(0.0, cos_lex(nt1, nt2))),
                "sem_norm": sem_cos(nt1, nt2),
                "delta_4": ev.spatial_constraint_indicator(s1, a1, s2, a2),  # 四项工程判据（电站/编号/高程/方位，不含δ_type）
                "delta_5": 1 if rsn == "pass" else 0,                        # 五项工程判据（含δ_type）
                "constraint_reason": rsn,
            })
        return rows

    val_rows = score_dataset(val_3)
    test_rows = score_dataset(test_3)
    y_test = [r["label"] for r in test_rows]
    cross_idx = [
        i for i, r in enumerate(test_rows)
        if "跨源" in str(r["stratum"]) or "cross" in str(r["stratum"]).lower() or "real" in str(r["stratum"]).lower()
    ]

    taus = [round(0.05 + 0.01 * i, 2) for i in range(91)]
    alphas = [round(0.05 * i, 2) for i in range(21)]

    def eval_yp(rows: list[dict[str, Any]], yp: list[int], is_test: bool) -> dict[str, Any]:
        m = ev._compute_cls_metrics([r["label"] for r in rows], yp)
        if is_test and cross_idx:
            yc = [y_test[i] for i in cross_idx]
            ypc = [yp[i] for i in cross_idx]
            m["cross_f1"] = ev._compute_cls_metrics(yc, ypc)["f1"]
        return m

    # 统一寻优规则：全部方法按 (验证集 F1 最大, 验证集 Precision 最大, -|alpha-0.5|, tau 较大) 唯一确定最优参数
    def eval_exact(name: str) -> dict[str, Any]:
        yv = [1 if (r["delta_5"] == 1 and r["nt1"] == r["nt2"]) else 0 for r in val_rows]
        yt = [1 if (r["delta_5"] == 1 and r["nt1"] == r["nt2"]) else 0 for r in test_rows]
        mv = eval_yp(val_rows, yv, False)
        mt = eval_yp(test_rows, yt, True)
        return {"method": name, "alpha": None, "tau": None, "val_f1": mv["f1"], "val_precision": mv["precision"], "val_recall": mv["recall"], **mt}

    def tune_1d(name: str, fn) -> dict[str, Any]:
        best = None
        for tau in taus:
            yv = [1 if fn(r) >= tau else 0 for r in val_rows]
            mv = eval_yp(val_rows, yv, False)
            key = (mv["f1"], mv["precision"], tau)
            if best is None or key > best[0]:
                best = (key, tau, mv)
        tau_star = best[1]
        yt = [1 if fn(r) >= tau_star else 0 for r in test_rows]
        mt = eval_yp(test_rows, yt, True)
        # Also record plateau of taus reaching max val_f1
        plateau = [t for t in taus if eval_yp(val_rows, [1 if fn(r) >= t else 0 for r in val_rows], False)["f1"] == best[2]["f1"]]
        return {
            "method": name, "alpha": None, "tau": tau_star,
            "val_f1": best[2]["f1"], "val_precision": best[2]["precision"], "val_recall": best[2]["recall"],
            "val_tau_plateau": [min(plateau), max(plateau)], **mt
        }

    def tune_2d(name: str, fn_a) -> dict[str, Any]:
        best = None
        for a in alphas:
            for tau in taus:
                yv = [1 if fn_a(r, a) >= tau else 0 for r in val_rows]
                mv = eval_yp(val_rows, yv, False)
                key = (mv["f1"], mv["precision"], -abs(a - 0.5), tau)
                if best is None or key > best[0]:
                    best = (key, a, tau, mv)
        a_star, tau_star = best[1], best[2]
        yt = [1 if fn_a(r, a_star) >= tau_star else 0 for r in test_rows]
        mt = eval_yp(test_rows, yt, True)
        return {
            "method": name, "alpha": a_star, "tau": tau_star,
            "val_f1": best[3]["f1"], "val_precision": best[3]["precision"], "val_recall": best[3]["recall"],
            **mt
        }

    methods = [
        eval_exact("名称规范化精确匹配"),
        tune_1d("字符TF-IDF", lambda r: r["lex_norm"]),
        tune_1d("白化RoBERTa", lambda r: r["sem_norm"]),
        tune_1d("四项工程判据＋字面相似度", lambda r: r["delta_4"] * r["lex_norm"]),
        tune_1d("五项工程判据＋语义相似度", lambda r: r["delta_5"] * r["sem_norm"]),
        tune_2d("五项工程判据＋双通道融合", lambda r, a: r["delta_5"] * ev.dual_synergy_score(r["lex_norm"], r["sem_norm"], a)),
        tune_1d("五项工程判据＋字面相似度（本文方法）", lambda r: r["delta_5"] * r["lex_norm"]),
    ]

    # Breakdown for proposed method: 五项工程判据＋字面相似度
    m_prop = methods[-1]
    tau_prop = m_prop["tau"]
    neg_tot = sum(1 for r in test_rows if r["label"] == 0)
    blk_delta = 0
    blk_rsn = Counter()
    excl_tau = 0
    fps, fns = [], []
    pos_blk_delta = 0
    for r in test_rows:
        sc = r["delta_5"] * r["lex_norm"]
        pred = 1 if sc >= tau_prop else 0
        if r["label"] == 0:
            if r["delta_5"] == 0:
                blk_delta += 1
                blk_rsn[r["constraint_reason"]] += 1
            elif pred == 0:
                excl_tau += 1
            else:
                fps.append({"pair_id": r["pair_id"], "stratum": r["stratum"], "pair": f"{r['s1']}:{r['t1']} vs {r['s2']}:{r['t2']}", "lex_norm": round(r["lex_norm"], 4), "sem_norm": round(r["sem_norm"], 4)})
        else:
            if pred == 0:
                if r["delta_5"] == 0:
                    pos_blk_delta += 1
                fns.append({"pair_id": r["pair_id"], "stratum": r["stratum"], "pair": f"{r['s1']}:{r['t1']} vs {r['s2']}:{r['t2']}", "delta_5": r["delta_5"], "reason": r["constraint_reason"], "lex_norm": round(r["lex_norm"], 4), "sem_norm": round(r["sem_norm"], 4)})

    # Also check tau=0.25 vs tau=0.23 sensitivity on test for full transparency
    sens_rows = []
    for t_chk in [0.18, 0.20, 0.21, 0.22, 0.23, 0.24, 0.25, 0.28]:
        mv = eval_yp(val_rows, [1 if r["delta_5"] * r["lex_norm"] >= t_chk else 0 for r in val_rows], False)
        mt = eval_yp(test_rows, [1 if r["delta_5"] * r["lex_norm"] >= t_chk else 0 for r in test_rows], True)
        sens_rows.append({"tau": t_chk, "val_f1": mv["f1"], "test_P": mt["precision"], "test_R": mt["recall"], "test_F1": mt["f1"], "test_Acc": mt["accuracy"], "test_CrossF1": mt["cross_f1"]})

    out_json = {
        "benchmark_version": frozen["benchmark_version"],
        "unified_bg_corpus_size": len(bg_corpus),
        "unified_tuning_rule": "Maximize validation F1 -> validation Precision -> -|alpha-0.5| -> larger tau (identical rule for all 7 methods)",
        "val_pairs": len(val_rows),
        "test_pairs": len(test_rows),
        "test_pos": sum(y_test),
        "test_neg": neg_tot,
        "test_cross_pairs": len(cross_idx),
        "methods_7": methods,
        "proposed_method_breakdown": {
            "method": m_prop["method"],
            "tau_star": tau_prop,
            "val_tau_plateau": m_prop["val_tau_plateau"],
            "neg_total": neg_tot,
            "blocked_by_delta5_zero": blk_delta,
            "blocked_by_delta5_zero_pct": round(blk_delta / neg_tot * 100.0, 2),
            "delta5_reasons": dict(blk_rsn),
            "excluded_by_tau": excl_tau,
            "excluded_by_tau_pct": round(excl_tau / neg_tot * 100.0, 2),
            "total_intercepted": blk_delta + excl_tau,
            "total_interception_pct": round((blk_delta + excl_tau) / neg_tot * 100.0, 2),
            "pos_fn_delta5_zero": pos_blk_delta,
            "false_positives": fps,
            "false_negatives": fns,
        },
        "tau_sensitivity_5factor_lex": sens_rows,
    }
    (OUT_DIR / "01_实体对齐7种方法统一对比结果.json").write_text(json.dumps(out_json, ensure_ascii=False, indent=2), encoding="utf-8")

    with (OUT_DIR / "01_表2.5.3_实体对齐7种方法统一对比表.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["序号", "对比方法", "验证集最优alpha", "验证集最优tau", "验证集F1(%)", "TP", "FP", "FN", "TN", "测试集精确率P(%)", "测试集召回率R(%)", "测试集F1(%)", "测试集准确率A(%)", "跨源子集F1(%)"])
        for idx, m in enumerate(methods, 1):
            w.writerow([
                idx, m["method"], "" if m["alpha"] is None else m["alpha"], "" if m["tau"] is None else m["tau"],
                m["val_f1"], m["TP"], m["FP"], m["FN"], m["TN"],
                m["precision"], m["recall"], m["f1"], m["accuracy"], m["cross_f1"],
            ])

    print(json.dumps(out_json, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
