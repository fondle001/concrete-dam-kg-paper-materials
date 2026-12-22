# -*- coding: utf-8 -*-
"""
第二章 2.4.2 / 2.5.2 节：跨期病害整合“硬约束初筛 + 大模型成对语义复判”脚本与人工核对评测工具。

设计思路：
1) 保留原有的“坝段/高程/方位硬约束初筛”与一级自动合并（143 对）、三级自动排除（917 对）；
2) 仅对二级存疑队列（111 对，因跨期表述差异或高程缺失被保守保留的候选对）调用 `deepseek-flash`
   开展成对语义复判，输出三选一结论（same_defect / distinct_defect / uncertain_need_human）与置信度；
3) 高置信度（confidence >= tau_llm，默认 0.75）的同病害记录自动升级合并、明确异病害直接排除，
   仅将真正缺乏定位依据或低置信度记录保留在人工复核队列；
4) 支持读取人工填写完成的 `04_跨期病害整合120对独立人工核对表.csv`，计算分层抽样无偏估计的
   精确率、召回率、F1、自动合并覆盖率与人工复核量，彻底取代“规则自证”。
"""
from __future__ import annotations

import argparse
import csv
import json
import os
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
ALL_PAIRS_JSON = DATA_DIR / "ch02_crossperiod_all_1171_pairs.json"
MANIFEST_JSON = DATA_DIR / "ch02_crossperiod_audit_120_manifest.json"
OUT_JUDGE_JSON = DATA_DIR / "ch02_crossperiod_llm_judge_results.json"
DEFAULT_HUMAN_CSV = DATA_DIR / "human_gold_annotation" / "04_跨期病害整合120对独立人工核对表.csv"
ENV_FILE = Path(r"d:\2026-5-12大论文\知识图谱\大坝缺陷知识图谱推理成果\知识图谱问答智能体\.env.local")

JUDGE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["same_defect", "distinct_defect", "uncertain_need_human"],
        },
        "confidence": {"type": "number"},
        "reason": {"type": "string"},
    },
    "required": ["verdict", "confidence", "reason"],
    "additionalProperties": False,
}

JUDGE_SYSTEM_PROMPT = (
    "你是水工结构工程与混凝土坝安全监测专家。你的任务是判断来自同一水电站、同一标准部位和同一病害类别的"
    "两条历史病害记录（记录 A 与记录 B），是否指向物理上的同一处大坝工程病害。\n"
    "判别准则：\n"
    "1. same_defect（确认同一病害）：两条记录描述的缺陷现象、具体构件部位、坝段/高程范围（允许 15m 内测量基准偏差）"
    "或病害特征吻合，属于不同年份报告对同一处病害的延续追踪、复查或不同表述改写（即使措辞不同或一侧省略了高程，只要特征与部位明显对应）。\n"
    "2. distinct_defect（明确不同病害）：两条记录虽在同一大类部位，但明确对应不同细部构件、不同坝段、不同方位、不同高程区间（差值超过 15m），"
    "或明显属于不同成因/形态的两处独立缺陷（例如一处是常规渗水、另一处是特定裂缝或设备损坏）。\n"
    "3. uncertain_need_human（定位不足存疑）：两条记录现象泛泛且双方都缺少足以确认同一性的具体部位、编号或高程定位信息，无法可靠判断是否同一处病害，应转人工复核。\n"
    "请严格调用 submit_crossperiod_verdict 提交结论、置信度（0~1）与一句话工程依据。"
)


def load_local_env() -> None:
    if not ENV_FILE.exists():
        raise FileNotFoundError(f"Missing {ENV_FILE}")
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k:
            os.environ[k] = v


def call_judge_api(base_url: str, api_key: str, model: str, user_content: str, timeout: int = 90) -> dict[str, Any]:
    endpoint_base = base_url.rstrip("/")
    if not endpoint_base.endswith("/beta"):
        endpoint_base += "/beta"
    body = {
        "model": model,
        "messages": [
            {"role": "system", "content": JUDGE_SYSTEM_PROMPT},
            {"role": "user", "content": user_content},
        ],
        "thinking": {"type": "disabled"},
        "temperature": 0,
        "max_tokens": 500,
        "stream": False,
        "tools": [{
            "type": "function",
            "function": {
                "name": "submit_crossperiod_verdict",
                "description": "提交两条大坝病害记录是否属于同一物理病害的专家复判结果",
                "strict": True,
                "parameters": JUDGE_SCHEMA,
            },
        }],
        "tool_choice": {"type": "function", "function": {"name": "submit_crossperiod_verdict"}},
    }
    req = urllib.request.Request(
        endpoint_base + "/chat/completions",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _prf(tp: float, fp: float, fn: float) -> dict[str, float]:
    p = tp / (tp + fp) * 100.0 if (tp + fp) > 0 else 0.0
    r = tp / (tp + fn) * 100.0 if (tp + fn) > 0 else 0.0
    f1 = 2 * p * r / (p + r) if (p + r) > 0 else 0.0
    return {"P": round(p, 2), "R": round(r, 2), "F1": round(f1, 2)}


def evaluate_all(all_pairs: list[dict], verdicts_by_id: dict[str, dict], conf_thr: float = 0.75) -> dict[str, Any]:
    old_tiers = Counter()
    new_tiers = Counter()
    tp_old = fp_old = fn_old = tn_old = 0
    tp_new = fp_new = fn_new = tn_new = 0

    for p in all_pairs:
        pid = p["pair_id"]
        y = int(p["rule_ref_same"])
        t_old = p["tier_old"]
        old_tiers[t_old] += 1

        # 旧版自动合并 = tier1_auto_merge
        pred_old = 1 if t_old == "tier1_auto_merge" else 0
        if pred_old == 1 and y == 1: tp_old += 1
        elif pred_old == 1 and y == 0: fp_old += 1
        elif pred_old == 0 and y == 1: fn_old += 1
        else: tn_old += 1

        # 新版三级分流：tier1 维持自动合并；tier3 维持自动排除；tier2 经大模型成对复判分流
        t_new = t_old
        if t_old == "tier2_manual_review" and pid in verdicts_by_id:
            vd = verdicts_by_id[pid]
            v_cls = vd.get("verdict")
            v_conf = float(vd.get("confidence") or 0.0)
            if v_cls == "same_defect" and v_conf >= conf_thr:
                t_new = "tier1_auto_merge"
            elif v_cls == "distinct_defect" and v_conf >= conf_thr:
                t_new = "tier3_auto_reject"
            else:
                t_new = "tier2_manual_review"
        new_tiers[t_new] += 1

        pred_new = 1 if t_new == "tier1_auto_merge" else 0
        if pred_new == 1 and y == 1: tp_new += 1
        elif pred_new == 1 and y == 0: fp_new += 1
        elif pred_new == 0 and y == 1: fn_new += 1
        else: tn_new += 1

    return {
        "conf_threshold": conf_thr,
        "old_tiers": dict(old_tiers),
        "new_tiers": dict(new_tiers),
        "old_vs_rule_ref": {"TP": tp_old, "FP": fp_old, "FN": fn_old, "TN": tn_old, **_prf(tp_old, fp_old, fn_old)},
        "new_vs_rule_ref": {"TP": tp_new, "FP": fp_new, "FN": fn_new, "TN": tn_new, **_prf(tp_new, fp_new, fn_new)},
        "manual_review_reduction_pct": round((1.0 - new_tiers["tier2_manual_review"] / len(all_pairs)) * 100.0, 2),
    }


def evaluate_on_human_csv(
    all_pairs: list[dict],
    verdicts_by_id: dict[str, dict],
    human_csv: Path,
    conf_thr: float = 0.75,
) -> dict[str, Any] | None:
    if not human_csv.exists():
        return None
    manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8"))
    strata_w = {k: float(v["weight"]) for k, v in manifest["strata"].items()}
    pair_map = {p["pair_id"]: p for p in all_pairs}

    rows = []
    with human_csv.open(encoding="utf-8-sig", newline="") as f:
        for r in csv.DictReader(f):
            val = (r.get("人工判定(1同病害/0异病害/2定位不足存疑)") or "").strip()
            if val in {"0", "1", "2"}:
                rows.append((r["pair_id"].strip(), int(val)))
    if not rows:
        return {"filled_count": 0, "note": "人工核对表尚未填写，填完后重跑 --eval-only 即可输出无偏人工评测指标"}

    def _score(mode: str) -> dict[str, Any]:
        # 统计：未加权样本指标 + 分层逆概率加权（Horvitz-Thompson）全库无偏估计
        tp_u = fp_u = fn_u = tn_u = 0
        tp_w = fp_w = fn_w = tn_w = 0.0
        uncertain_cnt = 0
        for pid, hlabel in rows:
            if hlabel == 2:
                uncertain_cnt += 1
                continue
            p = pair_map[pid]
            t_old = p["tier_old"]
            w = strata_w[t_old]
            if mode == "old":
                pred = 1 if t_old == "tier1_auto_merge" else 0
            else:
                t_new = t_old
                if t_old == "tier2_manual_review" and pid in verdicts_by_id:
                    vd = verdicts_by_id[pid]
                    if vd.get("verdict") == "same_defect" and float(vd.get("confidence") or 0.0) >= conf_thr:
                        t_new = "tier1_auto_merge"
                    elif vd.get("verdict") == "distinct_defect" and float(vd.get("confidence") or 0.0) >= conf_thr:
                        t_new = "tier3_auto_reject"
                pred = 1 if t_new == "tier1_auto_merge" else 0
            if pred == 1 and hlabel == 1:
                tp_u += 1; tp_w += w
            elif pred == 1 and hlabel == 0:
                fp_u += 1; fp_w += w
            elif pred == 0 and hlabel == 1:
                fn_u += 1; fn_w += w
            else:
                tn_u += 1; tn_w += w
        return {
            "labeled_definite": tp_u + fp_u + fn_u + tn_u,
            "labeled_uncertain": uncertain_cnt,
            "sample_unweighted": {"TP": tp_u, "FP": fp_u, "FN": fn_u, "TN": tn_u, **_prf(tp_u, fp_u, fn_u)},
            "population_weighted_unbiased": _prf(tp_w, fp_w, fn_w),
        }

    return {
        "filled_count": len(rows),
        "old_rule_only": _score("old"),
        "new_rule_plus_llm_judge": _score("new"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="跨期病害大模型成对复判与人工抽检评测脚本")
    parser.add_argument("--scope", choices=["tier2", "audit120", "tier1_and_tier2"], default="tier2", help="复判范围（默认 tier2 全部 111 对存疑记录）")
    parser.add_argument("--model", default="", help="覆盖 .env.local 中的 DEEPSEEK_MODEL")
    parser.add_argument("--conf-threshold", type=float, default=0.75, help="自动升级合并/排除的置信度阈值")
    parser.add_argument("--eval-only", action="store_true", help="仅读取已有复判结果与人工核对表重新出分，不调用接口")
    parser.add_argument("--human-csv", default=str(DEFAULT_HUMAN_CSV), help="120 对人工核对表 CSV 路径")
    args = parser.parse_args()

    all_data = json.loads(ALL_PAIRS_JSON.read_text(encoding="utf-8"))
    all_pairs: list[dict] = all_data["pairs"]

    existing: dict[str, dict] = {}
    if OUT_JUDGE_JSON.exists():
        prev = json.loads(OUT_JUDGE_JSON.read_text(encoding="utf-8"))
        existing = dict(prev.get("verdicts") or {})

    if not args.eval_only:
        load_local_env()
        api_key = os.getenv("DEEPSEEK_API_KEY", "")
        base_url = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
        model = args.model or os.getenv("DEEPSEEK_MODEL", "deepseek-flash")
        if not api_key:
            raise SystemExit("DEEPSEEK_API_KEY missing in .env.local")

        if args.scope == "tier2":
            targets = [p for p in all_pairs if p["tier_old"] == "tier2_manual_review"]
        elif args.scope == "tier1_and_tier2":
            targets = [p for p in all_pairs if p["tier_old"] in {"tier1_auto_merge", "tier2_manual_review"}]
        else:
            manifest = json.loads(MANIFEST_JSON.read_text(encoding="utf-8"))
            wanted = set(manifest["pair_to_tier"].keys())
            targets = [p for p in all_pairs if p["pair_id"] in wanted]

        pending = [p for p in targets if p["pair_id"] not in existing]
        print(f"[CrossPeriod Judge] scope={args.scope}, total={len(targets)}, cached={len(targets)-len(pending)}, to_run={len(pending)}", flush=True)

        usage_acc: dict[str, int] = {}
        t0 = time.perf_counter()

        def worker(p: dict) -> tuple[str, dict, dict]:
            payload = {
                "pair_id": p["pair_id"],
                "station": p["station"],
                "std_part": p["std_part"],
                "defect_cat": p["defect_cat"],
                "record_A": {
                    "name": p["a"]["clean_name"],
                    "blocks": p["a"]["blocks"],
                    "elev": p["a"]["elev_raw"],
                    "year": p["a"]["year"],
                    "doc": p["a"]["doc"],
                    "excerpt": p["a"]["excerpt"],
                },
                "record_B": {
                    "name": p["b"]["clean_name"],
                    "blocks": p["b"]["blocks"],
                    "elev": p["b"]["elev_raw"],
                    "year": p["b"]["year"],
                    "doc": p["b"]["doc"],
                    "excerpt": p["b"]["excerpt"],
                },
            }
            user_msg = "请判别以下两条大坝病害记录是否属于同一处物理病害：\n" + json.dumps(payload, ensure_ascii=False)
            last_err = ""
            for attempt in range(3):
                if attempt > 0:
                    time.sleep(1.5 * attempt)
                try:
                    resp = call_judge_api(base_url, api_key, model, user_msg)
                    choice = (resp.get("choices") or [{}])[0]
                    tcs = ((choice.get("message") or {}).get("tool_calls") or [])
                    content = str(((tcs[0] if tcs else {}).get("function") or {}).get("arguments") or "").strip()
                    parsed = json.loads(content)
                    return p["pair_id"], parsed, resp.get("usage") or {}
                except Exception as exc:
                    last_err = str(exc)[:300]
            raise RuntimeError(f"Judge failed for {p['pair_id']}: {last_err}")

        if pending:
            with ThreadPoolExecutor(max_workers=8) as ex:
                futs = [ex.submit(worker, p) for p in pending]
                done = 0
                for fut in as_completed(futs):
                    pid, vd, u = fut.result()
                    existing[pid] = vd
                    for k in ("prompt_tokens", "completion_tokens", "total_tokens", "prompt_cache_hit_tokens", "prompt_cache_miss_tokens"):
                        if isinstance(u.get(k), int):
                            usage_acc[k] = usage_acc.get(k, 0) + u[k]
                    done += 1
                    if done % 20 == 0 or done == len(pending):
                        print(f"[CrossPeriod Judge] completed {done}/{len(pending)}", flush=True)

        elapsed = round(time.perf_counter() - t0, 2)
        hit = usage_acc.get("prompt_cache_hit_tokens", 0)
        miss = usage_acc.get("prompt_cache_miss_tokens", usage_acc.get("prompt_tokens", 0) - hit)
        out_tok = usage_acc.get("completion_tokens", 0)
        cost_cny = round((hit * 0.02 + miss * 1.0 + out_tok * 2.0) / 1_000_000.0, 4)
        OUT_JUDGE_JSON.write_text(
            json.dumps({
                "executed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "model": model,
                "scope": args.scope,
                "elapsed_seconds": elapsed,
                "usage": usage_acc,
                "estimated_cost_cny": cost_cny,
                "verdicts": existing,
            }, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        print(f"Saved {len(existing)} verdicts -> {OUT_JUDGE_JSON} (elapsed={elapsed}s, cost={cost_cny} CNY)")

    summary = evaluate_all(all_pairs, existing, conf_thr=args.conf_threshold)
    print("\n=== 全库 1171 对三级分流与复判对比 ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))

    human_eval = evaluate_on_human_csv(all_pairs, existing, Path(args.human_csv), conf_thr=args.conf_threshold)
    if human_eval is not None:
        print("\n=== 120 对独立人工核对表评测 ===")
        print(json.dumps(human_eval, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
