# -*- coding: utf-8 -*-
"""
三座混凝土坝 384 段（含第 2 页裂缝案例邻接布置段与附表）v3.0 两阶段解耦抽取与建图记录转换管线（多 API 兼容 + 实时配额防透支暂停版）。

核心特性：
1. 支持任意 OpenAI 兼容接口（官方 DeepSeek、中转站如 api.ccmax.lol、硅基流动、百炼、方舟等）：
   通过 `--env-file`、`--base-url`、`--api-key-env`、`--stage1-model`、`--stage2-model`、`--actor-header` 灵活配置；
2. 实时配额监控与即时暂停（防余额不足）：
   - 每次 API 返回后立即检查 `usage.quota.percent`（若接口提供），一旦降至 `--min-quota-percent`（默认 5%）及以下，
     立刻置位全局停止信号，取消所有排队任务，保存已完成断点 `.ckpt.jsonl` 并安全退出；
   - 任何 401/402/403/429 配额或余额不足错误立即熔断（不做无效重试），完整保留已完成段落；
3. 跨段上下文与附表自动拼装：
   对存在跨段指代或附表引用的段落自动拼入紧邻前文布置段与附表（如 seg_586/587/589/590、表 3.2.1-13），
   并记录精确字符偏移账本 `offset_ledger`，将抽取结果还原回真实段落 ID 与局部字符位置；
4. 支持 `--pilot-page2-cases` 试跑模式（先跑第 2 页 5 个核心案例段落），验证上下文、表格及测点编号读取无误并核对配额消耗后，再跑全量 384 段。
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent.parent
DATA_DIR = SCRIPT_DIR / "data"
IDX_DB = ROOT / "知识图谱" / "大坝缺陷知识图谱推理成果" / "知识图谱问答智能体" / "全库问答索引.db"
FOURLAYER_SRC = DATA_DIR / "ch02_full_source_fourlayer.jsonl"
GOLD_V3_JSON = DATA_DIR / "ch02_extraction_gold_3dams_v3_clean.json"

ADMIN_DOC_NOISE = ("打分", "自查评", "汛期调度", "防汛", "应急预案", "导则", "引子渡", "董箐")
CROSS_STATION_UNDER_GZ = {"2024年普定年报.pdf", "普定第三次定检大坝中心审查意见.pdf"}

CROSS_SEG_TRIGGER_PAT = re.compile(
    r"该条裂缝|该裂缝|上述.{0,8}(?:裂缝|缺陷|部位|测点)|详见表|见表\s*\d|见附表|如表\s*\d|由图表可知|特征值统计见表|埋设位置详见"
)

PILOT_SEGMENT_IDS = {
    "0bcbd3e8_aa09aa43_seg_588",  # 光照二次定检监测报告：6条内部缺陷缝与9支测缝计核心段（自动拼入seg_586/587/589/590）
    "31576a21_5d458b50_seg_421",  # 光照监测系统诊断报告：6条垫层缺陷缝与9支裂缝计布置段
    "40ad5fb6_c2837d4c_seg_194",  # 光照2024年第4期月报：表3.2.1-13内部缺陷缝观测成果表
    "e5561edb_2aa580e0_seg_323",  # 普定五次定检报告：21#贯穿性裂缝（CP3-1656记录甲）
    "e5561edb_2aa580e0_seg_325",  # 普定五次定检报告：4.1.3节4#裂缝“该条裂缝局部存在两处微弱渗水”（CP3-1656记录乙）
}

QUOTA_ERR_PAT = re.compile(
    r"insufficient|quota|balance|credit|exhausted|余额|额度|配额|欠费",
    re.I,
)
RATE_LIMIT_PAT = re.compile(r"rate_limit|too many requests|rpm|tpm|并发|频率", re.I)


class QuotaPauseError(RuntimeError):
    """触发余额/配额安全红线或上游配额耗尽，要求立即暂停全部并发任务并落盘断点。"""


class QuotaWatchdog:
    def __init__(self, min_quota_percent: float = 5.0, consecutive_low_limit: int = 3) -> None:
        self.min_quota_percent = min_quota_percent
        self.consecutive_low_limit = consecutive_low_limit
        self.consecutive_low_hits = 0
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.stop_reason: str = ""
        self.last_quota: dict[str, Any] = {}
        self.total_usage: dict[str, int] = {
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
            "prompt_cache_hit_tokens": 0,
            "prompt_cache_miss_tokens": 0,
            "completion_thinking_tokens": 0,
            "api_calls": 0,
        }

    def check_before_call(self) -> None:
        if self.stop_event.is_set():
            raise QuotaPauseError(self.stop_reason or "已触发配额安全暂停")

    def record_usage(self, usage: dict[str, Any]) -> None:
        with self.lock:
            self.total_usage["api_calls"] += 1
            for k in (
                "prompt_tokens", "completion_tokens", "total_tokens",
                "prompt_cache_hit_tokens", "prompt_cache_miss_tokens",
                "completion_thinking_tokens",
            ):
                self.total_usage[k] += int(usage.get(k) or 0)
            q = usage.get("quota")
            if isinstance(q, dict):
                self.last_quota = dict(q)
                pct = q.get("percent")
                if isinstance(pct, (int, float)) and pct <= self.min_quota_percent:
                    self.consecutive_low_hits += 1
                    if self.consecutive_low_hits >= self.consecutive_low_limit:
                        self.stop_reason = f"连续 {self.consecutive_low_hits} 次返回剩余配额 <= {self.min_quota_percent}%（最近 {pct}%），已自动暂停保护余额"
                        self.stop_event.set()
                elif isinstance(pct, (int, float)):
                    self.consecutive_low_hits = 0

    def trigger_stop(self, reason: str) -> None:
        with self.lock:
            if not self.stop_reason:
                self.stop_reason = reason
            self.stop_event.set()


def load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_env_file(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            os.environ[k] = v


def fetch_neighbor_segments_from_db(seg_id: str, radius: int = 2) -> list[tuple[str, str]]:
    if not IDX_DB.exists():
        return []
    m = re.match(r"^(.+_seg_)(\d+)$", seg_id)
    if not m:
        return []
    prefix, num_str = m.group(1), m.group(2)
    center = int(num_str)
    width = len(num_str)
    wanted = [f"{prefix}{i:0{width}d}" for i in range(max(0, center - radius), center + radius + 1) if i != center]
    con = sqlite3.connect(IDX_DB)
    placeholders = ",".join("?" for _ in wanted)
    rows = con.execute(
        f"SELECT segment_id, text_excerpt FROM segments WHERE segment_id IN ({placeholders}) ORDER BY segment_id",
        wanted,
    ).fetchall()
    con.close()
    return [(r[0], (r[1] or "").strip()) for r in rows if r[1]]


def clean_pdf_column_gluing(txt: str) -> str:
    """修复 PDF 表格导出粘连（如 JLF-19#坝段 -> JLF-1 9#坝段），避免测点编号粘连坝段号。"""
    s = re.sub(r"([A-Z]{2,4}-\d)(\d{1,2}\s*[#＃号]坝段)", r"\1 \2", txt)
    return s


def build_augmented_input_for_segment(rec: dict[str, Any], pool_sids: set[str]) -> dict[str, Any]:
    sid = rec["segment_id"]
    src = clean_pdf_column_gluing((rec.get("source_text") or "").strip())
    need_ctx = bool(CROSS_SEG_TRIGGER_PAT.search(src)) or sid in PILOT_SEGMENT_IDS or len(src) < 120

    aux_blocks: list[dict[str, str]] = []
    if need_ctx:
        db_neighbors = fetch_neighbor_segments_from_db(sid, radius=2)
        if db_neighbors:
            for n_sid, n_txt in db_neighbors:
                # 避免把已在 384 段待抽池中的大段重复拼入相邻段，消除重复抽取与无效 token 消耗
                if n_sid in pool_sids:
                    continue
                aux_blocks.append({"neighbor_segment_id": n_sid, "text": clean_pdf_column_gluing(n_txt)})
        else:
            for idx, cb in enumerate(rec.get("context_before") or []):
                if cb and cb.strip():
                    aux_blocks.append({"neighbor_segment_id": f"{sid}::cb_{idx}", "text": clean_pdf_column_gluing(cb.strip())})
            for idx, ca in enumerate(rec.get("context_after") or []):
                if ca and ca.strip():
                    aux_blocks.append({"neighbor_segment_id": f"{sid}::ca_{idx}", "text": clean_pdf_column_gluing(ca.strip())})

    combined_parts = []
    offset_ledger = []
    cursor = 0

    def _append_part(part_sid: str, part_txt: str, role: str):
        nonlocal cursor
        clean_t = part_txt.strip()
        if not clean_t:
            return
        if combined_parts:
            combined_parts.append("\n")
            cursor += 1
        start = cursor
        combined_parts.append(clean_t)
        cursor += len(clean_t)
        offset_ledger.append({"segment_id": part_sid, "role": role, "start": start, "end": cursor})

    for blk in aux_blocks:
        btxt = blk["text"]
        if blk["neighbor_segment_id"] < sid and re.search(r"(?:缺陷缝|裂缝计|测缝计|布置了|[A-Z]{2,4}-\d|编号为\d)", btxt):
            _append_part(blk["neighbor_segment_id"], btxt, "context_before_layout")

    _append_part(sid, src, "primary_segment")

    for blk in aux_blocks:
        btxt = blk["text"]
        if blk["neighbor_segment_id"] > sid and re.search(r"(?:表\s*\d|仪器编号|埋设高程|[A-Z]{2,4}-\d)", btxt):
            _append_part(blk["neighbor_segment_id"], btxt, "context_after_table")

    combined_text = "".join(combined_parts)
    return {
        "sample_id": sid,
        "station": rec["station"],
        "source_doc": rec.get("source_doc", ""),
        "primary_source_text": src,
        "source_text": combined_text,
        "offset_ledger": offset_ledger,
    }


def resolve_provenance(offset_ledger: list[dict[str, Any]], span: tuple[int, int]) -> tuple[str, dict[str, int]]:
    s, e = span
    if s < 0 or e <= s:
        return "", {"start": -1, "end": -1}
    for entry in offset_ledger:
        es, ee = entry["start"], entry["end"]
        if es <= s < ee:
            return entry["segment_id"], {"start": s - es, "end": min(e, ee) - es}
    return offset_ledger[0]["segment_id"], {"start": s, "end": e}


def make_safe_caller(
    watchdog: QuotaWatchdog,
    actor_header: str = "",
    stage2_model_name: str = "",
    stage1_disable_thinking: bool = True,
):
    """构造带配额实时监控、自定义请求头及余额不足即时熔断的 JSON 调用函数，直接注入两阶段流水线。"""
    disable_thinking_state = [stage1_disable_thinking]

    def safe_call_with_retry(
        base_url: str,
        api_key: str,
        model: str,
        system: str,
        user_content: str,
        usage_acc: dict[str, int],
        max_tokens: int = 4096,
        timeout: int = 120,
    ) -> tuple[dict[str, Any], str]:
        endpoint_base = base_url.rstrip("/")
        if endpoint_base.endswith("/beta"):
            endpoint_base = endpoint_base[:-5]
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "User-Agent": "python-urllib/3",
        }
        if actor_header:
            headers["x-openai-actor-authorization"] = actor_header

        is_reasoner = ("reasoner" in model.lower()) or (max_tokens >= 5000)
        last_err = ""
        api_model = model

        for attempt in range(5):
            watchdog.check_before_call()
            if attempt > 0:
                time.sleep(min(2.0 * (2 ** (attempt - 1)), 20.0))
            req_max_tok = max(max_tokens + attempt * 1000, 6144 if is_reasoner else 4096)
            body: dict[str, Any] = {
                "model": model,
                "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": user_content},
                ],
                "max_tokens": req_max_tok,
                "stream": False,
                "response_format": {"type": "json_object"},
                "temperature": 0,
            }
            if disable_thinking_state[0] and ("flash" in model.lower()) and not is_reasoner:
                body["thinking"] = {"type": "disabled"}

            req = urllib.request.Request(
                endpoint_base + "/chat/completions",
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers=headers,
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                api_model = str(data.get("model") or model)
                u = data.get("usage") or {}
                watchdog.record_usage(u)
                for k in ("prompt_tokens", "completion_tokens", "total_tokens", "prompt_cache_hit_tokens", "prompt_cache_miss_tokens"):
                    usage_acc[k] = usage_acc.get(k, 0) + int(u.get(k) or 0)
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
                parsed = json.loads(raw)
                return parsed, api_model
            except urllib.error.HTTPError as he:
                err_body = he.read().decode("utf-8", errors="replace")[:500]
                last_err = f"HTTP {he.code}: {err_body}"
                if he.code in (401, 402) or (he.code in (403, 429) and QUOTA_ERR_PAT.search(err_body) and not RATE_LIMIT_PAT.search(err_body)):
                    watchdog.trigger_stop(f"上游返回配额/余额错误立即熔断 -> {last_err}")
                    raise QuotaPauseError(watchdog.stop_reason) from he
                if he.code == 400 and "thinking" in err_body.lower():
                    disable_thinking_state[0] = False
                    continue
                if he.code == 429:
                    time.sleep(min(4.0 * (attempt + 1), 20.0))
                    continue
            except QuotaPauseError:
                raise
            except Exception as exc:
                last_err = f"{type(exc).__name__}: {exc}"
        raise RuntimeError(f"API call failed after 5 attempts: {last_err}")

    return safe_call_with_retry


def convert_v3_output_to_kg_record(aug_input: dict[str, Any], raw_v3_rec: dict[str, Any], ev3_mod) -> dict[str, Any]:
    validated = ev3_mod.apply_v3_rules_to_twostage(raw_v3_rec, use_rule1=True, use_rule2=True, use_rule3=True)
    comb_txt = aug_input["source_text"]
    ledger = aug_input["offset_ledger"]

    kg_claims = []
    for c in (raw_v3_rec.get("claims") or []):
        ctxt = str(c.get("text") or "").strip()
        st, ed = ev3_mod.find_ws_tolerant(comb_txt, ctxt)
        orig_sid, local_sp = resolve_provenance(ledger, (st, ed))
        kg_claims.append({
            "claim_id": c.get("claim_id"),
            "text": ctxt,
            "claim_type": c.get("claim_type"),
            "polarity": c.get("polarity"),
            "certainty": c.get("certainty"),
            "treatment_status": c.get("treatment_status"),
            "origin_segment_id": orig_sid or aug_input["sample_id"],
            "local_span": local_sp,
        })

    kg_entities = []
    for nt, etp in sorted(validated["entities"]):
        st, ed = ev3_mod.find_ws_tolerant(comb_txt, nt)
        orig_sid, local_sp = resolve_provenance(ledger, (st, ed))
        kg_entities.append({
            "norm_text": nt,
            "surface_text": comb_txt[st:ed] if st >= 0 else nt,
            "entity_type": etp,
            "origin_segment_id": orig_sid or aug_input["sample_id"],
            "local_span": local_sp,
        })

    kg_relations = [
        {"relation_type": rt, "source_key": sk, "target_key": tk}
        for rt, sk, tk in sorted(validated["relations"])
    ]

    return {
        "segment_id": aug_input["sample_id"],
        "station": aug_input["station"],
        "source_doc": aug_input["source_doc"],
        "source_quality": raw_v3_rec.get("source_quality", "usable"),
        "segment_polarity": validated["segment_polarity"],
        "segment_treatment": validated["segment_treatment"],
        "offset_ledger": ledger,
        "kg_claims": kg_claims,
        "kg_entities": kg_entities,
        "kg_relations": kg_relations,
        "raw_twostage": raw_v3_rec,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="三坝 384 段 v3.0 两阶段抽取（多 API + 实时配额防透支暂停）")
    parser.add_argument("--env-file", default="", help="可选：加载外部 .env 配置文件（含 BASE_URL/API_KEY 等）")
    parser.add_argument("--base-url", default="", help="API Base URL")
    parser.add_argument("--api-key-env", default="CCMAX_API_KEY", help="存放 API Key 的环境变量名")
    parser.add_argument("--actor-header", default="", help="可选：x-openai-actor-authorization 请求头")
    parser.add_argument("--stage1-model", default="deepseek-v4.1-flash", help="阶段 0/1 模型名称")
    parser.add_argument("--stage2-model", default="deepseek-v4.1-flash", help="阶段 2 状态与关系推理模型名称")
    parser.add_argument("--few-shot-k", type=int, default=3, help="少样本示例检索条数")
    parser.add_argument("--workers", type=int, default=3, help="并发线程数（配额敏感场景建议 2~4）")
    parser.add_argument("--min-quota-percent", type=float, default=5.0, help="剩余配额百分比低于等于此值时自动安全暂停")
    parser.add_argument("--skip-admin-docs", action="store_true", help="跳过 17+2 份行政/防汛/他站过滤文档（仅跑 325 段有效建图技术语料，节省约 15% 配额）")
    parser.add_argument("--max-segments", type=int, default=0, help="可选：本次最多处理 N 段后安全暂停（0 表示不限制）")
    parser.add_argument("--pilot-page2-cases", action="store_true", help="仅试跑清单第 2 页裂缝与测点案例及 CP3-1656 相关的 5 个关键段落")
    parser.add_argument("--dry-run-context", action="store_true", help="零 API 调用：仅本地检查 384 段上下文拼接效果")
    parser.add_argument("--out-jsonl", default=str(DATA_DIR / "ch02_v3_384_kg_records.jsonl"), help="输出建图记录 JSONL 路径")
    args = parser.parse_args()

    ev3 = load_mod("ev3", SCRIPT_DIR / "eval_ch02_v3.py")
    ts3 = load_mod("ts3", SCRIPT_DIR / "run_ch02_v3_twostage.py")
    if args.env_file:
        load_env_file(Path(args.env_file))
    else:
        try:
            ts3.load_local_env()
        except FileNotFoundError:
            pass

    raw_rows = [json.loads(l) for l in open(FOURLAYER_SRC, encoding="utf-8") if l.strip()]
    rows_3d_all = [r for r in raw_rows if r.get("station") in {"光照", "善泥坡", "普定"}]
    pool_sids = {r["segment_id"] for r in rows_3d_all}
    rows_3d = [r for r in rows_3d_all if r["segment_id"] in PILOT_SEGMENT_IDS] if args.pilot_page2_cases else rows_3d_all

    aug_inputs = [build_augmented_input_for_segment(r, pool_sids) for r in rows_3d]
    aug_cnt = sum(1 for a in aug_inputs if len(a["offset_ledger"]) > 1)
    print(f"Prepared {len(aug_inputs)} segments (context-augmented: {aug_cnt}).", flush=True)

    if args.dry_run_context:
        preview_out = ROOT / "outputs" / "v3_supplement_check" / "01e_第2页案例与跨段指代上下文组装预检.json"
        pilots = [a for a in aug_inputs if a["sample_id"] in PILOT_SEGMENT_IDS]
        preview_out.write_text(json.dumps(pilots, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[Dry-Run OK] Exported {len(pilots)} pilot segments to {preview_out}")
        return

    api_key = os.getenv(args.api_key_env, "") or os.getenv("DEEPSEEK_API_KEY", "") or os.getenv("LLM_API_KEY", "")
    base_url = args.base_url or os.getenv("CCMAX_BASE_URL", "") or os.getenv("LLM_BASE_URL", "") or os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
    actor_header = args.actor_header or os.getenv("CCMAX_ACTOR_HEADER", "")
    if not api_key:
        raise SystemExit(f"未找到 API Key，请设置 {args.api_key_env} 或传入 --env-file。")

    watchdog = QuotaWatchdog(min_quota_percent=args.min_quota_percent)
    # Monkey-patch ts3.call_with_retry with our quota-aware safe caller
    ts3.call_with_retry = make_safe_caller(watchdog, actor_header=actor_header, stage2_model_name=args.stage2_model)

    retriever = ts3.V3FewShotRetriever(GOLD_V3_JSON) if args.few_shot_k > 0 else None
    out_path = Path(args.out_jsonl)
    ckpt_path = out_path.with_suffix(".ckpt.jsonl")

    done_map: dict[str, dict[str, Any]] = {}
    for p in (out_path, ckpt_path):
        if p.exists():
            for ln in p.read_text(encoding="utf-8").splitlines():
                if ln.strip():
                    try:
                        obj = json.loads(ln)
                        done_map[obj["segment_id"]] = obj
                    except Exception:
                        pass
    if done_map:
        print(f"[Resume] Loaded {len(done_map)} completed segments from checkpoint.", flush=True)

    # Optionally mark admin/cross-station docs locally without spending API quota
    admin_skipped = 0
    if args.skip_admin_docs and not args.pilot_page2_cases:
        with ckpt_path.open("a", encoding="utf-8") as cf:
            for a in aug_inputs:
                sid = a["sample_id"]
                if sid in done_map:
                    continue
                dn = a["source_doc"]
                is_adm = any(k in dn for k in ADMIN_DOC_NOISE) or (a["station"] == "光照" and dn in CROSS_STATION_UNDER_GZ)
                if is_adm:
                    rec = {
                        "segment_id": sid,
                        "station": a["station"],
                        "source_doc": dn,
                        "source_quality": "admin_or_cross_station_filtered",
                        "segment_polarity": "no_safety_claim",
                        "segment_treatment": "none",
                        "offset_ledger": a["offset_ledger"],
                        "kg_claims": [],
                        "kg_entities": [],
                        "kg_relations": [],
                        "raw_twostage": {"source_quality": "non_operational_or_noise", "triage_reason": "local_admin_doc_filter"},
                    }
                    done_map[sid] = rec
                    cf.write(json.dumps(rec, ensure_ascii=False) + "\n")
                    admin_skipped += 1
        if admin_skipped:
            print(f"[AdminFilter] Pre-filtered {admin_skipped} admin/cross-station segments (0 API tokens spent).", flush=True)

    pending = [a for a in aug_inputs if a["sample_id"] not in done_map]
    if args.max_segments > 0:
        pending = pending[: args.max_segments]

    print(
        f"[Start] pending={len(pending)}/{len(aug_inputs)} | base_url={base_url} | "
        f"stage1={args.stage1_model} | stage2={args.stage2_model} | workers={args.workers} | min_quota={args.min_quota_percent}%",
        flush=True,
    )

    t0 = time.perf_counter()
    paused_early = False
    completed_this_run = 0
    failed_segs: list[tuple[str, str]] = []

    def _run_one(a: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        watchdog.check_before_call()
        raw_res = ts3.run_twostage_for_sample(
            a, base_url, api_key, args.stage1_model, args.stage2_model, retriever, args.few_shot_k
        )
        kg_rec = convert_v3_output_to_kg_record(a, raw_res, ev3)
        return a, kg_rec

    ckpt_lock = threading.Lock()
    with ckpt_path.open("a", encoding="utf-8") as cf:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futs = {}
            for a in pending:
                if watchdog.stop_event.is_set():
                    paused_early = True
                    break
                futs[pool.submit(_run_one, a)] = a

            for fut in as_completed(futs):
                a = futs[fut]
                try:
                    _, kg_rec = fut.result()
                    with ckpt_lock:
                        done_map[a["sample_id"]] = kg_rec
                        cf.write(json.dumps(kg_rec, ensure_ascii=False) + "\n")
                        cf.flush()
                        completed_this_run += 1
                    q_pct = watchdog.last_quota.get("percent", "?")
                    print(
                        f"  [{completed_this_run}/{len(pending)}] {a['sample_id']} | sq={kg_rec['source_quality']} "
                        f"ents={len(kg_rec['kg_entities'])} rels={len(kg_rec['kg_relations'])} "
                        f"claims={len(kg_rec['kg_claims'])} | quota={q_pct}% | {time.perf_counter()-t0:.1f}s",
                        flush=True,
                    )
                    if watchdog.stop_event.is_set():
                        paused_early = True
                        for rf in futs:
                            rf.cancel()
                        break
                except QuotaPauseError as qe:
                    paused_early = True
                    print(f"  [PAUSED] {qe}", flush=True)
                    for rf in futs:
                        rf.cancel()
                    break
                except Exception as exc:
                    failed_segs.append((a["sample_id"], str(exc)))
                    print(f"  [ERR] {a['sample_id']}: {exc}", flush=True)

    # Write final merged JSONL for all completed segments so far (even if paused early!)
    written = 0
    with out_path.open("w", encoding="utf-8") as f:
        for a in aug_inputs:
            if a["sample_id"] in done_map:
                f.write(json.dumps(done_map[a["sample_id"]], ensure_ascii=False) + "\n")
                written += 1

    status_summary = {
        "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "paused_by_quota_watchdog": paused_early,
        "stop_reason": watchdog.stop_reason,
        "total_target_segments": len(aug_inputs),
        "total_completed_saved": written,
        "completed_this_run": completed_this_run,
        "failed_count": len(failed_segs),
        "failed_segments": failed_segs,
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
        "usage_this_run": watchdog.total_usage,
        "last_quota_snapshot": watchdog.last_quota,
        "out_jsonl": str(out_path),
    }
    status_path = out_path.with_suffix(".status.json")
    status_path.write_text(json.dumps(status_summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n=== RUN SUMMARY ===")
    print(json.dumps(status_summary, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
