# -*- coding: utf-8 -*-
"""
三座混凝土坝 384 段（含第 2 页裂缝案例邻接布置段与附表）v3.0 两阶段解耦抽取与建图记录转换管线（多 API 兼容版）。

设计要点（严格对应《三座混凝土坝全量建图与补充核查清单》第 1、4 项）：
1. 支持任意 OpenAI 兼容接口（官方 DeepSeek、硅基流动 SiliconFlow、阿里云百炼 DashScope、火山方舟 Ark、本地 vLLM 等）：
   通过 `--base-url`、`--api-key-env`、`--stage1-model`、`--stage2-model` 灵活切换；
2. 解决跨段上下文与附表读取问题：
   当段落存在跨段指代（“该条裂缝”“上述缺陷缝”“详见表 X”）、缺主语或属于监测布置汇总段时，
   自动从 `context_before`、`context_after` 及 `全库问答索引.db` 拼入紧邻前文布置段与附表（如 seg_586/587/589/590、附表 4.5-3），
   并对辅助上下文标注段落来源 ID，确保不篡改当前段原文偏移；
3. 支持 `--pilot-page2-cases` 小规模试跑模式（仅跑第 2 页 6 条内部裂缝及普定 4#/21# 裂缝相关的 6 个关键段落，约消耗 3~5 万 tokens），
   验证上下文、表格及测点编号读取无误后，再开启全量 384 段处理（自带 `.ckpt.jsonl` 断点续跑）；
4. 自动将输出的陈述（claims）、实体（entities）和关系（relations）转换为建图程序可直接读取的标准化记录 JSONL，
   完整保留 `source_doc`、`segment_id`、`chunk_index` 及原文精确字符区间 `span: {start, end}`。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import importlib.util

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent.parent
DATA_DIR = SCRIPT_DIR / "data"
IDX_DB = ROOT / "知识图谱" / "大坝缺陷知识图谱推理成果" / "知识图谱问答智能体" / "全库问答索引.db"
FOURLAYER_SRC = DATA_DIR / "ch02_full_source_fourlayer.jsonl"
GOLD_V3_JSON = DATA_DIR / "ch02_extraction_gold_3dams_v3_clean.json"

CROSS_SEG_TRIGGER_PAT = re.compile(
    r"该条裂缝|该裂缝|上述.{0,8}(?:裂缝|缺陷|部位|测点)|详见表|见表\s*\d|见附表|如表\s*\d|由图表可知|特征值统计见表|埋设位置详见"
)

PILOT_SEGMENT_IDS = {
    "0bcbd3e8_aa09aa43_seg_588",  # 光照二次定检监测报告：6条内部缺陷缝与9支测缝计核心段（需拼seg_586/587/589/590）
    "31576a21_5d458b50_seg_421",  # 光照监测系统诊断报告：6条垫层缺陷缝与9支裂缝计布置段
    "40ad5fb6_c2837d4c_seg_194",  # 光照2024年第4期月报：表3.2.1-13内部缺陷缝观测成果表
    "e5561edb_2aa580e0_seg_323",  # 普定五次定检报告：21#贯穿性裂缝（CP3-1656记录甲）
    "e5561edb_2aa580e0_seg_325",  # 普定五次定检报告：4.1.3节4#裂缝“该条裂缝局部存在两处微弱渗水”（CP3-1656记录乙）
}


def load_mod(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch_neighbor_segments_from_db(seg_id: str, radius: int = 2) -> list[tuple[str, str]]:
    """从全库问答索引 SQLite 中按段落序号回查前后相邻段落（例如 seg_588 自动补齐 seg_586..seg_590）。"""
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


def build_augmented_input_for_segment(rec: dict[str, Any]) -> dict[str, Any]:
    """为存在跨段指代或附表引用的段落构建带溯源标记的辅助上下文，同时严格保持主段落文本独立定位。"""
    sid = rec["segment_id"]
    src = (rec.get("source_text") or "").strip()
    need_ctx = bool(CROSS_SEG_TRIGGER_PAT.search(src)) or sid in PILOT_SEGMENT_IDS or len(src) < 120

    aux_blocks: list[dict[str, str]] = []
    if need_ctx:
        db_neighbors = fetch_neighbor_segments_from_db(sid, radius=2)
        if db_neighbors:
            for n_sid, n_txt in db_neighbors:
                aux_blocks.append({"neighbor_segment_id": n_sid, "text": n_txt})
        else:
            for idx, cb in enumerate(rec.get("context_before") or []):
                if cb and cb.strip():
                    aux_blocks.append({"neighbor_segment_id": f"{sid}::cb_{idx}", "text": cb.strip()})
            for idx, ca in enumerate(rec.get("context_after") or []):
                if ca and ca.strip():
                    aux_blocks.append({"neighbor_segment_id": f"{sid}::ca_{idx}", "text": ca.strip()})

    # 若相邻段包含完整测点埋设表或布置句（如 seg_586/587/589/590），拼入联合可定位文本块供抽取，并记录各子块对应的真实 segment_id 与偏移映射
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

    # 只把含显式测点/高程/表格的紧邻布置段并入可定位窗口，避免引入无关长段落增加 token 开销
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
    """将联合窗口中的字符区间还原回所属的精确原始 segment_id 与段内局部字符偏移。"""
    s, e = span
    if s < 0 or e <= s:
        return "", {"start": -1, "end": -1}
    for entry in offset_ledger:
        es, ee = entry["start"], entry["end"]
        if es <= s < ee:
            return entry["segment_id"], {"start": s - es, "end": min(e, ee) - es}
    return offset_ledger[0]["segment_id"], {"start": s, "end": e}


def convert_v3_output_to_kg_record(aug_input: dict[str, Any], raw_v3_rec: dict[str, Any], ev3_mod) -> dict[str, Any]:
    """将两阶段输出的陈述、实体、关系经规则一～三校验后，转换为建图程序直接可用的带出处与原文位置记录。"""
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
    parser = argparse.ArgumentParser(description="三坝 384 段 v3.0 两阶段抽取与建图记录转换（支持任意 OpenAI 兼容 API）")
    parser.add_argument("--base-url", default="", help="API Base URL（留空则读环境变量 LLM_BASE_URL 或 DEEPSEEK_BASE_URL）")
    parser.add_argument("--api-key-env", default="DEEPSEEK_API_KEY", help="存放 API Key 的环境变量名（如 SILICONFLOW_API_KEY、DASHSCOPE_API_KEY）")
    parser.add_argument("--stage1-model", default="deepseek-chat", help="阶段 0/1 模型名称")
    parser.add_argument("--stage2-model", default="deepseek-reasoner", help="阶段 2 状态与关系推理模型名称")
    parser.add_argument("--few-shot-k", type=int, default=3, help="少样本示例检索条数")
    parser.add_argument("--workers", type=int, default=6, help="并发线程数")
    parser.add_argument("--pilot-page2-cases", action="store_true", help="仅试跑清单第 2 页裂缝与测点案例及 CP3-1656 相关的 5 个关键段落")
    parser.add_argument("--dry-run-context", action="store_true", help="零 API 调用：仅本地检查 384 段上下文拼接与第 2 页案例段落组装效果")
    parser.add_argument("--out-jsonl", default=str(DATA_DIR / "ch02_v3_384_kg_records.jsonl"), help="输出建图记录 JSONL 路径")
    args = parser.parse_args()

    ev3 = load_mod("ev3", SCRIPT_DIR / "eval_ch02_v3.py")
    ts3 = load_mod("ts3", SCRIPT_DIR / "run_ch02_v3_twostage.py")
    ts3.load_local_env()

    raw_rows = [json.loads(l) for l in open(FOURLAYER_SRC, encoding="utf-8") if l.strip()]
    rows_3d = [r for r in raw_rows if r.get("station") in {"光照", "善泥坡", "普定"}]
    if args.pilot_page2_cases:
        rows_3d = [r for r in rows_3d if r["segment_id"] in PILOT_SEGMENT_IDS]

    aug_inputs = [build_augmented_input_for_segment(r) for r in rows_3d]
    aug_cnt = sum(1 for a in aug_inputs if len(a["offset_ledger"]) > 1)
    print(f"Prepared {len(aug_inputs)} segments (context-augmented segments: {aug_cnt}).")

    if args.dry_run_context:
        preview_out = ROOT / "outputs" / "v3_supplement_check" / "01e_第2页案例与跨段指代上下文组装预检.json"
        pilots = [a for a in aug_inputs if a["sample_id"] in PILOT_SEGMENT_IDS]
        preview_out.write_text(json.dumps(pilots, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"[Dry-Run OK] Exported {len(pilots)} pilot context-assembled segments to {preview_out}")
        return

    api_key = os.getenv(args.api_key_env, "") or os.getenv("LLM_API_KEY", "")
    base_url = args.base_url or os.getenv("LLM_BASE_URL", "") or os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
    if not api_key:
        raise SystemExit(f"未找到 API Key，请设置环境变量 {args.api_key_env} 或传入对应参数。")

    retriever = ts3.V3FewShotRetriever(GOLD_V3_JSON) if args.few_shot_k > 0 else None
    out_path = Path(args.out_jsonl)
    ckpt_path = out_path.with_suffix(".ckpt.jsonl")

    done_map: dict[str, dict[str, Any]] = {}
    for p in (out_path, ckpt_path):
        if p.exists():
            for ln in p.read_text(encoding="utf-8").splitlines():
                if ln.strip():
                    obj = json.loads(ln)
                    done_map[obj["segment_id"]] = obj
    if done_map:
        print(f"Resumed {len(done_map)}/{len(aug_inputs)} completed segments.")

    pending = [a for a in aug_inputs if a["sample_id"] not in done_map]
    t0 = time.perf_counter()
    with ckpt_path.open("a", encoding="utf-8") as cf:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futs = {
                pool.submit(
                    ts3.run_twostage_for_sample,
                    a, base_url, api_key, args.stage1_model, args.stage2_model, retriever, args.few_shot_k,
                ): a
                for a in pending
            }
            for idx, fut in enumerate(as_completed(futs), 1):
                a = futs[fut]
                raw_res = fut.result()
                kg_rec = convert_v3_output_to_kg_record(a, raw_res, ev3)
                done_map[a["sample_id"]] = kg_rec
                cf.write(json.dumps(kg_rec, ensure_ascii=False) + "\n")
                cf.flush()
                if idx % 10 == 0 or idx == len(pending):
                    print(f"[{idx}/{len(pending)}] {a['sample_id']} -> ents={len(kg_rec['kg_entities'])} rels={len(kg_rec['kg_relations'])} ({time.perf_counter()-t0:.1f}s)")

    with out_path.open("w", encoding="utf-8") as f:
        for a in aug_inputs:
            f.write(json.dumps(done_map[a["sample_id"]], ensure_ascii=False) + "\n")
    print(f"Saved {len(aug_inputs)} KG-ready extraction records to {out_path}")


if __name__ == "__main__":
    main()
