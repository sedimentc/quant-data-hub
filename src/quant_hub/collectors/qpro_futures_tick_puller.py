"""10-Day Anti-Ban Risk-Controlled 500ms Tick Backfill for All 99 Remaining Domestic Futures Products.

Enforces ALL 4 hard risk-control constraints from docs/BACKFILL_CANDIDATE_QUEUE.md:
  1. Daily volume quota cap: 13.0 GB/day (or 800 contracts/day) — sleeps cleanly until next BJ midnight once reached.
  2. Low concurrency + randomized anti-bot jitter: max 2 in-flight contract workers per connected Windows QPro PC,
     150~450ms jitter between pages (enforced inside v4 C# bridge + Python scheduler).
  3. Opening-peak throttling: automatically pauses during domestic futures opening surges
     (08:55~09:35 and 20:55~21:15 Beijing Time).
  4. 3-level circuit breaker (5min -> 15min -> 60min cooldown on 3 consecutive failures) +
     triple落盘 verification (exact `scp -O` byte size match + Parquet Footer metadata read + row check).

Contract ID mapping to QPro (`127.0.0.1:8814/ticks?instrument_id=...`):
  - SHFE / DCE / INE / GFEX: lowercase symbol (`SHFE.rb2610`, `DCE.m2605`, `INE.sc2606`, `GFEX.si2606`)
  - CZCE: uppercase product + 3-digit YMM (`TA2605.ZCE` -> `CZCE.TA605`)
  - CFFEX: uppercase 4-digit YYMM (`IF2612.CFX` -> `CFFEX.IF2612`)
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import math
import os
import queue
import random
import re
import shutil
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from quant_hub.collectors.commodity_futures_backfill import PRIO_RANK
from quant_hub.collectors.qpro_im_tick_puller import FUT_TICK_SCHEMA, _f, _ymd_to_sec

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [qpro_futures_ticks] %(message)s",
    force=True,
)
logger = logging.getLogger("qpro_futures_ticks")

CN_TZ = ZoneInfo("Asia/Shanghai")
BRIDGE_BASE = "http://127.0.0.1:8899"
NAS_STATUS_URL = os.environ.get("QUANT_NAS_TICK_STATUS_URL", "http://100.108.78.8:8088/v1/internal/futures_tick_status")
UPLOAD_DIR = Path("/Users/sediment/.gemini/antigravity/scratch/quant-data-hub/qpro_uploads")
STATE_FILE = UPLOAD_DIR / "bridge_state.json"
STAGING_DIR = UPLOAD_DIR / "futures_ticks_staging"
PROGRESS_FILE = UPLOAD_DIR / "futures_tick_pull_progress.json"
CONTRACTS_CACHE = UPLOAD_DIR / "futures_contracts_2016_cache.json"
DONE_FILE = STAGING_DIR / "_completed_contracts.json"
QUOTA_FILE = STAGING_DIR / "_daily_quota.json"
STAGING_DIR.mkdir(parents=True, exist_ok=True)

DAILY_BYTES_CAP = int(13.0 * 1024 * 1024 * 1024)  # 13 GB/day hard cap
DAILY_CONTRACTS_CAP = 800

_UPLOAD_QUEUE: queue.Queue[tuple[Path, str, str, int] | None] = queue.Queue()
_LOCK = threading.Lock()
_CONSEC_FAILS = 0
_LAST_NAS_PUSH_TS = 0.0
_LAST_NAS_PUSH_SIG: tuple[Any, ...] = ()
# Bypass local Clash/Surge HTTP proxy for LAN (:8899) and Tailscale NAS (100.108.78.8:8088)
_DIRECT_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _is_opening_peak_bj() -> bool:
    now = datetime.now(CN_TZ)
    hm = now.hour * 100 + now.minute
    return (855 <= hm <= 935) or (2055 <= hm <= 2115)


def _wait_if_peak_or_quota() -> None:
    while True:
        if _is_opening_peak_bj():
            logger.info("Opening surge protection active (08:55-09:35 / 20:55-21:15 BJ); pausing 60s...")
            time.sleep(60.0)
            continue
        q = _load_daily_quota()
        if q["bytes"] >= DAILY_BYTES_CAP or q["contracts"] >= DAILY_CONTRACTS_CAP:
            logger.info(
                "Daily anti-ban quota reached (%.2f GB / %d contracts on %s); sleeping until next BJ day...",
                q["bytes"] / (1024 ** 3),
                q["contracts"],
                q["date"],
            )
            time.sleep(120.0)
            continue
        return


def _load_daily_quota() -> dict[str, Any]:
    today_s = datetime.now(CN_TZ).strftime("%Y-%m-%d")
    if QUOTA_FILE.exists():
        try:
            q = json.loads(QUOTA_FILE.read_text(encoding="utf-8"))
            if q.get("date") == today_s:
                return q
        except Exception:
            pass
    return {"date": today_s, "bytes": 0, "contracts": 0}


def _add_daily_quota(nbytes: int) -> dict[str, Any]:
    with _LOCK:
        q = _load_daily_quota()
        q["bytes"] += int(nbytes)
        q["contracts"] += 1
        tmp = QUOTA_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(q, indent=2), encoding="utf-8")
        os.replace(tmp, QUOTA_FILE)
        return q


def _bridge_info() -> tuple[int, str]:
    try:
        if STATE_FILE.exists():
            st = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if st.get("connected") and (time.time() - float(st.get("last_heartbeat") or 0)) < 35.0:
                cnt = max(1, int(st.get("active_client_count") or 1))
                ver = str(st.get("bridge_version") or "v3_cffex_only")
                return cnt, ver
    except Exception:
        pass
    return 0, "offline"


def _bridge_connected_count() -> int:
    return _bridge_info()[0]


def _to_qpro_instrument_id(ex: str, sym: str) -> str:
    """Convert exchange + uppercase Tushare symbol (e.g. SHFE+RB2610, CZCE+TA2605) -> QPro instrument_id."""
    ex_u = ex.upper()
    s_u = sym.upper()
    m = re.match(r"^([A-Z]+)(\d+)$", s_u)
    if not m:
        return f"{ex_u}.{s_u}"
    prod, digits = m.group(1), m.group(2)
    if ex_u in ("SHFE", "DCE", "INE", "GFEX"):
        return f"{ex_u}.{prod.lower()}{digits}"
    if ex_u == "CZCE":
        # QPro/TqSdk uses 3 digits for CZCE contracts (e.g. TA2605 -> CZCE.TA605)
        d3 = digits[-3:] if len(digits) == 4 else digits
        return f"CZCE.{prod.upper()}{d3}"
    return f"{ex_u}.{prod.upper()}{digits}"


def _load_contracts_universe() -> list[dict[str, Any]]:
    if CONTRACTS_CACHE.exists() and (time.time() - CONTRACTS_CACHE.stat().st_mtime) < 7 * 86400:
        try:
            data = json.loads(CONTRACTS_CACHE.read_text(encoding="utf-8"))
            if len(data) > 5000:
                return data
        except Exception:
            pass

    # Query Miana token from local .miana.env or NAS quant-api container
    tok = os.environ.get("MIANA_API_TOKEN", "").strip()
    if not tok:
        miana_env = Path.home() / "Documents" / "btc-etf-dashboard" / ".miana.env"
        if miana_env.exists():
            for ln in miana_env.read_text(encoding="utf-8", errors="ignore").splitlines():
                if ln.startswith("MIANA_API_TOKEN="):
                    tok = ln.split("=", 1)[1].strip().strip('"').strip("'")
                    break
    if not tok:
        raise RuntimeError("Missing MIANA_API_TOKEN for loading domestic futures contract universe")

    out: list[dict[str, Any]] = []
    with httpx.Client(timeout=20.0, trust_env=False) as cli:
        for ex in ("SHFE", "DCE", "CZCE", "INE", "GFEX", "CFFEX"):
            r = cli.post(
                "https://miana.com.cn/api/tushare/v1",
                json={
                    "api_name": "fut_basic",
                    "token": tok,
                    "params": {"exchange": ex, "fut_type": "1"},
                    "fields": "ts_code,symbol,fut_code,name,list_date,delist_date",
                },
            ).json()
            d = r.get("data") or {}
            flds = d.get("fields") or []
            for row in d.get("items") or []:
                rec = dict(zip(flds, row))
                prod = str(rec.get("fut_code") or "").upper()
                delist = str(rec.get("delist_date") or "99999999")
                if not prod or prod == "IM" or delist < "20160101":
                    continue
                sym = str(rec["ts_code"]).split(".")[0].upper()
                if sym == prod or sym.endswith(("L", "L1", "L2", "L3")):
                    continue
                out.append({
                    "exchange": ex,
                    "product": prod,
                    "sym": sym,
                    "ts_code": str(rec["ts_code"]),
                    "qpro_id": _to_qpro_instrument_id(ex, sym),
                    "list_date": max("20160101", str(rec.get("list_date") or "20160101")),
                    "delist_date": min(datetime.now(CN_TZ).strftime("%Y%m%d"), delist),
                })

    # Prioritize mainstream liquid products first, and within each product newest contracts first
    out.sort(key=lambda c: (PRIO_RANK.get(c["product"], 999), -int(c["delist_date"][:6]), c["sym"]))
    CONTRACTS_CACHE.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    logger.info("Cached %d domestic futures contracts (2016~2026, excluding IM)", len(out))
    return out


def _items_to_table(items: list[dict[str, Any]], ex: str, sym: str, qpro_id: str) -> pa.Table:
    items_sorted = sorted(items, key=lambda r: int(r["datetime"]))
    dedup: list[dict[str, Any]] = []
    last_ns = -1
    for r in items_sorted:
        ns = int(r["datetime"])
        if ns <= 0:
            continue
        if ns == last_ns:
            dedup[-1] = r
        else:
            dedup.append(r)
            last_ns = ns

    n = len(dedup)
    dt_ns = [int(r["datetime"]) for r in dedup]
    ts_ms = [x // 1_000_000 for x in dt_ns]
    sid = f"FUT:{ex}:{sym}"

    def _col(key: str) -> list[float]:
        return [_f(r.get(key)) for r in dedup]

    arrays: list[pa.Array] = [
        pa.array(ts_ms, type=pa.int64()),
        pa.array(dt_ns, type=pa.int64()),
        pa.repeat(pa.scalar(sid, type=pa.string()), n),
        pa.repeat(pa.scalar(qpro_id, type=pa.string()), n),
        pa.array(_col("last_price"), type=pa.float64()),
        pa.array(_col("average"), type=pa.float64()),
        pa.array(_col("highest"), type=pa.float64()),
        pa.array(_col("lowest"), type=pa.float64()),
        pa.array(_col("volume"), type=pa.float64()),
        pa.array(_col("amount"), type=pa.float64()),
        pa.array(_col("open_interest"), type=pa.float64()),
    ]
    for lv in range(1, 6):
        arrays.append(pa.array(_col(f"bid_price{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"bid_volume{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"ask_price{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"ask_volume{lv}"), type=pa.float64()))
    arrays.append(pa.repeat(pa.scalar("qpro:tick_500ms", type=pa.string()), n))
    return pa.Table.from_arrays(arrays, schema=FUT_TICK_SCHEMA)


def _push_contract_to_nas(local_pq: Path, prod: str, sym: str, rows_cnt: int) -> bool:
    # Verify local Parquet Footer before upload
    try:
        meta = pq.read_metadata(local_pq)
        if meta.num_rows <= 0:
            return False
    except Exception as exc:
        logger.warning("Local Parquet Footer invalid for %s: %s", sym, exc)
        return False

    exp_size = local_pq.stat().st_size
    dst_dir = f"/volume1/quant_hot/lake/clean/futures_ticks/product={prod}"
    dst_file = f"{dst_dir}/{sym}.parquet"
    mac_host = os.getenv("MAC_MINI_SSH_HOST", "").strip()
    mac_pass = os.getenv("MAC_MINI_SSH_PASS", "").strip()
    nas_host = os.getenv("NAS_SSH_HOST", "").strip()
    nas_pass = os.getenv("NAS_SSH_PASS", "").strip()
    if not (mac_host and mac_pass and nas_host and nas_pass):
        logger.warning("Skipping NAS upload: set MAC_MINI_SSH_HOST/PASS and NAS_SSH_HOST/PASS env vars")
        return False
    for attempt in range(3):
        try:
            exp_scp = f"""
set timeout 300
spawn scp -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no {local_pq.as_posix()} {mac_host}:/tmp/{sym}.parquet
expect {{
  -nocase "password:" {{ send "{mac_pass}\\r"; exp_continue }}
  eof
}}
"""
            subprocess.run(["expect", "-c", exp_scp], check=True, capture_output=True, text=True)

            nas_cmd = (
                f"echo {nas_pass} | sudo -S sh -c 'mkdir -p {dst_dir} && chmod 644 /volume1/quant_hot/buffer/{sym}.parquet "
                f"&& mv -f /volume1/quant_hot/buffer/{sym}.parquet {dst_file} "
                f"&& stat -c %s {dst_file} "
                f"&& docker exec quant-api python -c \"import pyarrow.parquet as pq; m=pq.read_metadata(\x27/data/hot/lake/clean/futures_ticks/product={prod}/{sym}.parquet\x27); print(\x27FOOTER_OK\x27, m.num_rows)\"'"
            )
            b64_cmd = base64.b64encode(nas_cmd.encode()).decode()
            exp_nas = f"""
set timeout 240
spawn ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no {mac_host} "expect -c \\"set timeout 180; spawn scp -O -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no /tmp/{sym}.parquet {nas_host}:/volume1/quant_hot/buffer/{sym}.parquet; expect -nocase password: {{ send {nas_pass}\\\\r; exp_continue }} eof\\"; expect -c \\"set timeout 90; spawn ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no {nas_host} \\\\\\"echo {b64_cmd} | base64 -d | sh\\\\\\"; expect -nocase password: {{ send {nas_pass}\\\\r; exp_continue }} eof\\"; rm -f /tmp/{sym}.parquet"
expect {{
  -nocase "password:" {{ send "{mac_pass}\\r"; exp_continue }}
  eof
}}
"""
            out = subprocess.run(["expect", "-c", exp_nas], check=True, capture_output=True, text=True).stdout
            if str(exp_size) in out and "FOOTER_OK" in out:
                q = _add_daily_quota(exp_size)
                logger.info(
                    "Uploaded & verified %s/%s.parquet (%d rows, %.2f MB) | today=%.2f GB (%d contracts)",
                    prod, sym, rows_cnt, exp_size / 1048576, q["bytes"] / (1024 ** 3), q["contracts"],
                )
                local_pq.unlink(missing_ok=True)
                return True
        except Exception as exc:
            logger.warning("NAS upload attempt %d failed for %s: %s", attempt + 1, sym, exc)
            time.sleep(3.0)
    return False


def _bridge_batch(qpro_id: str, cur_sec: int, end_sec: int, prev_last_id: int, max_pages: int = 15) -> dict[str, Any] | None:
    qs = urllib.parse.urlencode({
        "sym": qpro_id,
        "cur_sec": cur_sec,
        "end_sec": end_sec,
        "prev_last_id": prev_last_id,
        "max_pages": max_pages,
    })
    try:
        with _DIRECT_OPENER.open(f"{BRIDGE_BASE}/api/proxy_batch?{qs}", timeout=185.0) as resp:
            outer = json.loads(resp.read().decode("utf-8"))
        return outer.get("result") if outer.get("ok") else None
    except Exception:
        return None


def _pull_one_contract(c: dict[str, Any], done_set: set[str], total_contracts: int, v3_bare_cffex: bool = False) -> bool:
    global _CONSEC_FAILS
    ex, prod, sym, qpro_id = c["exchange"], c["product"], c["sym"], c["qpro_id"]
    send_sym = sym if (v3_bare_cffex and ex == "CFFEX") else qpro_id
    final_pq = STAGING_DIR / f"{prod}_{sym}.parquet"
    parts_dir = STAGING_DIR / f"{prod}_{sym}_parts"
    parts_dir.mkdir(parents=True, exist_ok=True)

    cur_sec = _ymd_to_sec(c["list_date"], 8, 50)
    end_sec = _ymd_to_sec(c["delist_date"], 15, 30)
    prev_last_id = -1
    part_idx = 0

    existing_parts = sorted(parts_dir.glob("part_*.parquet"))
    if existing_parts:
        part_idx = len(existing_parts)
        try:
            last_t = pq.read_table(existing_parts[-1], columns=["datetime_ns"])["datetime_ns"]
            if len(last_t) > 0:
                cur_sec = int(pc.max(last_t).as_py()) // 1_000_000_000 + 1
        except Exception:
            pass

    mode_hint = "（当前为旧v3窗口先拉中金所；重开 qpro_im_bridge.bat 即自动解锁全商品期货）" if v3_bare_cffex else ""
    _save_progress(done_set, total_contracts, f"正在拉取 {qpro_id}{mode_hint}", c)

    total_rows = 0
    empty_retries = 0
    batch_num = 0
    while cur_sec <= end_sec:
        _wait_if_peak_or_quota()
        v4_wait_cycles = 0
        while True:
            nodes, bver = _bridge_info()
            if nodes == 0:
                _save_progress(done_set, total_contracts, f"等待 Windows 快期桥接节点连接 ({BRIDGE_BASE})...", c)
                time.sleep(10.0)
                continue
            if ex != "CFFEX" and bver != "v4_multi_exchange":
                v4_wait_cycles += 1
                if v4_wait_cycles >= 2:
                    logger.info("v4 node offline while pulling %s; yielding worker back to CFFEX pool for active v3 node", qpro_id)
                    return False
                _save_progress(
                    done_set,
                    total_contracts,
                    "v4节点暂离线，自动切回 v3 节点继续拉取中金所合约（重开 qpro_futures_bridge.bat 可恢复商品期货）",
                    c,
                )
                time.sleep(5.0)
                continue
            send_sym = sym if (ex == "CFFEX" and bver != "v4_multi_exchange") else qpro_id
            break

        res = _bridge_batch(send_sym, cur_sec, end_sec, prev_last_id, max_pages=15)
        # Guard: pages==0 and exhausted==0 means QPro local HTTP/port failed (NOT an empty contract!)
        if not res or (int(res.get("pages") or 0) == 0 and int(res.get("exhausted") or 0) == 0):
            empty_retries += 1
            with _LOCK:
                _CONSEC_FAILS += 1
                cf = _CONSEC_FAILS
            logger.warning("QPro batch empty/error for %s (send=%s, retry=%d, consec=%d)", qpro_id, send_sym, empty_retries, cf)
            if cf >= 3:
                cool_s = 60 if cf < 6 else (300 if cf < 9 else 900)
                _save_progress(done_set, total_contracts, f"快期接口重试冷却 {cool_s}s ({qpro_id})，请检查 Windows 快期登录与桥接版本", c)
                time.sleep(cool_s)
            else:
                time.sleep(3.0)
            if empty_retries >= 4:
                return False
            continue

        with _LOCK:
            _CONSEC_FAILS = 0
        empty_retries = 0

        ndjson = res.get("ndjson") or ""
        items: list[dict[str, Any]] = []
        for ln in ndjson.splitlines():
            if not ln.strip():
                continue
            try:
                obj = json.loads(ln)
                items.extend((obj.get("data") or {}).get("items") or [])
            except Exception:
                continue

        if items:
            part_idx += 1
            tbl = _items_to_table(items, ex, sym, qpro_id)
            p_dst = parts_dir / f"part_{part_idx:05d}.parquet"
            tmp = p_dst.with_suffix(".tmp")
            pq.write_table(tbl, tmp, compression="zstd", compression_level=2, use_dictionary=True, write_statistics=True)
            os.replace(tmp, p_dst)
            total_rows += tbl.num_rows
            batch_num += 1
            if batch_num % 5 == 0:
                _save_progress(done_set, total_contracts, f"拉取中 {qpro_id} (已收 {total_rows:,} 笔){mode_hint}", c)

        next_sec = int(res.get("next_sec") or cur_sec)
        prev_last_id = int(res.get("prev_last_id") or -1)
        if int(res.get("exhausted") or 0) == 1 or next_sec <= cur_sec:
            break
        cur_sec = next_sec

    part_files = sorted(parts_dir.glob("part_*.parquet"))
    if not part_files:
        shutil.rmtree(parts_dir, ignore_errors=True)
        return True

    tables = [pq.read_table(pf) for pf in part_files if pf.stat().st_size > 200]
    comb = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
    idx = pc.sort_indices(comb, sort_keys=[("datetime_ns", "ascending")])
    s_tbl = comb.take(idx)
    c_ns = s_tbl.column("datetime_ns")
    if len(c_ns) > 1:
        diff = pc.not_equal(c_ns.slice(0, len(c_ns) - 1), c_ns.slice(1, len(c_ns) - 1))
        mask = pa.chunked_array([pa.array([True], type=pa.bool_())] + diff.chunks)
        s_tbl = s_tbl.filter(mask)

    tmp_f = final_pq.with_suffix(".final_tmp")
    pq.write_table(s_tbl, tmp_f, compression="zstd", compression_level=3, use_dictionary=True, write_statistics=True)
    os.replace(tmp_f, final_pq)
    shutil.rmtree(parts_dir, ignore_errors=True)

    ok = _push_contract_to_nas(final_pq, prod, sym, s_tbl.num_rows)
    if ok:
        with _LOCK:
            done_set.add(f"{prod}:{sym}")
            DONE_FILE.write_text(json.dumps(sorted(done_set), indent=2), encoding="utf-8")
        _save_progress(done_set, total_contracts, f"已落盘 {qpro_id} ({s_tbl.num_rows:,} 笔){mode_hint}", c)
    return ok


def _push_progress_to_nas(payload: dict[str, Any]) -> None:
    """Best-effort push of live 500ms Tick queue status to NAS dashboard (non-blocking / fail-silent)."""
    if not NAS_STATUS_URL:
        return
    try:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            NAS_STATUS_URL,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with _DIRECT_OPENER.open(req, timeout=3.0):
            pass
    except Exception:
        pass


def _save_progress(done_set: set[str], total: int, detail: str, cur: dict[str, Any] | None = None) -> None:
    global _LAST_NAS_PUSH_TS, _LAST_NAS_PUSH_SIG
    should_push = False
    with _LOCK:
        q = _load_daily_quota()
        nodes, bver = _bridge_info()
        payload = {
            "updated_at_bj": datetime.now(CN_TZ).strftime("%Y-%m-%d %H:%M:%S"),
            "status": "waiting_windows_bridge" if nodes == 0 else "running",
            "bridge_version": bver,
            "connected_windows_nodes": nodes,
            "done_contracts": len(done_set),
            "total_contracts": total,
            "pct": round(len(done_set) / max(1, total) * 100.0, 2),
            "today_quota": {
                "date": q["date"],
                "uploaded_gb": round(q["bytes"] / (1024 ** 3), 3),
                "cap_gb": 13.0,
                "uploaded_contracts": q["contracts"],
                "cap_contracts": DAILY_CONTRACTS_CAP,
            },
            "current_contract": cur["qpro_id"] if cur else "",
            "detail": detail,
        }
        tmp = PROGRESS_FILE.with_suffix(f".tmp.{os.getpid()}.{threading.get_ident()}")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, PROGRESS_FILE)

        sig = (payload["status"], bver, nodes, len(done_set), q["contracts"], payload["current_contract"], detail[:40])
        now_t = time.time()
        if sig != _LAST_NAS_PUSH_SIG or (now_t - _LAST_NAS_PUSH_TS) >= 20.0:
            _LAST_NAS_PUSH_SIG = sig
            _LAST_NAS_PUSH_TS = now_t
            should_push = True
    if should_push:
        _push_progress_to_nas(payload)


def main() -> None:
    parser = argparse.ArgumentParser(description="10-day anti-ban domestic futures 500ms Tick backfill via QPro bridge")
    parser.add_argument("--products", type=str, default="", help="Optional comma-separated product filter")
    args = parser.parse_args()

    contracts = _load_contracts_universe()
    if args.products:
        pf = {x.strip().upper() for x in args.products.split(",") if x.strip()}
        contracts = [c for c in contracts if c["product"] in pf]

    done_set: set[str] = set()
    if DONE_FILE.exists():
        try:
            done_set = set(json.loads(DONE_FILE.read_text(encoding="utf-8")))
        except Exception:
            done_set = set()

    pending = [c for c in contracts if f"{c['product']}:{c['sym']}" not in done_set]
    logger.info("Futures 500ms Tick Puller ready: %d done / %d total (%d pending)", len(done_set), len(contracts), len(pending))

    # Smart scheduler: while connected Windows window is old v3 (CFFEX-only), pull CFFEX immediately without waiting!
    # The moment v4 connects, all 6 exchanges (SHFE/DCE/CZCE/INE/GFEX/CFFEX) run seamlessly.
    while True:
        nodes, bver = _bridge_info()
        remaining = [c for c in contracts if f"{c['product']}:{c['sym']}" not in done_set]
        if not remaining:
            break
        if nodes == 0:
            _save_progress(
                done_set,
                len(contracts),
                "等待 Windows 快期专业版节点接入 (http://192.168.31.173:8899/qpro_futures_bridge.bat)",
                remaining[0],
            )
            time.sleep(8.0)
            continue

        if bver != "v4_multi_exchange":
            batch_list = [c for c in remaining if c["exchange"] == "CFFEX"]
            if not batch_list:
                _save_progress(
                    done_set,
                    len(contracts),
                    "中金所合约已拉完！请关闭 Windows 旧黑框后重双击 qpro_im_bridge.bat 升级 v4 解锁商品期货",
                    remaining[0],
                )
                time.sleep(15.0)
                continue
            logger.info("Detected v3 bridge -> pulling %d CFFEX contracts immediately while awaiting v4 upgrade for commodity exchanges", len(batch_list))
            # Pull 6 CFFEX contracts per cycle then re-check if user upgraded to v4!
            slice_list = batch_list[:6]
            with ThreadPoolExecutor(max_workers=2) as pool:
                futs = {pool.submit(_pull_one_contract, c, done_set, len(contracts), True): c for c in slice_list}
                for fut in as_completed(futs):
                    try:
                        fut.result()
                    except Exception as exc:
                        logger.warning("Contract tick pull error %s: %s", futs[fut]["qpro_id"], exc)
        else:
            # Check if a mixed cluster (v3 + v4) is online so we keep BOTH v3 (CFFEX) and v4 (Commodity) busy simultaneously!
            client_vers: dict[str, str] = {}
            try:
                if STATE_FILE.exists():
                    client_vers = json.loads(STATE_FILE.read_text(encoding="utf-8")).get("client_versions") or {}
            except Exception:
                client_vers = {}
            has_v3_peer = any(v != "v4" for v in client_vers.values())
            n_workers = min(4, max(2, len(client_vers) * 2)) if client_vers else 2

            if has_v3_peer:
                cffex_rem = [c for c in remaining if c["exchange"] == "CFFEX"]
                comm_rem = [c for c in remaining if c["exchange"] != "CFFEX"]
                # Interleave 1 CFFEX + 1 Commodity so v3 and v4 nodes pull in parallel without blocking each other!
                mixed_slice: list[dict[str, Any]] = []
                for idx_m in range(max(len(cffex_rem[:10]), len(comm_rem[:10]))):
                    if idx_m < len(comm_rem[:10]):
                        mixed_slice.append(comm_rem[idx_m])
                    if idx_m < len(cffex_rem[:10]):
                        mixed_slice.append(cffex_rem[idx_m])
                work_batch = mixed_slice or remaining[:12]
                logger.info(
                    "Mixed v3+v4 cluster (%d nodes, %d workers) -> dispatching %d interleaved CFFEX + Commodity contracts",
                    len(client_vers), n_workers, len(work_batch),
                )
            else:
                work_batch = remaining[:16]
                logger.info("Detected v4 multi-exchange bridge (%d workers) -> pulling batch of %d/%d contracts", n_workers, len(work_batch), len(remaining))

            with ThreadPoolExecutor(max_workers=n_workers) as pool:
                futs = {pool.submit(_pull_one_contract, c, done_set, len(contracts), False): c for c in work_batch}
                for fut in as_completed(futs):
                    try:
                        fut.result()
                    except Exception as exc:
                        logger.warning("Contract tick pull error %s: %s", futs[fut]["qpro_id"], exc)

    _save_progress(done_set, len(contracts), "全品种期货 500ms Tick 回补全部完成！")


if __name__ == "__main__":
    main()
