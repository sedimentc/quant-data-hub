"""Full-Market Daily Incremental Catch-Up & Continuous Sync Engine (All Assets: 1d + 1m).

Closes ALL daily staleness gaps across the entire lake:
  1. Equities Full-Market 1d (`eq_cn`, `eq_hk`, `eq_us` + `eq_cn` adj_factors) via Miana bulk `trade_date` endpoints
     (~59,300 stocks caught up to latest trading day in ~30 seconds!).
  2. US Core 700 1m (`eq_us`) via Yahoo Finance Cookie+Crumb rolling sync.
  3. HK & CN Existing 1m (`eq_hk`, `eq_cn`) incremental tail sync via Miana `hk_mins` / `stk_mins`.
  4. Crypto ALL 17 Venues 1d incremental catch-up (Binance + OKX/Bybit/Gate/Bitget/MEXC/Coinbase/Deribit/HL/dYdX/GMX).
  5. Crypto ALL 17 Venues 1m incremental catch-up (Binance Vision + Tier-2 CEX/Perp-DEX recent tail merge).
  6. Domestic Futures ALL downloaded products 1d incremental sync via Miana `fut_daily(trade_date, exchange)` (6 calls/day).
"""

from __future__ import annotations

import argparse
import gc
import json
import logging
import math
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from quant_hub.collectors.commodity_futures_backfill import _build_main_mapping_and_continuous_1d
from quant_hub.collectors.crypto_kline_universe import _atomic_write_table, _dedup_sort_table
from quant_hub.collectors.csi1000_backfill import (
    FUT_1M_EXT_SCHEMA,
    FUT_DAILY_EXT_SCHEMA,
    _rows_to_1m_fut_ext_table,
)
from quant_hub.collectors.phase1_and_queue_runner import (
    _rows_to_1m_std_table,
    _ts_call,
    sync_binance_1m_recent_days,
    sync_us_core_1m_yahoo,
)
from quant_hub.collectors.tier1_equities_full_backfill import ADJ_FACTOR_SCHEMA, _miana_call
from quant_hub.collectors.tier2_multi_exchange_klines import (
    _1d_path,
    _1m_year_path,
    _load_universe_priority,
    _make_client,
    _req_json,
    _rows_to_1d_table,
    _rows_to_1m_table,
    discover_all_catalogs,
)
from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [full_daily_sync] %(message)s", force=True)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("full_daily_sync")

CN_TZ = ZoneInfo("Asia/Shanghai")


def _f(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    try:
        x = float(v)
        return default if (math.isnan(x) or math.isinf(x)) else x
    except Exception:
        return default


class SyncTracker:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "initializing",
            "stages": {},
        }
        self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "") -> None:
        with self._lock:
            now = datetime.now(timezone.utc).isoformat()
            self.state["updated_at_utc"] = now
            self.state["current_stage"] = stage
            self.state["stages"][stage] = {
                "done": done,
                "total": total,
                "pct": round(done / total * 100.0, 1) if total > 0 else 100.0,
                "detail": detail,
                "updated_at_utc": now,
            }
            self._flush()

    def finish(self) -> None:
        with self._lock:
            self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
            self.state["status"] = "completed"
            self.state["current_stage"] = "done"
            self._flush()

    def _flush(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)


def _merge_dedup_1d_by_sid_date(old_path: Path, new_tbl: pa.Table, schema: pa.Schema) -> pa.Table:
    import polars as pl

    if new_tbl.schema != schema:
        new_tbl = new_tbl.cast(schema)
    if not (old_path.exists() and old_path.stat().st_size > 200):
        return new_tbl
    df_old = pl.read_parquet(old_path)
    df_new = pl.from_arrow(new_tbl)
    df_merged = (
        pl.concat([df_old, df_new], how="diagonal_relaxed")
        .unique(subset=["sid", "trade_date"], keep="last")
        .sort(["sid", "trade_date"])
    )
    merged = df_merged.to_arrow()
    if merged.schema != schema:
        merged = merged.cast(schema)
    return merged


def _merge_write_1d_by_sid_date(old_path: Path, new_tbl: pa.Table, schema: pa.Schema) -> None:
    """Memory-safe merge+dedup+atomic write using DuckDB out-of-core streaming for large parquet files."""
    if new_tbl.schema != schema:
        new_tbl = new_tbl.cast(schema)
    old_path.parent.mkdir(parents=True, exist_ok=True)
    if not (old_path.exists() and old_path.stat().st_size > 200):
        _atomic_write_table(new_tbl, old_path)
        return
    # Small files (< 2 MB): fast in-memory path
    if old_path.stat().st_size < 2 * 1024 * 1024:
        merged = _merge_dedup_1d_by_sid_date(old_path, new_tbl, schema)
        _atomic_write_table(merged, old_path)
        del merged
        return

    # Large files (e.g. US 2.17M-row / CN 1.24M-row full-year files): DuckDB bounded-memory streaming merge
    tmp_new = old_path.with_suffix(".new.tmp.parquet")
    tmp_out = old_path.with_suffix(".out.tmp.parquet")
    cols_sql = ", ".join(f'"{name}"' for name in schema.names)
    try:
        pq.write_table(new_tbl, tmp_new, compression="zstd", compression_level=3)
        del new_tbl
        gc.collect()
        con = duckdb.connect(database=":memory:")
        try:
            con.execute("SET memory_limit='600MB'")
            con.execute("SET threads=2")
            con.execute("SET preserve_insertion_order=false")
            old_esc = str(old_path).replace("'", "''")
            new_esc = str(tmp_new).replace("'", "''")
            out_esc = str(tmp_out).replace("'", "''")
            con.execute(
                f"""
                COPY (
                    SELECT {cols_sql}
                    FROM (
                        SELECT {cols_sql}, 0 AS _ord FROM read_parquet('{old_esc}')
                        UNION ALL
                        SELECT {cols_sql}, 1 AS _ord FROM read_parquet('{new_esc}')
                    )
                    QUALIFY row_number() OVER (PARTITION BY sid, trade_date ORDER BY _ord DESC) = 1
                    ORDER BY sid, trade_date
                ) TO '{out_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )
        finally:
            con.close()
        os.replace(tmp_out, old_path)
    finally:
        tmp_new.unlink(missing_ok=True)
        tmp_out.unlink(missing_ok=True)
        gc.collect()


def _max_trade_date(pq_path: Path) -> date | None:
    if not (pq_path.exists() and pq_path.stat().st_size > 200):
        return None
    try:
        col = pq.read_table(pq_path, columns=["trade_date"])["trade_date"]
        if len(col) == 0:
            return None
        val = pc.max(col).as_py()
        if isinstance(val, datetime):
            return val.date()
        return val
    except Exception:
        return None


def _missing_weekdays(last_d: date | None, today_d: date, default_lookback: int = 14) -> list[date]:
    start_d = (last_d + timedelta(days=1)) if last_d else (today_d - timedelta(days=default_lookback))
    out: list[date] = []
    cur = start_d
    while cur <= today_d:
        if cur.weekday() < 5:
            out.append(cur)
        cur += timedelta(days=1)
    return out


# ---------------------------------------------------------------------------
# 1. Full-Market Equities 1d Incremental (CN + HK + US + CN adj_factor)
# ---------------------------------------------------------------------------

def sync_all_equities_1d_incremental(tracker: SyncTracker | None = None) -> dict[str, Any]:
    s = get_settings()
    token = s.miana_api_token
    if not token:
        logger.warning("Missing MIANA_API_TOKEN; skipping full equities 1d sync")
        return {}
    today_d = datetime.now(CN_TZ).date()
    yr = today_d.year
    summary: dict[str, Any] = {}

    with httpx.Client(timeout=30.0, trust_env=False) as cli:
        # 1A. China A-Shares (daily + adj_factor)
        cn_1d = s.clean_dir / "bars_1d" / "asset=eq_cn" / f"year={yr:04d}.parquet"
        cn_adj = s.clean_dir / "adj_factors" / "asset=eq_cn" / f"year={yr:04d}.parquet"
        cn_last = _max_trade_date(cn_1d)
        cn_days = _missing_weekdays(cn_last, today_d, default_lookback=14)
        cn_bars, cn_adjs = [], []
        for idx, d in enumerate(cn_days, 1):
            ds = d.strftime("%Y%m%d")
            d_rows = _miana_call(cli, token, "daily", {"trade_date": ds})
            for r in d_rows:
                if r.get("close") is None:
                    continue
                c_v = float(r["close"])
                o_v = float(r["open"]) if r.get("open") is not None else c_v
                cn_bars.append({
                    "trade_date": d,
                    "sid": f"EQ:CN:{r['ts_code']}",
                    "open": o_v,
                    "high": float(r["high"]) if r.get("high") is not None else max(o_v, c_v),
                    "low": float(r["low"]) if r.get("low") is not None else min(o_v, c_v),
                    "close": c_v,
                    "volume": float(r.get("vol") or 0.0) * 100.0,
                    "turnover": float(r.get("amount") or 0.0) * 1000.0,
                    "currency": "CNY",
                    "adj_method": "bfq",
                    "source": "miana_cn_daily",
                })
            a_rows = _miana_call(cli, token, "adj_factor", {"trade_date": ds})
            for r in a_rows:
                if r.get("adj_factor") is not None:
                    cn_adjs.append({
                        "trade_date": d,
                        "sid": f"EQ:CN:{r['ts_code']}",
                        "adj_factor": float(r["adj_factor"]),
                        "source": "miana_adj_factor",
                    })
            if tracker:
                tracker.update("eq_cn_1d", idx, max(1, len(cn_days)), f"A股日K补齐 {ds} (+{len(cn_bars):,}行)")
        cn_added = len(cn_bars)
        if cn_bars:
            _merge_write_1d_by_sid_date(cn_1d, pa.Table.from_pylist(cn_bars, schema=BARS_1D_SCHEMA), BARS_1D_SCHEMA)
            cn_bars.clear()
        if cn_adjs:
            _merge_write_1d_by_sid_date(cn_adj, pa.Table.from_pylist(cn_adjs, schema=ADJ_FACTOR_SCHEMA), ADJ_FACTOR_SCHEMA)
            cn_adjs.clear()
        gc.collect()
        summary["eq_cn"] = {"days_checked": len(cn_days), "rows_added": cn_added, "max_date": str(_max_trade_date(cn_1d))}
        logger.info("CN full 1d sync done: %s", summary["eq_cn"])

        # 1B. HK Equities (hk_daily)
        hk_1d = s.clean_dir / "bars_1d" / "asset=eq_hk" / f"year={yr:04d}_full.parquet"
        hk_last = _max_trade_date(hk_1d)
        hk_days = _missing_weekdays(hk_last, today_d, default_lookback=14)
        hk_bars = []
        for idx, d in enumerate(hk_days, 1):
            ds = d.strftime("%Y%m%d")
            offset = 0
            while True:
                rows = _miana_call(cli, token, "hk_daily", {"trade_date": ds, "offset": offset, "limit": 8000})
                if not rows:
                    break
                for r in rows:
                    if r.get("close") is None:
                        continue
                    c_v = float(r["close"])
                    o_v = float(r["open"]) if r.get("open") is not None else c_v
                    code = str(r["ts_code"]).replace(".HK", "").zfill(5)
                    hk_bars.append({
                        "trade_date": d,
                        "sid": f"EQ:HKEX:{code}",
                        "open": o_v,
                        "high": float(r["high"]) if r.get("high") is not None else max(o_v, c_v),
                        "low": float(r["low"]) if r.get("low") is not None else min(o_v, c_v),
                        "close": c_v,
                        "volume": float(r.get("vol") or 0.0),
                        "turnover": float(r.get("amount") or 0.0),
                        "currency": "HKD",
                        "adj_method": "bfq",
                        "source": "miana_hk_daily",
                    })
                if len(rows) < 8000:
                    break
                offset += 8000
            if tracker:
                tracker.update("eq_hk_1d", idx, max(1, len(hk_days)), f"港股日K补齐 {ds} (+{len(hk_bars):,}行)")
        hk_added = len(hk_bars)
        if hk_bars:
            _merge_write_1d_by_sid_date(hk_1d, pa.Table.from_pylist(hk_bars, schema=BARS_1D_SCHEMA), BARS_1D_SCHEMA)
            hk_bars.clear()
        gc.collect()
        summary["eq_hk"] = {"days_checked": len(hk_days), "rows_added": hk_added, "max_date": str(_max_trade_date(hk_1d))}
        logger.info("HK full 1d sync done: %s", summary["eq_hk"])

        # 1C. US Equities (us_daily)
        us_1d = s.clean_dir / "bars_1d" / "asset=eq_us" / f"year={yr:04d}_full.parquet"
        us_last = _max_trade_date(us_1d)
        us_days = _missing_weekdays(us_last, today_d, default_lookback=14)
        us_bars = []
        for idx, d in enumerate(us_days, 1):
            ds = d.strftime("%Y%m%d")
            offset = 0
            while True:
                rows = _miana_call(cli, token, "us_daily", {"trade_date": ds, "offset": offset, "limit": 8000})
                if not rows:
                    break
                for r in rows:
                    if r.get("close") is None:
                        continue
                    c_v = float(r["close"])
                    o_v = float(r["open"]) if r.get("open") is not None else c_v
                    tkr = str(r["ts_code"]).upper().strip()
                    us_bars.append({
                        "trade_date": d,
                        "sid": f"EQ:US:{tkr}",
                        "open": o_v,
                        "high": float(r["high"]) if r.get("high") is not None else max(o_v, c_v),
                        "low": float(r["low"]) if r.get("low") is not None else min(o_v, c_v),
                        "close": c_v,
                        "volume": float(r.get("vol") or 0.0),
                        "turnover": float(r.get("amount") or 0.0),
                        "currency": "USD",
                        "adj_method": "bfq",
                        "source": "miana_us_daily",
                    })
                if len(rows) < 8000:
                    break
                offset += 8000
            if tracker:
                tracker.update("eq_us_1d", idx, max(1, len(us_days)), f"美股日K补齐 {ds} (+{len(us_bars):,}行)")
        us_added = len(us_bars)
        if us_bars:
            _merge_write_1d_by_sid_date(us_1d, pa.Table.from_pylist(us_bars, schema=BARS_1D_SCHEMA), BARS_1D_SCHEMA)
            us_bars.clear()
        gc.collect()
        summary["eq_us"] = {"days_checked": len(us_days), "rows_added": us_added, "max_date": str(_max_trade_date(us_1d))}
        logger.info("US full 1d sync done: %s", summary["eq_us"])

    return summary


# ---------------------------------------------------------------------------
# 2. Crypto Binance 1d Incremental (All 1,759 Pairs)
# ---------------------------------------------------------------------------

def sync_binance_1d_incremental(tracker: SyncTracker | None = None) -> int:
    s = get_settings()
    base = s.clean_dir / "bars_1d" / "asset=crypto" / "exchange=binance"
    targets: list[tuple[str, str, Path]] = []
    for mkt in ("perp", "spot"):
        mdir = base / f"market={mkt}"
        if mdir.exists():
            for p in sorted(mdir.glob("*.parquet")):
                if ".tmp." not in p.name:
                    targets.append((mkt, p.stem, p))
    for mkt in ("perp", "spot"):
        leg = s.clean_dir / "bars_1d" / "asset=crypto" / f"BTCUSDT_{mkt}.parquet"
        if leg.exists():
            targets.append((mkt, "BTCUSDT", leg))

    today_utc = datetime.now(timezone.utc).date()
    yesterday_utc = today_utc - timedelta(days=1)
    updated = 0
    done = 0
    lock = threading.Lock()

    def _one(item: tuple[str, str, Path]) -> int:
        mkt, sym, fp = item
        last_d = _max_trade_date(fp)
        if last_d is not None and last_d >= yesterday_utc:
            return 0
        start_d = (last_d + timedelta(days=1)) if last_d else (today_utc - timedelta(days=15))
        start_ms = int(datetime(start_d.year, start_d.month, start_d.day, tzinfo=timezone.utc).timestamp() * 1000)
        url = "https://fapi.binance.com/fapi/v1/klines" if mkt == "perp" else "https://api.binance.com/api/v3/klines"
        with _make_client(s.crypto_proxy_url, timeout=15.0) as cli:
            arr = _req_json(cli, "GET", f"{url}?symbol={sym}&interval=1d&startTime={start_ms}&limit=60")
        if not isinstance(arr, list) or not arr:
            return 0
        sid = f"CRYPTO:BINANCE:{sym}-{mkt.upper()}"
        q_ccy = "USDC" if sym.endswith("USDC") else "USDT"
        recs = []
        for k in arr:
            d_u = datetime.fromtimestamp(int(k[0]) / 1000.0, tz=timezone.utc).date()
            if d_u > yesterday_utc:
                continue  # Keep finalized daily bars in parquet; today's live candle is appended on query
            recs.append({
                "trade_date": d_u,
                "sid": sid,
                "open": float(k[1]),
                "high": float(k[2]),
                "low": float(k[3]),
                "close": float(k[4]),
                "volume": float(k[5]),
                "turnover": float(k[7]),
                "currency": q_ccy,
                "adj_method": "none",
                "source": f"binance_rest_1d_{mkt}",
            })
        if not recs:
            return 0
        old_tbl = pq.read_table(fp)
        if old_tbl.schema != BARS_1D_SCHEMA:
            old_tbl = old_tbl.cast(BARS_1D_SCHEMA)
        new_tbl = pa.Table.from_pylist(recs, schema=BARS_1D_SCHEMA)
        merged = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "trade_date")
        _atomic_write_table(merged, fp)
        return len(recs)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(_one, t): t for t in targets}
        for fut in as_completed(futs):
            n = 0
            try:
                n = fut.result()
            except Exception:
                pass
            with lock:
                done += 1
                if n > 0:
                    updated += 1
                if tracker and (done % 50 == 0 or done == len(targets)):
                    tracker.update("binance_1d", done, len(targets), f"币安1d增量更新 {updated}/{len(targets)} 对")
    logger.info("Binance 1d incremental done: %d/%d updated", updated, len(targets))
    return updated


# ---------------------------------------------------------------------------
# 3. Crypto Tier-2 & On-Chain 16 Venues Fast Tail Sync (1d + 1m)
# ---------------------------------------------------------------------------

def _fetch_tail_rows(
    cli: httpx.Client,
    exch: str,
    mkt: str,
    native_sym: str,
    mult: float,
    extra: str,
    interval: str,
    since_ms: int,
) -> list[tuple[int, float, float, float, float, float, float, int]]:
    """Fetch recent tail bars (1d or 1m) for a Tier-2 / On-chain symbol starting from since_ms."""
    now_ms = int(time.time() * 1000)
    rows: list[tuple[int, float, float, float, float, float, float, int]] = []
    is_1d = interval == "1d"

    if exch == "okx":
        bar = "1Dutc" if is_1d else "1m"
        cursor = ""
        for _ in range(1 if is_1d else 25):
            u = f"https://www.okx.com/api/v5/market/candles?instId={native_sym}&bar={bar}&limit=100" if not cursor else f"https://www.okx.com/api/v5/market/history-candles?instId={native_sym}&bar={bar}&limit=100&after={cursor}"
            r = _req_json(cli, "GET", u)
            data = (r or {}).get("data") or []
            if not data:
                break
            oldest = now_ms
            for it in data:
                ts = int(it[0])
                oldest = min(oldest, ts)
                if ts >= since_ms:
                    vol = float(it[6]) if mkt == "perp" else float(it[5])
                    rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), vol, float(it[7]), 0))
            if oldest <= since_ms or len(data) < 50:
                break
            cursor = str(oldest)
            time.sleep(0.06)

    elif exch == "bybit":
        cat = "linear" if mkt == "perp" else "spot"
        iv = "D" if is_1d else "1"
        end_ms = now_ms
        for _ in range(1 if is_1d else 12):
            r = _req_json(cli, "GET", f"https://api.bybit.com/v5/market/kline?category={cat}&symbol={native_sym}&interval={iv}&start={since_ms}&end={end_ms}&limit=1000")
            lst = ((r or {}).get("result") or {}).get("list") or []
            if not lst:
                break
            oldest = end_ms
            for it in lst:
                ts = int(it[0])
                oldest = min(oldest, ts)
                if ts >= since_ms:
                    rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6]), 0))
            if oldest <= since_ms or len(lst) < 500 or oldest >= end_ms:
                break
            end_ms = oldest - 1

    elif exch == "gate":
        iv = "1d" if is_1d else "1m"
        to_s = now_ms // 1000
        since_s = since_ms // 1000
        for _ in range(1 if is_1d else 12):
            if mkt == "perp":
                r = _req_json(cli, "GET", f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={native_sym}&interval={iv}&to={to_s}&limit=1000")
                if not isinstance(r, list) or not r:
                    break
                oldest_s = to_s
                for it in r:
                    ts_s = int(it["t"])
                    oldest_s = min(oldest_s, ts_s)
                    if ts_s >= since_s:
                        vol = abs(float(it.get("v") or 0.0)) * mult
                        qv = float(it.get("sum") or (vol * float(it["c"])))
                        rows.append((ts_s * 1000, float(it["o"]), float(it["h"]), float(it["l"]), float(it["c"]), vol, qv, 0))
            else:
                r = _req_json(cli, "GET", f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={native_sym}&interval={iv}&to={to_s}&limit=1000")
                if not isinstance(r, list) or not r:
                    break
                oldest_s = to_s
                for it in r:
                    ts_s = int(it[0])
                    oldest_s = min(oldest_s, ts_s)
                    if ts_s >= since_s:
                        rows.append((ts_s * 1000, float(it[5]), float(it[3]), float(it[4]), float(it[2]), float(it[6]), float(it[1]), 0))
            if oldest_s <= since_s or len(r) < 500 or oldest_s >= to_s:
                break
            to_s = oldest_s - (86400 if is_1d else 60)

    elif exch == "bitget":
        gran = ("1Dutc" if mkt == "perp" else "1day") if is_1d else ("1m" if mkt == "perp" else "1min")
        end_ms = now_ms + 60_000
        for _ in range(1 if is_1d else 12):
            u = (
                f"https://api.bitget.com/api/v2/mix/market/candles?symbol={native_sym}&productType=USDT-FUTURES&granularity={gran}&endTime={end_ms}&limit=1000"
                if mkt == "perp"
                else f"https://api.bitget.com/api/v2/spot/market/candles?symbol={native_sym}&granularity={gran}&endTime={end_ms}&limit=1000"
            )
            r = _req_json(cli, "GET", u)
            data = (r or {}).get("data") or []
            if not data:
                break
            oldest = end_ms
            for it in data:
                ts = int(it[0])
                oldest = min(oldest, ts)
                if ts >= since_ms:
                    rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6]), 0))
            if oldest <= since_ms or len(data) < 200 or oldest >= end_ms:
                break
            end_ms = oldest
            time.sleep(0.08)

    elif exch == "mexc":
        if mkt == "perp":
            dom = extra or "https://contract.mexc.co"
            iv = "Day1" if is_1d else "Min1"
            cur_e = now_ms // 1000
            since_s = since_ms // 1000
            for _ in range(1 if is_1d else 8):
                s_s = max(since_s, cur_e - (60 * 86400 if is_1d else 1999 * 60))
                r = _req_json(cli, "GET", f"{dom}/api/v1/contract/kline/{native_sym}?interval={iv}&start={s_s}&end={cur_e}")
                d = (r or {}).get("data") or {}
                t_a = d.get("time") or []
                if not t_a:
                    break
                for i in range(len(t_a)):
                    rows.append((int(t_a[i]) * 1000, float(d["open"][i]), float(d["high"][i]), float(d["low"][i]), float(d["close"][i]), float(d["vol"][i]) * mult, float(d["amount"][i]), 0))
                if s_s <= since_s:
                    break
                cur_e = s_s - 60
        else:
            iv = "1d" if is_1d else "1m"
            end_ms = now_ms
            for _ in range(1 if is_1d else 12):
                r = _req_json(cli, "GET", f"https://api.mexc.com/api/v3/klines?symbol={native_sym}&interval={iv}&endTime={end_ms}&limit=1000")
                if not isinstance(r, list) or not r:
                    break
                oldest = end_ms
                for it in r:
                    ts = int(it[0])
                    oldest = min(oldest, ts)
                    if ts >= since_ms:
                        rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[7]), 0))
                if oldest <= since_ms or len(r) < 500 or oldest >= end_ms:
                    break
                end_ms = oldest - 1

    elif exch == "coinbase" and mkt == "spot":
        gran = 86400 if is_1d else 60
        step = 250 * gran
        cur_e = now_ms // 1000
        since_s = since_ms // 1000
        for _ in range(1 if is_1d else 40):
            s_s = max(since_s, cur_e - step)
            iso_s = datetime.fromtimestamp(s_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            iso_e = datetime.fromtimestamp(cur_e, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            r = _req_json(cli, "GET", f"https://api.exchange.coinbase.com/products/{native_sym}/candles?granularity={gran}&start={iso_s}&end={iso_e}")
            if isinstance(r, list):
                for it in r:
                    ts = int(it[0]) * 1000
                    l_v, h_v, o_v, c_v, v_v = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                    rows.append((ts, o_v, h_v, l_v, c_v, v_v, v_v * c_v, 0))
            if s_s <= since_s:
                break
            cur_e = s_s - gran
            time.sleep(0.1)

    elif exch == "deribit":
        res_s = "1D" if is_1d else "1"
        r = _req_json(cli, "GET", f"https://www.deribit.com/api/v2/public/get_tradingview_chart_data?instrument_name={native_sym}&start_timestamp={since_ms}&end_timestamp={now_ms}&resolution={res_s}")
        res = (r or {}).get("result") or {}
        ticks = res.get("ticks") or []
        cost_a = res.get("cost") or [0.0] * len(ticks)
        for i in range(len(ticks)):
            rows.append((int(ticks[i]), float(res["open"][i]), float(res["high"][i]), float(res["low"][i]), float(res["close"][i]), float(res["volume"][i]), float(cost_a[i]), 0))

    elif exch == "hyperliquid":
        iv = "1d" if is_1d else "1m"
        r = _req_json(cli, "POST", "https://api.hyperliquid.xyz/info", json={"type": "candleSnapshot", "req": {"coin": native_sym, "interval": iv, "startTime": since_ms, "endTime": now_ms}})
        if isinstance(r, list):
            for it in r:
                c_v, v_v = float(it["c"]), float(it["v"])
                rows.append((int(it["t"]), float(it["o"]), float(it["h"]), float(it["l"]), c_v, v_v, v_v * c_v, 0))

    elif exch == "dydx":
        res_s = "1DAY" if is_1d else "1MIN"
        to_iso = ""
        for _ in range(1 if is_1d else 12):
            u = f"https://indexer.dydx.trade/v4/candles/perpetualMarkets/{native_sym}?resolution={res_s}&limit=1000"
            if to_iso:
                u += f"&toISO={to_iso}"
            r = _req_json(cli, "GET", u)
            cands = (r or {}).get("candles") or []
            if not cands:
                break
            oldest = now_ms
            for it in cands:
                ts = int(datetime.fromisoformat(str(it["startedAt"]).replace("Z", "+00:00")).timestamp() * 1000)
                oldest = min(oldest, ts)
                if ts >= since_ms:
                    rows.append((ts, float(it["open"]), float(it["high"]), float(it["low"]), float(it["close"]), float(it.get("baseTokenVolume") or 0.0), float(it.get("usdVolume") or 0.0), 0))
            if oldest <= since_ms or len(cands) < 500:
                break
            to_iso = datetime.fromtimestamp((oldest - 60_000) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

    elif exch == "gmx":
        per = "1d" if is_1d else "1m"
        r = _req_json(cli, "GET", f"https://arbitrum-api.gmxinfra.io/prices/candles?tokenSymbol={native_sym}&period={per}")
        for it in (r or {}).get("candles") or []:
            ts = int(it[0]) * 1000
            if ts >= since_ms:
                rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), 0.0, 0.0, 0))

    elif exch in ("uniswap", "pancakeswap", "curve", "aerodrome", "raydium", "jupiter"):
        # GeckoTerminal free OHLCV (polite 2.15s pacing; 1 call for 1d, up to 3 pages for recent 1m)
        net = extra or "eth"
        if is_1d:
            time.sleep(2.15)
            r = _req_json(
                cli,
                "GET",
                f"https://api.geckoterminal.com/api/v2/networks/{net}/pools/{native_sym}/ohlcv/day?limit=60",
                retries=3,
                sleep_base=2.5,
            )
            lst = (((r or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list") or []
            for it in lst:
                ts = int(it[0]) * 1000
                if ts >= since_ms:
                    o, h, l, c, qv = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                    rows.append((ts, o, h, l, c, (qv / c) if c > 0 else 0.0, qv, 0))
        else:
            before_ts = 0
            for _ in range(3):
                time.sleep(2.15)
                u = f"https://api.geckoterminal.com/api/v2/networks/{net}/pools/{native_sym}/ohlcv/minute?aggregate=1&limit=1000"
                if before_ts > 0:
                    u += f"&before_timestamp={before_ts}"
                r = _req_json(cli, "GET", u, retries=3, sleep_base=2.5)
                lst = (((r or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list") or []
                if not lst:
                    break
                oldest = 0
                for it in lst:
                    ts_s = int(it[0])
                    oldest = ts_s if oldest == 0 else min(oldest, ts_s)
                    ts = ts_s * 1000
                    if ts >= since_ms:
                        o, h, l, c, qv = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                        rows.append((ts, o, h, l, c, (qv / c) if c > 0 else 0.0, qv, 0))
                if oldest == 0 or oldest * 1000 <= since_ms or len(lst) < 100 or (before_ts > 0 and oldest >= before_ts):
                    break
                before_ts = oldest

    return rows


def sync_tier2_16venues_incremental(
    do_1d: bool = True,
    do_1m: bool = True,
    lookback_days_1d: int = 14,
    lookback_days_1m: int = 7,
    include_dex: bool = True,
    tracker: SyncTracker | None = None,
) -> dict[str, int]:
    s = get_settings()
    clean = s.clean_dir
    catalogs = discover_all_catalogs(s.crypto_proxy_url, _load_universe_priority())
    cex_groups = {k: v for k, v in catalogs.items() if (include_dex or k != "dex_pools")}
    all_tasks = [t for lst in cex_groups.values() for t in lst]
    today_utc = datetime.now(timezone.utc).date()
    yesterday_utc = today_utc - timedelta(days=1)
    cur_yr = today_utc.year
    stats = {"1d_updated": 0, "1m_updated": 0}
    lock = threading.Lock()

    if do_1d:
        done = 0
        def _upd_1d(group_tasks: list) -> None:
            nonlocal done
            with _make_client(s.crypto_proxy_url, timeout=18.0) as cli:
                for t in group_tasks:
                    try:
                        dst = _1d_path(clean, t)
                        last_d = _max_trade_date(dst)
                        if last_d is None or last_d < yesterday_utc:
                            s_d = (last_d + timedelta(days=1)) if last_d else (today_utc - timedelta(days=lookback_days_1d))
                            since_ms = int(datetime(s_d.year, s_d.month, s_d.day, tzinfo=timezone.utc).timestamp() * 1000)
                            raw = _fetch_tail_rows(cli, t.exchange, t.market, t.native_sym, t.mult, t.extra, "1d", since_ms)
                            raw7 = [(r[0], r[1], r[2], r[3], r[4], r[5], r[6]) for r in raw if datetime.fromtimestamp(r[0] / 1000.0, tz=timezone.utc).date() <= yesterday_utc]
                            new_tbl = _rows_to_1d_table(raw7, t) if raw7 else None
                            if new_tbl is not None and new_tbl.num_rows > 0:
                                if dst.exists() and dst.stat().st_size > 200:
                                    old_tbl = pq.read_table(dst)
                                    if old_tbl.schema != BARS_1D_SCHEMA:
                                        old_tbl = old_tbl.cast(BARS_1D_SCHEMA)
                                    merged = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "trade_date")
                                    del old_tbl
                                else:
                                    merged = new_tbl
                                _atomic_write_table(merged, dst)
                                del merged, new_tbl
                                with lock:
                                    stats["1d_updated"] += 1
                    except Exception as exc:
                        logger.debug("Tier2 1d error %s:%s: %s", t.exchange, t.canon_sym, exc)
                    with lock:
                        done += 1
                        if tracker and (done % 40 == 0 or done == len(all_tasks)):
                            tracker.update("tier2_16venues_1d", done, len(all_tasks), f"二线/链上1d更新 {stats['1d_updated']}/{len(all_tasks)}")

        with ThreadPoolExecutor(max_workers=5) as pool:
            futs = [pool.submit(_upd_1d, lst) for lst in cex_groups.values() if lst]
            for f in as_completed(futs):
                f.result()
        gc.collect()

    if do_1m:
        done = 0
        cutoff_ms = int((datetime.now(timezone.utc) - timedelta(hours=3)).timestamp() * 1000)
        floor_ms = int((datetime.now(timezone.utc) - timedelta(days=lookback_days_1m)).timestamp() * 1000)

        def _upd_1m(group_tasks: list) -> None:
            nonlocal done
            local_writes = 0
            with _make_client(s.crypto_proxy_url, timeout=20.0) as cli:
                for t in group_tasks:
                    try:
                        if t.exchange == "coinbase" and t.market == "perp":
                            with lock:
                                done += 1
                            continue
                        dst = _1m_year_path(clean, t, cur_yr)
                        max_ms = 0
                        old_tbl = None
                        if dst.exists() and dst.stat().st_size > 200:
                            try:
                                ts_c = pq.read_table(dst, columns=["ts_utc_ms"])["ts_utc_ms"]
                                if len(ts_c) > 0:
                                    max_ms = int(pc.max(ts_c).as_py() or 0)
                                del ts_c
                            except Exception:
                                max_ms = 0
                        if max_ms < cutoff_ms:
                            since_ms = max(floor_ms, max_ms + 60_000) if max_ms > 0 else floor_ms
                            raw = _fetch_tail_rows(cli, t.exchange, t.market, t.native_sym, t.mult, t.extra, "1m", since_ms)
                            new_tbl = _rows_to_1m_table(raw, t) if raw else None
                            if new_tbl is not None and new_tbl.num_rows > 0:
                                if dst.exists() and dst.stat().st_size > 200:
                                    try:
                                        old_tbl = pq.read_table(dst)
                                        if old_tbl.schema != BARS_1M_SCHEMA:
                                            old_tbl = old_tbl.cast(BARS_1M_SCHEMA)
                                    except Exception:
                                        old_tbl = None
                                merged = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "ts_utc_ms") if old_tbl is not None else new_tbl
                                _atomic_write_table(merged, dst)
                                del old_tbl, new_tbl, merged
                                local_writes += 1
                                if local_writes % 30 == 0:
                                    gc.collect()
                                with lock:
                                    stats["1m_updated"] += 1
                    except Exception as exc:
                        logger.debug("Tier2 1m error %s:%s: %s", t.exchange, t.canon_sym, exc)
                    with lock:
                        done += 1
                        if tracker and (done % 40 == 0 or done == len(all_tasks)):
                            tracker.update("tier2_16venues_1m", done, len(all_tasks), f"二线/链上1m更新 {stats['1m_updated']}/{len(all_tasks)}")

        with ThreadPoolExecutor(max_workers=3) as pool:
            futs = [pool.submit(_upd_1m, lst) for lst in cex_groups.values() if lst]
            for f in as_completed(futs):
                f.result()
        gc.collect()

    logger.info("Tier2 16-venue incremental sync done: %s", stats)
    return stats


# ---------------------------------------------------------------------------
# 4. Domestic Futures ALL Products 1d Incremental (6 Calls/Day via fut_daily)
# ---------------------------------------------------------------------------

def sync_all_futures_1d_incremental(lookback_days: int = 10, tracker: SyncTracker | None = None) -> int:
    s = get_settings()
    token = s.miana_api_token
    if not token:
        return 0
    clean = s.clean_dir
    existing_prods = {
        p.name.split("=", 1)[1].upper()
        for p in (clean / "futures_daily_ext").glob("product=*")
        if p.is_dir()
    }
    if not existing_prods:
        return 0

    today_d = datetime.now(CN_TZ).date()
    days = _missing_weekdays(today_d - timedelta(days=lookback_days), today_d, lookback_days)
    exchanges = ("SHFE", "DCE", "CZCE", "INE", "GFEX", "CFFEX")
    by_prod: dict[str, list[dict[str, Any]]] = {}

    for ex in exchanges:
        for d in days:
            ds = d.strftime("%Y%m%d")
            rows = _ts_call(token, "fut_daily", {"trade_date": ds, "exchange": ex}, fields="ts_code,trade_date,pre_close,pre_settle,open,high,low,close,settle,vol,amount,oi,oi_chg")
            for r in rows:
                tc = str(r.get("ts_code") or "").upper()
                sym = tc.split(".")[0]
                prod = "".join(ch for ch in sym if ch.isalpha())
                if prod not in existing_prods:
                    continue
                if _f(r.get("close"), _f(r.get("settle"))) <= 0:
                    continue
                r["_ex"] = ex
                r["_sym"] = sym
                r["_td"] = d
                by_prod.setdefault(prod, []).append(r)

    updated_prods = 0
    for prod, recs in by_prod.items():
        ext_p = clean / "futures_daily_ext" / f"product={prod}" / "all_contracts.parquet"
        ext_rows = []
        by_sym: dict[str, list[dict[str, Any]]] = {}
        for r in recs:
            c_v = _f(r.get("close"), _f(r.get("settle")))
            sid = f"FUT:{r['_ex']}:{r['_sym']}"
            item = {
                "trade_date": r["_td"],
                "sid": sid,
                "ts_code": str(r["ts_code"]),
                "open": _f(r.get("open"), c_v),
                "high": _f(r.get("high"), c_v),
                "low": _f(r.get("low"), c_v),
                "close": c_v,
                "pre_close": _f(r.get("pre_close"), c_v),
                "pre_settle": _f(r.get("pre_settle"), c_v),
                "settle": _f(r.get("settle"), c_v),
                "volume": _f(r.get("vol")),
                "turnover": _f(r.get("amount")) * 10000.0,
                "oi": _f(r.get("oi")),
                "oi_chg": _f(r.get("oi_chg")),
                "source": "miana:fut_daily",
            }
            ext_rows.append(item)
            by_sym.setdefault(r["_sym"], []).append(item)
        if ext_rows:
            ex_name = recs[0]["_ex"]
            merged_ext = _merge_dedup_1d_by_sid_date(ext_p, pa.Table.from_pylist(ext_rows, schema=FUT_DAILY_EXT_SCHEMA), FUT_DAILY_EXT_SCHEMA)
            _atomic_write_table(merged_ext, ext_p)
            if prod != "IM":
                try:
                    _build_main_mapping_and_continuous_1d(clean, ex_name, prod, merged_ext)
                except Exception as exc:
                    logger.debug("Continuous 1d rebuild failed for %s: %s", prod, exc)
            del merged_ext
            for sym, s_items in by_sym.items():
                std_p = clean / "bars_1d" / "asset=futures_cn" / f"product={prod}" / f"{sym}.parquet"
                std_rows = [{
                    "trade_date": x["trade_date"], "sid": x["sid"], "open": x["open"], "high": x["high"],
                    "low": x["low"], "close": x["close"], "volume": x["volume"], "turnover": x["turnover"],
                    "currency": "CNY", "adj_method": "bfq", "source": "miana:fut_daily",
                } for x in s_items]
                _merge_write_1d_by_sid_date(std_p, pa.Table.from_pylist(std_rows, schema=BARS_1D_SCHEMA), BARS_1D_SCHEMA)
            updated_prods += 1

    if tracker:
        tracker.update("futures_all_1d", updated_prods, max(1, len(existing_prods)), f"期货1d增量更新 {updated_prods} 品种")
    logger.info("Futures 1d incremental done: %d products updated", updated_prods)
    return updated_prods


# ---------------------------------------------------------------------------
# 4b. Domestic Futures ALL 99 Products Active Contracts 1m(OI) Incremental Sync
# ---------------------------------------------------------------------------

def sync_all_futures_1m_incremental(lookback_days: int = 7, tracker: SyncTracker | None = None) -> int:
    """Incrementally update 1m(OI) bars for all active/recently-expired contracts across all 99 domestic futures."""
    s = get_settings()
    token = s.miana_api_token
    if not token:
        return 0
    clean = s.clean_dir
    meta_pq = clean / "futures_meta" / "all_futures_contracts.parquet"
    now_bj = datetime.now(CN_TZ)
    today_ymd = now_bj.strftime("%Y%m%d")
    min_delist = (now_bj.date() - timedelta(days=20)).strftime("%Y%m%d")

    active_contracts: list[tuple[str, str, str, str]] = []  # (ex, prod, tc, sym)
    if meta_pq.exists() and meta_pq.stat().st_size > 200:
        tbl = pq.read_table(meta_pq)
        for r in tbl.to_pylist():
            prod = str(r.get("fut_code") or "").upper()
            if not prod or prod == "IM":
                continue
            ld = str(r.get("list_date") or "20160101")
            dd = str(r.get("delist_date") or "99999999")
            if ld <= today_ymd and dd >= min_delist:
                tc = str(r["ts_code"])
                sym = tc.split(".")[0].upper()
                ex = str(r.get("exchange") or tc.split(".")[-1]).upper()
                active_contracts.append((ex, prod, tc, sym))
        del tbl

    # Also refresh newly listed contracts from fut_basic so new delivery months are picked up automatically
    seen_tc = {x[2] for x in active_contracts}
    for ex in ("SHFE", "DCE", "CZCE", "INE", "GFEX", "CFFEX"):
        try:
            rows = _ts_call(token, "fut_basic", {"exchange": ex, "fut_type": "1"}, fields="ts_code,fut_code,list_date,delist_date")
            for r in rows:
                prod = str(r.get("fut_code") or "").upper()
                if not prod or prod == "IM":
                    continue
                tc = str(r.get("ts_code") or "")
                if not tc or tc in seen_tc:
                    continue
                ld = str(r.get("list_date") or "20160101")
                dd = str(r.get("delist_date") or "99999999")
                if ld <= today_ymd and dd >= min_delist:
                    sym = tc.split(".")[0].upper()
                    active_contracts.append((ex, prod, tc, sym))
                    seen_tc.add(tc)
        except Exception:
            pass

    if not active_contracts:
        return 0

    # Target cutoff: latest completed trading day close (15:00 BJ if >= 16:00, else yesterday)
    cutoff_d = now_bj.date() if now_bj.hour >= 16 else (now_bj.date() - timedelta(days=1))
    while cutoff_d.weekday() >= 5:
        cutoff_d -= timedelta(days=1)
    cutoff_ms = int(datetime(cutoff_d.year, cutoff_d.month, cutoff_d.day, 14, 50, tzinfo=CN_TZ).timestamp() * 1000)

    updated = 0
    done = 0
    lock = threading.Lock()
    total = len(active_contracts)

    def _one_fut(item: tuple[str, str, str, str]) -> int:
        ex, prod, tc, sym = item
        dst = clean / "futures_1m_oi" / f"product={prod}" / f"{sym}.parquet"
        max_ms = 0
        if dst.exists() and dst.stat().st_size > 200:
            try:
                ts_c = pq.read_table(dst, columns=["ts_utc_ms"])["ts_utc_ms"]
                if len(ts_c) > 0:
                    max_ms = int(pc.max(ts_c).as_py() or 0)
                del ts_c
            except Exception:
                max_ms = 0
        if max_ms >= cutoff_ms:
            return 0
        start_dt = (
            max(
                datetime.fromtimestamp(max_ms / 1000.0, tz=CN_TZ) - timedelta(hours=2),
                now_bj - timedelta(days=max(lookback_days, 14)),
            )
            if max_ms > 0
            else (now_bj - timedelta(days=max(lookback_days, 30)))
        )
        time.sleep(random.uniform(0.04, 0.12))
        rows = _ts_call(
            token,
            "ft_mins",
            {
                "ts_code": tc,
                "freq": "1min",
                "start_date": start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "end_date": now_bj.strftime("%Y-%m-%d 23:59:59"),
            },
        )
        valid = [r for r in rows if r.get("trade_time") and _f(r.get("close")) > 0]
        if not valid:
            return 0
        valid.sort(key=lambda x: str(x["trade_time"]))
        sid = f"FUT:{ex}:{sym}"
        new_tbl = _rows_to_1m_fut_ext_table(valid, sid, tc, "miana:ft_mins_1m")
        if dst.exists() and dst.stat().st_size > 200:
            try:
                old_tbl = pq.read_table(dst)
                if old_tbl.schema != FUT_1M_EXT_SCHEMA:
                    old_tbl = old_tbl.cast(FUT_1M_EXT_SCHEMA)
                merged = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "ts_utc_ms")
                del old_tbl
            except Exception:
                merged = new_tbl
        else:
            merged = new_tbl
        _atomic_write_table(merged, dst)
        del new_tbl, merged
        return 1

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = {pool.submit(_one_fut, it): it for it in active_contracts}
        for f in as_completed(futs):
            res = 0
            try:
                res = f.result()
            except Exception as exc:
                logger.debug("Futures 1m inc error %s: %s", futs[f][2], exc)
            with lock:
                done += 1
                updated += res
                if tracker and (done % 25 == 0 or done == total):
                    tracker.update("futures_all_1m", done, total, f"99品种活跃合约1m增量更新 {updated}/{total}")
    gc.collect()
    logger.info("Futures 1m incremental done: %d/%d active contracts updated", updated, total)
    return updated


# ---------------------------------------------------------------------------
# 5. Existing HK & CN 1m Incremental Tail Sync (Recent Days, 4 Workers)
# ---------------------------------------------------------------------------

def sync_cn_hk_1m_incremental(markets: tuple[str, ...] = ("eq_hk", "eq_cn"), lookback_days: int = 6, tracker: SyncTracker | None = None) -> int:
    s = get_settings()
    token = s.miana_api_token
    if not token:
        return 0
    clean = s.clean_dir
    now_bj = datetime.now(CN_TZ)
    # Last completed trading day close (16:00 BJ)
    cutoff_d = now_bj.date() if now_bj.hour >= 16 else (now_bj.date() - timedelta(days=1))
    while cutoff_d.weekday() >= 5:
        cutoff_d -= timedelta(days=1)
    cutoff_ms = int(datetime(cutoff_d.year, cutoff_d.month, cutoff_d.day, 14, 30, tzinfo=CN_TZ).timestamp() * 1000)

    total_updated = 0
    for mkt in markets:
        mdir = clean / "bars_1m" / f"asset={mkt}"
        if not mdir.exists():
            continue
        files = sorted(p for p in mdir.glob("*.parquet") if ".tmp." not in p.name)
        api_name = "hk_mins" if mkt == "eq_hk" else "stk_mins"
        src_tag = "miana:hk_mins_1m" if mkt == "eq_hk" else "miana:stk_mins_1m"
        done = 0
        updated = 0
        lock = threading.Lock()

        def _one_eq(fp: Path) -> int:
            try:
                ts_col = pq.read_table(fp, columns=["ts_utc_ms"])["ts_utc_ms"]
                max_ms = int(pc.max(ts_col).as_py() or 0) if len(ts_col) > 0 else 0
                del ts_col
            except Exception:
                return 0
            if max_ms >= cutoff_ms:
                return 0
            code = fp.stem
            ts_code = f"{code}.HK" if mkt == "eq_hk" else code
            sid = f"EQ:HKEX:{code}" if mkt == "eq_hk" else f"EQ:CN:{code}"
            start_dt = max(
                datetime.fromtimestamp(max_ms / 1000.0, tz=CN_TZ) - timedelta(hours=2),
                now_bj - timedelta(days=lookback_days),
            )
            rows = _ts_call(
                token,
                api_name,
                {
                    "ts_code": ts_code,
                    "freq": "1min",
                    "start_date": start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "end_date": now_bj.strftime("%Y-%m-%d 18:00:00"),
                },
            )
            valid = [r for r in rows if r.get("trade_time") and _f(r.get("close")) > 0]
            if not valid:
                return 0
            valid.sort(key=lambda r: str(r["trade_time"]))
            new_tbl = _rows_to_1m_std_table(valid, sid, src_tag)
            old_tbl = pq.read_table(fp)
            if old_tbl.schema != BARS_1M_SCHEMA:
                old_tbl = old_tbl.cast(BARS_1M_SCHEMA)
            merged = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "ts_utc_ms")
            _atomic_write_table(merged, fp)
            del old_tbl, new_tbl, merged
            return 1

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = {pool.submit(_one_eq, fp): fp for fp in files}
            for f in as_completed(futs):
                res = 0
                try:
                    res = f.result()
                except Exception:
                    pass
                with lock:
                    done += 1
                    updated += res
                    if tracker and (done % 50 == 0 or done == len(files)):
                        tracker.update(f"{mkt}_1m_inc", done, len(files), f"{mkt} 1m增量更新 {updated}/{len(files)} 只")
        total_updated += updated
        gc.collect()
        logger.info("%s 1m incremental done: %d/%d files updated", mkt, updated, len(files))
    logger.info("CN/HK 1m incremental done: %d files updated", total_updated)
    return total_updated


def run_full_daily_sync(
    include_tier2_1m: bool = True,
    include_cn_hk_1m: bool = True,
    include_futures_1m: bool = True,
    include_dex: bool = True,
    us_1m_lookback_days: int = 6,
    tier2_1m_lookback_days: int = 7,
    cn_hk_1m_lookback_days: int = 6,
    futures_1m_lookback_days: int = 7,
) -> None:
    s = get_settings()
    s.ensure_dirs()
    tracker = SyncTracker(s.meta_dir / "daily_full_sync_status.json")
    steps = [
        ("equities_1d", lambda: sync_all_equities_1d_incremental(tracker=tracker)),
        ("futures_1d", lambda: sync_all_futures_1d_incremental(lookback_days=14, tracker=tracker)),
        ("binance_1d", lambda: sync_binance_1d_incremental(tracker=tracker)),
        ("tier2_16venues_1d", lambda: sync_tier2_16venues_incremental(do_1d=True, do_1m=False, lookback_days_1d=16, include_dex=include_dex, tracker=tracker)),
        ("binance_1m", lambda: sync_binance_1m_recent_days(lookback_days=5)),
        ("us_1m", lambda: sync_us_core_1m_yahoo(s.clean_dir, s.crypto_proxy_url, top_n=700, lookback_days=us_1m_lookback_days)),
    ]
    if include_futures_1m:
        steps.append(("futures_1m", lambda: sync_all_futures_1m_incremental(lookback_days=futures_1m_lookback_days, tracker=tracker)))
    if include_cn_hk_1m:
        steps.append(("cn_hk_1m", lambda: sync_cn_hk_1m_incremental(markets=("eq_hk", "eq_cn"), lookback_days=cn_hk_1m_lookback_days, tracker=tracker)))
    if include_tier2_1m:
        steps.append(("tier2_16venues_1m", lambda: sync_tier2_16venues_incremental(do_1d=False, do_1m=True, lookback_days_1m=tier2_1m_lookback_days, include_dex=include_dex, tracker=tracker)))

    for name, fn in steps:
        try:
            fn()
        except Exception:
            logger.exception("Full daily sync sub-step %s failed (continuing)", name)
        finally:
            gc.collect()
    tracker.finish()


def main() -> None:
    parser = argparse.ArgumentParser(description="Full-market daily 1d + 1m incremental catch-up")
    parser.add_argument("--equities-1d", action="store_true")
    parser.add_argument("--us-1m", action="store_true")
    parser.add_argument("--us-1m-days", type=int, default=14)
    parser.add_argument("--crypto-1d", action="store_true")
    parser.add_argument("--crypto-1m", action="store_true")
    parser.add_argument("--tier2-1m-days", type=int, default=14)
    parser.add_argument("--cn-hk-1m", action="store_true")
    parser.add_argument("--cn-hk-1m-days", type=int, default=10)
    parser.add_argument("--futures-1d", action="store_true")
    parser.add_argument("--futures-1m", action="store_true")
    parser.add_argument("--futures-1m-days", type=int, default=10)
    parser.add_argument("--no-dex", action="store_true")
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args()

    s = get_settings()
    s.ensure_dirs()
    tracker = SyncTracker(s.meta_dir / "daily_full_sync_status.json")

    if args.all or not any([args.equities_1d, args.us_1m, args.crypto_1d, args.crypto_1m, args.cn_hk_1m, args.futures_1d, args.futures_1m]):
        run_full_daily_sync(
            include_tier2_1m=True,
            include_cn_hk_1m=True,
            include_futures_1m=True,
            include_dex=not args.no_dex,
            us_1m_lookback_days=args.us_1m_days,
            tier2_1m_lookback_days=args.tier2_1m_days,
            cn_hk_1m_lookback_days=args.cn_hk_1m_days,
            futures_1m_lookback_days=args.futures_1m_days,
        )
        return

    if args.equities_1d:
        sync_all_equities_1d_incremental(tracker=tracker)
    if args.futures_1d:
        sync_all_futures_1d_incremental(lookback_days=14, tracker=tracker)
    if args.futures_1m:
        sync_all_futures_1m_incremental(lookback_days=args.futures_1m_days, tracker=tracker)
    if args.crypto_1d:
        sync_binance_1d_incremental(tracker=tracker)
        sync_tier2_16venues_incremental(do_1d=True, do_1m=False, lookback_days_1d=16, include_dex=not args.no_dex, tracker=tracker)
    if args.us_1m:
        sync_us_core_1m_yahoo(s.clean_dir, s.crypto_proxy_url, top_n=700, lookback_days=args.us_1m_days)
    if args.crypto_1m:
        sync_binance_1m_recent_days(lookback_days=7)
        sync_tier2_16venues_incremental(do_1d=False, do_1m=True, lookback_days_1m=args.tier2_1m_days, include_dex=not args.no_dex, tracker=tracker)
    if args.cn_hk_1m:
        sync_cn_hk_1m_incremental(markets=("eq_hk", "eq_cn"), lookback_days=args.cn_hk_1m_days, tracker=tracker)
    tracker.finish()


if __name__ == "__main__":
    main()
