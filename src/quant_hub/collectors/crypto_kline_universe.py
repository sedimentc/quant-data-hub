"""Multi-Coin Crypto Universe 1d & 1m K-line Backfill Engine (Zero Trades, Zero 1s).

Scope:
- All Binance USDT/USDC Perpetual Futures (active + historical delisted -> zero survivorship bias)
- All Binance USDT Spot pairs (Market Cap Top 300+ & full spot history)
- Strictly pulls ONLY:
  1. Native Daily K-lines (`1d`) -> `/data/hot/lake/clean/bars_1d/asset=crypto/exchange=binance/market={spot|perp}/{SYMBOL}.parquet`
  2. Native 1-Minute K-lines (`1m`) -> `/data/hot/lake/clean/bars_1m/asset=crypto/exchange=binance/market={spot|perp}/symbol={SYMBOL}/year={YYYY}.parquet`
- Pure C++ `pyarrow.csv` parsing (zero million-dict Python lists), < 300 MB peak RAM on 8GB NAS.
"""

from __future__ import annotations

import io
import json
import logging
import os
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [kline_universe] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("kline_universe")

BASE_URL = "https://data.binance.vision/data"
MANIFEST_PATH = Path(__file__).with_name("crypto_universe_manifest.json")

KLINE_CSV_COLS = [
    "open_time", "open", "high", "low", "close", "volume",
    "close_time", "quote_volume", "count", "tb_vol", "tb_qvol", "ignore",
]


def _normalize_ts_ms(arr: pa.Array) -> pa.Array:
    mask = pc.greater(arr, pa.scalar(10_000_000_000_000, type=pa.int64()))
    div = pc.divide(arr, pa.scalar(1000, type=pa.int64()))
    return pc.if_else(mask, div, arr)


def _atomic_write_table(table: pa.Table, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        pq.write_table(
            table,
            tmp,
            compression="zstd",
            compression_level=3,
            use_dictionary=True,
            write_statistics=True,
            row_group_size=262_144,
        )
        os.replace(tmp, dst)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


class UniverseTracker:
    def __init__(self, status_file: Path, summary_meta: dict[str, Any]) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "mode": "1d_and_1m_only (trades paused)",
            "current_stage": "initializing",
            "universe": summary_meta,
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
                "pct": round((done / total * 100.0), 1) if total > 0 else 100.0,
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
        self.status_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.status_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2))
        os.replace(tmp, self.status_file)


def _get_bytes(client: httpx.Client, url: str, retries: int = 4) -> bytes | None:
    for attempt in range(retries):
        try:
            resp = client.get(url)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            return resp.content
        except Exception as exc:
            if attempt + 1 >= retries:
                logger.warning("Download failed %s: %s", url, exc)
                return None
            time.sleep(1.0 * (attempt + 1))
    return None


def _parse_1d_zip_arrow(zip_bytes: bytes, sid: str, quote_ccy: str, source_tag: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names:
            return None
        csv_name = csv_names[0]
        first_line = zf.open(csv_name).readline().decode("utf-8", errors="ignore").strip()
        if not first_line:
            return None
        skip = 1 if not first_line[0].lstrip("-").isdigit() else 0
        tbl = pacsv.read_csv(
            zf.open(csv_name),
            read_options=pacsv.ReadOptions(column_names=KLINE_CSV_COLS, skip_rows=skip),
            convert_options=pacsv.ConvertOptions(
                column_types={
                    "open_time": pa.int64(),
                    "open": pa.float64(),
                    "high": pa.float64(),
                    "low": pa.float64(),
                    "close": pa.float64(),
                    "volume": pa.float64(),
                    "quote_volume": pa.float64(),
                },
                include_columns=["open_time", "open", "high", "low", "close", "volume", "quote_volume"],
            ),
        )
    n = tbl.num_rows
    if n == 0:
        return None
    ts_ms = _normalize_ts_ms(tbl.column("open_time"))
    days_since_epoch = pc.cast(pc.divide(ts_ms, pa.scalar(86_400_000, type=pa.int64())), pa.int32())
    trade_dates = pc.cast(days_since_epoch, pa.date32())
    return pa.Table.from_arrays(
        [
            trade_dates,
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            tbl.column("open"),
            tbl.column("high"),
            tbl.column("low"),
            tbl.column("close"),
            tbl.column("volume"),
            tbl.column("quote_volume"),
            pa.repeat(pa.scalar(quote_ccy, type=pa.string()), n),
            pa.repeat(pa.scalar("bfq", type=pa.string()), n),
            pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
        ],
        schema=BARS_1D_SCHEMA,
    )


def _parse_1m_zip_arrow(zip_bytes: bytes, sid: str, source_tag: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names:
            return None
        csv_name = csv_names[0]
        first_line = zf.open(csv_name).readline().decode("utf-8", errors="ignore").strip()
        if not first_line:
            return None
        skip = 1 if not first_line[0].lstrip("-").isdigit() else 0
        tbl = pacsv.read_csv(
            zf.open(csv_name),
            read_options=pacsv.ReadOptions(column_names=KLINE_CSV_COLS, skip_rows=skip, block_size=8 * 1024 * 1024),
            convert_options=pacsv.ConvertOptions(
                column_types={
                    "open_time": pa.int64(),
                    "open": pa.float64(),
                    "high": pa.float64(),
                    "low": pa.float64(),
                    "close": pa.float64(),
                    "volume": pa.float64(),
                    "quote_volume": pa.float64(),
                    "count": pa.int64(),
                },
                include_columns=["open_time", "open", "high", "low", "close", "volume", "quote_volume", "count"],
            ),
        )
    n = tbl.num_rows
    if n == 0:
        return None
    ts_ms = _normalize_ts_ms(tbl.column("open_time"))
    return pa.Table.from_arrays(
        [
            ts_ms,
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            tbl.column("open"),
            tbl.column("high"),
            tbl.column("low"),
            tbl.column("close"),
            tbl.column("volume"),
            tbl.column("quote_volume"),
            tbl.column("count"),
            pa.repeat(pa.scalar("24x7", type=pa.string()), n),
            pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
        ],
        schema=BARS_1M_SCHEMA,
    )


def _dedup_sort_table(tbl: pa.Table, key_col: str) -> pa.Table:
    if tbl.num_rows <= 1:
        return tbl
    indices = pc.sort_indices(tbl, sort_keys=[(key_col, "ascending")])
    sorted_tbl = tbl.take(indices)
    # Check if strictly increasing (99.9% of cases -> fast path without extra work)
    col = sorted_tbl.column(key_col)
    if pc.count_distinct(col).as_py() == sorted_tbl.num_rows:
        return sorted_tbl
    # Rare overlap between monthly and daily zips: deduplicate via group_by / unique indices
    seen = set()
    keep = []
    for idx, val in enumerate(col.to_pylist()):
        if val not in seen:
            seen.add(val)
            keep.append(idx)
    return sorted_tbl.take(pa.array(keep, type=pa.int64()))


def backfill_symbol_1d(
    client: httpx.Client,
    market: str,
    entry: dict[str, Any],
    cur_month_days: list[date],
    prev_ym_str: str,
    clean_dir: Path,
) -> int:
    sym = entry["symbol"]
    # Skip BTCUSDT if root 1d file already ingested
    legacy_btc = clean_dir / "bars_1d" / "asset=crypto" / f"{sym}_{market}.parquet"
    if sym == "BTCUSDT" and legacy_btc.exists():
        return -1

    out_pq = clean_dir / "bars_1d" / "asset=crypto" / "exchange=binance" / f"market={market}" / f"{sym}.parquet"
    if out_pq.exists():
        return -1

    prefix = "spot" if market == "spot" else "futures/um"
    sid = f"CRYPTO:BINANCE:{sym}-{'SPOT' if market == 'spot' else 'PERP'}"
    quote_ccy = "USDC" if sym.endswith("USDC") else "USDT"
    source_tag = f"binance_vision_1d_{market}"

    months: list[str] = entry.get("months") or []
    last_ym = entry.get("last_ym")
    need_cur_days = entry.get("has_daily", False) and (last_ym is None or last_ym >= prev_ym_str)

    urls = [f"{BASE_URL}/{prefix}/monthly/klines/{sym}/1d/{sym}-1d-{ym}.zip" for ym in months]
    if need_cur_days:
        urls += [f"{BASE_URL}/{prefix}/daily/klines/{sym}/1d/{sym}-1d-{d.isoformat()}.zip" for d in cur_month_days]

    if not urls:
        return 0

    tables: list[pa.Table] = []
    with ThreadPoolExecutor(max_workers=6) as sub_pool:
        for b in sub_pool.map(lambda u: _get_bytes(client, u), urls):
            if b:
                t = _parse_1d_zip_arrow(b, sid, quote_ccy, source_tag)
                if t is not None:
                    tables.append(t)

    if not tables:
        return 0
    merged = _dedup_sort_table(pa.concat_tables(tables), "trade_date")
    _atomic_write_table(merged, out_pq)
    return merged.num_rows


def backfill_symbol_1m_all_years(
    client: httpx.Client,
    market: str,
    entry: dict[str, Any],
    cur_year: int,
    cur_month_days: list[date],
    prev_ym_str: str,
    clean_dir: Path,
) -> int:
    sym = entry["symbol"]
    if sym == "BTCUSDT":
        # Already 100% ingested in bars_1m/asset=crypto/year=*/month=*/BTCUSDT_{spot,perp}.parquet
        return -1

    prefix = "spot" if market == "spot" else "futures/um"
    sid = f"CRYPTO:BINANCE:{sym}-{'SPOT' if market == 'spot' else 'PERP'}"
    source_tag = f"binance_vision_1m_{market}"
    sym_dir = clean_dir / "bars_1m" / "asset=crypto" / "exchange=binance" / f"market={market}" / f"symbol={sym}"

    months: list[str] = entry.get("months") or []
    by_year: dict[int, list[str]] = {}
    for ym in months:
        y = int(ym[:4])
        by_year.setdefault(y, []).append(ym)

    last_ym = entry.get("last_ym")
    need_cur_days = entry.get("has_daily", False) and (last_ym is None or last_ym >= prev_ym_str)
    if need_cur_days:
        by_year.setdefault(cur_year, [])

    total_written = 0
    for y in sorted(by_year.keys()):
        out_pq = sym_dir / f"year={y:04d}.parquet"
        if out_pq.exists():
            continue

        urls = [f"{BASE_URL}/{prefix}/monthly/klines/{sym}/1m/{sym}-1m-{ym}.zip" for ym in by_year[y]]
        if y == cur_year and need_cur_days:
            urls += [f"{BASE_URL}/{prefix}/daily/klines/{sym}/1m/{sym}-1m-{d.isoformat()}.zip" for d in cur_month_days]
        if not urls:
            continue

        tables: list[pa.Table] = []
        with ThreadPoolExecutor(max_workers=4) as sub_pool:
            for b in sub_pool.map(lambda u: _get_bytes(client, u), urls):
                if b:
                    t = _parse_1m_zip_arrow(b, sid, source_tag)
                    if t is not None:
                        tables.append(t)

        if not tables:
            continue
        merged = _dedup_sort_table(pa.concat_tables(tables), "ts_utc_ms")
        _atomic_write_table(merged, out_pq)
        total_written += merged.num_rows

    return total_written


def _mark_btc_trades_paused(meta_dir: Path) -> None:
    bf_file = meta_dir / "btc_backfill_status.json"
    if not bf_file.exists():
        return
    try:
        data = json.loads(bf_file.read_text())
        data["status"] = "paused_trades"
        data["current_stage"] = "paused_for_universe_1d_1m"
        data["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        bf_file.write_text(json.dumps(data, ensure_ascii=False, indent=2))
    except Exception:
        pass


def run_universe_kline_backfill() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    _mark_btc_trades_paused(settings.meta_dir)

    manifest = json.loads(MANIFEST_PATH.read_text())
    perps: list[dict[str, Any]] = manifest["binance_um_perp"]
    spots: list[dict[str, Any]] = manifest["binance_spot_usdt"]

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    prev_month_end = yesterday.replace(day=1) - timedelta(days=1)
    prev_ym_str = f"{prev_month_end.year:04d}-{prev_month_end.month:02d}"
    cur_month_days: list[date] = []
    d_cur = yesterday.replace(day=1)
    while d_cur <= yesterday:
        cur_month_days.append(d_cur)
        d_cur += timedelta(days=1)

    # Split 1m into Core Priority (All Active Perps + Market Cap Top 350 Spot) vs Full Archive Tail
    core_1m_tasks: list[tuple[str, dict[str, Any]]] = []
    tail_1m_tasks: list[tuple[str, dict[str, Any]]] = []

    for p in perps:
        if p.get("qvol_24h", 0) > 0 or (p.get("last_ym") and p["last_ym"] >= prev_ym_str):
            core_1m_tasks.append(("perp", p))
        else:
            tail_1m_tasks.append(("perp", p))

    for sp in spots:
        is_active = sp.get("qvol_24h", 0) > 0 or (sp.get("last_ym") and sp["last_ym"] >= prev_ym_str)
        if is_active and sp.get("rank", 9999) <= 350:
            core_1m_tasks.append(("spot", sp))
        else:
            tail_1m_tasks.append(("spot", sp))

    # Interleave Core 1m by rank/volume so Top coins get BOTH Perp + Spot 1m early
    core_1m_tasks.sort(key=lambda item: (item[1].get("rank", 9999), -item[1].get("qvol_24h", 0.0), 0 if item[0] == "perp" else 1))

    tracker = UniverseTracker(
        settings.meta_dir / "crypto_kline_status.json",
        summary_meta={
            "perp_symbols": len(perps),
            "spot_symbols": len(spots),
            "core_1m_pairs": len(core_1m_tasks),
            "tail_1m_pairs": len(tail_1m_tasks),
        },
    )

    limits = httpx.Limits(max_connections=32, max_keepalive_connections=28)
    with httpx.Client(timeout=60.0, follow_redirects=True, limits=limits) as client:
        # Stage 1A: All Binance Perpetual Futures 1d K-lines
        logger.info("Starting Stage 1A: %d Binance Perp 1d K-lines...", len(perps))
        done_1a = 0
        with ThreadPoolExecutor(max_workers=5) as pool:
            futs = {
                pool.submit(backfill_symbol_1d, client, "perp", entry, cur_month_days, prev_ym_str, settings.clean_dir): entry["symbol"]
                for entry in perps
            }
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    logger.error("Perp 1d error %s: %s", sym, exc)
                done_1a += 1
                if done_1a % 5 == 0 or done_1a == len(perps):
                    tracker.update("1a_perp_bars_1d", done_1a, len(perps), f"PERP {sym}")

        # Stage 1B: All Binance Spot USDT 1d K-lines
        logger.info("Starting Stage 1B: %d Binance Spot 1d K-lines...", len(spots))
        done_1b = 0
        with ThreadPoolExecutor(max_workers=5) as pool:
            futs = {
                pool.submit(backfill_symbol_1d, client, "spot", entry, cur_month_days, prev_ym_str, settings.clean_dir): entry["symbol"]
                for entry in spots
            }
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    logger.error("Spot 1d error %s: %s", sym, exc)
                done_1b += 1
                if done_1b % 5 == 0 or done_1b == len(spots):
                    tracker.update("1b_spot_bars_1d", done_1b, len(spots), f"SPOT {sym}")

        # Stage 2A: Core Priority 1m K-lines (Active Perps + Top 350 Spot, ordered by Market Cap!)
        logger.info("Starting Stage 2A: %d Core Perp + Top Spot 1m K-lines...", len(core_1m_tasks))
        done_2a = 0
        # Process with bounded concurrency preserving priority order via sliding window
        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = {}
            it = iter(core_1m_tasks)
            for _ in range(4):
                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(
                        backfill_symbol_1m_all_years,
                        client, mkt, ent, yesterday.year, cur_month_days, prev_ym_str, settings.clean_dir
                    )
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

            while pending:
                done_set = next(as_completed(pending))
                label = pending.pop(done_set)
                try:
                    rows = done_set.result()
                    if rows > 0:
                        logger.info("Core 1m %s -> %d rows", label, rows)
                except Exception as exc:
                    logger.error("Core 1m error %s: %s", label, exc)
                done_2a += 1
                tracker.update("2a_core_bars_1m", done_2a, len(core_1m_tasks), label)

                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(
                        backfill_symbol_1m_all_years,
                        client, mkt, ent, yesterday.year, cur_month_days, prev_ym_str, settings.clean_dir
                    )
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

        # Stage 2B: Full Historical / Tail Spot & Delisted Perp 1m K-lines
        logger.info("Starting Stage 2B: %d Tail & Delisted 1m K-lines...", len(tail_1m_tasks))
        done_2b = 0
        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = {}
            it = iter(tail_1m_tasks)
            for _ in range(4):
                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(
                        backfill_symbol_1m_all_years,
                        client, mkt, ent, yesterday.year, cur_month_days, prev_ym_str, settings.clean_dir
                    )
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

            while pending:
                done_set = next(as_completed(pending))
                label = pending.pop(done_set)
                try:
                    rows = done_set.result()
                    if rows > 0:
                        logger.info("Tail 1m %s -> %d rows", label, rows)
                except Exception as exc:
                    logger.error("Tail 1m error %s: %s", label, exc)
                done_2b += 1
                if done_2b % 3 == 0 or done_2b == len(tail_1m_tasks):
                    tracker.update("2b_tail_bars_1m", done_2b, len(tail_1m_tasks), label)

                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(
                        backfill_symbol_1m_all_years,
                        client, mkt, ent, yesterday.year, cur_month_days, prev_ym_str, settings.clean_dir
                    )
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

    tracker.finish()
    logger.info("ALL CRYPTO UNIVERSE 1D & 1M K-LINES COMPLETED!")


if __name__ == "__main__":
    run_universe_kline_backfill()
