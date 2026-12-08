"""Tier-1 Crypto Derivatives Full-History Backfill (All 975 Binance Perps).

1. Stage D1 (`d1_perp_funding_rates`):
   All 975 Binance USDT/USDC Perpetual Futures (active + delisted) full-history 8h/4h `fundingRate`
   from 2020-01 to present -> `/data/hot/lake/clean/funding_rates/exchange=binance/market=perp/{SYM}.parquet`
2. Stage D2 (`d2_perp_metrics_5m`):
   All Binance Perpetual Futures full-history 5-minute Open Interest, USD OI, Top-Trader L/S,
   Global L/S, and Taker Buy/Sell Ratio (`2021-12-01` to yesterday), partitioned by `(symbol, year)` ->
   `/data/hot/lake/clean/deriv_metrics/exchange=binance/symbol={SYM}/year={YYYY}.parquet`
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
from quant_hub.schemas import DERIV_METRICS_SCHEMA, FUNDING_RATES_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [deriv_hist] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("deriv_hist")

BASE_URL = "https://data.binance.vision/data"
MANIFEST_PATH = Path(__file__).with_name("crypto_universe_manifest.json")


def _atomic_write_pq(tbl: pa.Table, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        pq.write_table(
            tbl,
            tmp,
            compression="zstd",
            compression_level=3,
            use_dictionary=True,
            write_statistics=True,
            row_group_size=250_000,
        )
        os.replace(tmp, dst)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _dedup_sort(tbl: pa.Table, key_col: str) -> pa.Table:
    if tbl.num_rows <= 1:
        return tbl
    idx = pc.sort_indices(tbl, sort_keys=[(key_col, "ascending")])
    st = tbl.take(idx)
    col = st.column(key_col)
    if pc.count_distinct(col).as_py() == st.num_rows:
        return st
    seen = set()
    keep = []
    for i, v in enumerate(col.to_pylist()):
        if v not in seen:
            seen.add(v)
            keep.append(i)
    return st.take(pa.array(keep, type=pa.int64()))


class DerivTracker:
    def __init__(self, status_file: Path, meta_info: dict[str, Any]) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "initializing",
            "scope": meta_info,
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
            r = client.get(url)
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.content
        except Exception as exc:
            if attempt + 1 >= retries:
                logger.warning("GET failed %s: %s", url, exc)
                return None
            time.sleep(1.0 * (attempt + 1))
    return None


def _parse_funding_zip(zip_bytes: bytes, sid: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not names:
            return None
        raw = pacsv.read_csv(
            zf.open(names[0]),
            convert_options=pacsv.ConvertOptions(
                strings_can_be_null=True,
                column_types={"calc_time": pa.int64(), "last_funding_rate": pa.float64()},
                include_columns=["calc_time", "last_funding_rate"],
            ),
        )
    n = raw.num_rows
    if n == 0:
        return None
    return pa.Table.from_arrays(
        [
            raw.column("calc_time"),
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            raw.column("last_funding_rate"),
            pa.repeat(pa.scalar(None, type=pa.float64()), n),
            pa.repeat(pa.scalar("binance_vision_fundingRate", type=pa.string()), n),
        ],
        schema=FUNDING_RATES_SCHEMA,
    )


def _parse_metrics_zip(zip_bytes: bytes, sid: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not names:
            return None
        raw = pacsv.read_csv(
            zf.open(names[0]),
            convert_options=pacsv.ConvertOptions(
                strings_can_be_null=True,
                column_types={
                    "create_time": pa.string(),
                    "sum_open_interest": pa.float64(),
                    "sum_open_interest_value": pa.float64(),
                    "count_toptrader_long_short_ratio": pa.float64(),
                    "sum_toptrader_long_short_ratio": pa.float64(),
                    "count_long_short_ratio": pa.float64(),
                    "sum_taker_long_short_vol_ratio": pa.float64(),
                },
                include_columns=[
                    "create_time",
                    "sum_open_interest",
                    "sum_open_interest_value",
                    "count_toptrader_long_short_ratio",
                    "sum_toptrader_long_short_ratio",
                    "count_long_short_ratio",
                    "sum_taker_long_short_vol_ratio",
                ],
            ),
        )
    n = raw.num_rows
    if n == 0:
        return None
    ts_parsed = pc.strptime(raw.column("create_time"), format="%Y-%m-%d %H:%M:%S", unit="ms")
    ts_ms = pc.cast(ts_parsed, pa.int64())
    return pa.Table.from_arrays(
        [
            ts_ms,
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            raw.column("sum_open_interest"),
            raw.column("sum_open_interest_value"),
            raw.column("count_toptrader_long_short_ratio"),
            raw.column("sum_toptrader_long_short_ratio"),
            raw.column("count_long_short_ratio"),
            raw.column("sum_taker_long_short_vol_ratio"),
            pa.repeat(pa.scalar("binance_vision_metrics", type=pa.string()), n),
        ],
        schema=DERIV_METRICS_SCHEMA,
    )


def backfill_symbol_funding(client: httpx.Client, entry: dict[str, Any], clean_dir: Path) -> int:
    sym = entry["symbol"]
    if sym == "BTCUSDT" and any((clean_dir / "funding_rates" / "exchange=binance" / "symbol=BTCUSDT").glob("*.parquet")):
        return -1
    out_pq = clean_dir / "funding_rates" / "exchange=binance" / "market=perp" / f"{sym}.parquet"
    if out_pq.exists():
        return -1

    months = [ym for ym in (entry.get("months") or []) if ym >= "2020-01"]
    if not months:
        return 0
    sid = f"CRYPTO:BINANCE:{sym}-PERP"
    urls = [f"{BASE_URL}/futures/um/monthly/fundingRate/{sym}/{sym}-fundingRate-{ym}.zip" for ym in months]

    tbls: list[pa.Table] = []
    with ThreadPoolExecutor(max_workers=6) as sub:
        for b in sub.map(lambda u: _get_bytes(client, u), urls):
            if b:
                t = _parse_funding_zip(b, sid)
                if t is not None:
                    tbls.append(t)
    if not tbls:
        return 0
    merged = _dedup_sort(pa.concat_tables(tbls), "ts_utc_ms")
    _atomic_write_pq(merged, out_pq)
    return merged.num_rows


def _dates_for_symbol_year(entry: dict[str, Any], y: int, yesterday: date, prev_ym: str) -> list[date]:
    # Binance futures 5m metrics began on 2021-12-01
    min_d = date(2021, 12, 1)
    months_in_y = sorted(int(ym[5:7]) for ym in (entry.get("months") or []) if int(ym[:4]) == y and ym >= "2021-12")
    last_ym = entry.get("last_ym")
    if y == yesterday.year and entry.get("has_daily") and (last_ym is None or last_ym >= prev_ym):
        if yesterday.month not in months_in_y:
            months_in_y.append(yesterday.month)
    if not months_in_y:
        return []

    out: list[date] = []
    for m in sorted(set(months_in_y)):
        d_start = max(date(y, m, 1), min_d)
        nxt = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
        d_end = min(nxt - timedelta(days=1), yesterday)
        cur = d_start
        while cur <= d_end:
            out.append(cur)
            cur += timedelta(days=1)
    return out


def backfill_symbol_metrics(
    client: httpx.Client,
    entry: dict[str, Any],
    yesterday: date,
    prev_ym: str,
    clean_dir: Path,
) -> int:
    sym = entry["symbol"]
    sym_dir = clean_dir / "deriv_metrics" / "exchange=binance" / f"symbol={sym}"
    if sym == "BTCUSDT" and len(list(sym_dir.glob("*.parquet"))) >= 6:
        return -1

    sid = f"CRYPTO:BINANCE:{sym}-PERP"
    years = sorted(
        {int(ym[:4]) for ym in (entry.get("months") or []) if ym >= "2021-12"}
        | ({yesterday.year} if entry.get("has_daily") and (entry.get("last_ym") is None or entry["last_ym"] >= prev_ym) else set())
    )
    total_rows = 0
    for y in years:
        out_pq = sym_dir / f"year={y:04d}.parquet"
        if out_pq.exists():
            continue
        days = _dates_for_symbol_year(entry, y, yesterday, prev_ym)
        if not days:
            continue
        urls = [f"{BASE_URL}/futures/um/daily/metrics/{sym}/{sym}-metrics-{d.isoformat()}.zip" for d in days]
        tbls: list[pa.Table] = []
        with ThreadPoolExecutor(max_workers=12) as sub:
            for b in sub.map(lambda u: _get_bytes(client, u), urls):
                if b:
                    t = _parse_metrics_zip(b, sid)
                    if t is not None:
                        tbls.append(t)
        if not tbls:
            continue
        merged = _dedup_sort(pa.concat_tables(tbls), "ts_utc_ms")
        _atomic_write_pq(merged, out_pq)
        total_rows += merged.num_rows
    return total_rows


def run_deriv_history_backfill() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    manifest = json.loads(MANIFEST_PATH.read_text())
    perps: list[dict[str, Any]] = manifest["binance_um_perp"]

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    prev_end = yesterday.replace(day=1) - timedelta(days=1)
    prev_ym = f"{prev_end.year:04d}-{prev_end.month:02d}"

    tracker = DerivTracker(
        settings.meta_dir / "tier1_deriv_status.json",
        meta_info={"perp_symbols": len(perps)},
    )

    limits = httpx.Limits(max_connections=36, max_keepalive_connections=30)
    with httpx.Client(timeout=45.0, follow_redirects=True, limits=limits) as client:
        # Stage D1: All 975 Perps Funding Rates (fast!)
        logger.info("Stage D1: Backfilling %d Perps full-history funding rates...", len(perps))
        done_d1 = 0
        with ThreadPoolExecutor(max_workers=5) as pool:
            futs = {pool.submit(backfill_symbol_funding, client, ent, settings.clean_dir): ent["symbol"] for ent in perps}
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    logger.error("Funding error %s: %s", sym, exc)
                done_d1 += 1
                if done_d1 % 5 == 0 or done_d1 == len(perps):
                    tracker.update("d1_perp_funding_rates", done_d1, len(perps), sym)

        # Stage D2: All 975 Perps 5m OI & Long/Short Metrics (ordered by Market Cap / Volume!)
        logger.info("Stage D2: Backfilling %d Perps full-history 5m OI & L/S metrics...", len(perps))
        done_d2 = 0
        with ThreadPoolExecutor(max_workers=3) as pool:
            pending = {}
            it = iter(perps)
            for _ in range(3):
                nxt = next(it, None)
                if nxt is not None:
                    f = pool.submit(backfill_symbol_metrics, client, nxt, yesterday, prev_ym, settings.clean_dir)
                    pending[f] = nxt["symbol"]

            while pending:
                done_f = next(as_completed(pending))
                sym = pending.pop(done_f)
                try:
                    rows = done_f.result()
                    if rows > 0:
                        logger.info("Metrics 5m %s -> %d rows", sym, rows)
                except Exception as exc:
                    logger.error("Metrics error %s: %s", sym, exc)
                done_d2 += 1
                tracker.update("d2_perp_metrics_5m", done_d2, len(perps), sym)

                nxt = next(it, None)
                if nxt is not None:
                    f = pool.submit(backfill_symbol_metrics, client, nxt, yesterday, prev_ym, settings.clean_dir)
                    pending[f] = nxt["symbol"]

    tracker.finish()
    logger.info("ALL 975 PERPS FUNDING RATES & 5M OI METRICS COMPLETED!")


if __name__ == "__main__":
    run_deriv_history_backfill()
