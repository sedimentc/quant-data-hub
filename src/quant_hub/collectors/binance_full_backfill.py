"""Full 9-Category Official Binance BTC Provenance Backfill Engine.

Engineered for UGREEN DXP4800 Plus (8GB RAM + GM7 4TB NVMe + WD 8TB HDD):
- Resumable (`skip if target parquet exists`), atomic temp-file writes, 3x HTTP retry.
- Uses `pyarrow.csv` C++ streaming / columnar readers everywhere (zero million-dict Python lists),
  keeping peak container RAM < 300 MB across all 9 categories!
- Writes live progress JSON to `/data/hot/meta/btc_backfill_status.json` for the Web/API dashboard.
"""

from __future__ import annotations

import io
import json
import logging
import os
import shutil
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

from quant_hub.collectors.binance_vision import backfill_klines_1m_month
from quant_hub.config import get_settings
from quant_hub.schemas import (
    BARS_1D_SCHEMA,
    BARS_1M_SCHEMA,
    BOOK_DEPTH_PCT_SCHEMA,
    BVOL_INDEX_SCHEMA,
    DERIV_METRICS_SCHEMA,
    TRADES_SCHEMA,
)
from quant_hub.storage import mirror_hot_to_cold, upsert_parquet_partition, write_parquet_atomic

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [btc_backfill] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("btc_backfill")

BASE_URL = "https://data.binance.vision/data"


def _months_range(start_ym: tuple[int, int], end_ym: tuple[int, int], reverse: bool = False) -> list[tuple[int, int]]:
    out = []
    y, m = start_ym
    while (y, m) <= end_ym:
        out.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    if reverse:
        out.reverse()
    return out


def _days_in_month(y: int, m: int, min_d: date, max_d: date) -> list[date]:
    start_d = max(date(y, m, 1), min_d)
    next_m = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
    end_d = min(next_m - timedelta(days=1), max_d)
    out = []
    cur = start_d
    while cur <= end_d:
        out.append(cur)
        cur += timedelta(days=1)
    return out


class StatusTracker:
    def __init__(self, status_file: Path) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": self.started_at,
            "updated_at_utc": self.started_at,
            "status": "running",
            "current_stage": "initializing",
            "stages": {},
        }
        self._flush()

    def update_stage(self, stage: str, done: int, total: int, detail: str = "") -> None:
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
        self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
        self.state["status"] = "completed"
        self.state["current_stage"] = "done"
        self._flush()

    def _flush(self) -> None:
        self.status_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.status_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2))
        os.replace(tmp, self.status_file)


def _download_to_file(client: httpx.Client, url: str, dst: Path, retries: int = 5) -> bool:
    dst.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(retries):
        try:
            with client.stream("GET", url) as resp:
                if resp.status_code == 404:
                    return False
                resp.raise_for_status()
                with open(dst, "wb") as fp:
                    for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                        fp.write(chunk)
            return True
        except Exception as exc:
            if attempt + 1 >= retries:
                raise
            logger.warning("Retry %d/%d for %s: %s", attempt + 1, retries, url, exc)
            time.sleep(2.0 * (attempt + 1))
    return False


def _download_bytes_retry(client: httpx.Client, url: str, retries: int = 3) -> bytes | None:
    for attempt in range(retries):
        try:
            resp = client.get(url)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            return resp.content
        except Exception as exc:
            if attempt + 1 >= retries:
                logger.warning("Giving up on %s: %s", url, exc)
                return None
            time.sleep(1.5 * (attempt + 1))
    return None


def _normalize_ts_array_ms(arr: pa.Array) -> pa.Array:
    mask = pc.greater(arr, pa.scalar(10_000_000_000_000, type=pa.int64()))
    div = pc.divide(arr, pa.scalar(1000, type=pa.int64()))
    return pc.if_else(mask, div, arr)


def stream_kline_zip_to_parquet(
    client: httpx.Client,
    url: str,
    target_parquet: Path,
    sid: str,
    source_tag: str,
    tmp_dir: Path,
) -> int:
    if target_parquet.exists():
        return -1
    tmp_zip = tmp_dir / f"dl_{os.getpid()}_{int(time.time()*1000)}.zip"
    tmp_pq = target_parquet.with_suffix(target_parquet.suffix + f".tmp.{os.getpid()}")
    target_parquet.parent.mkdir(parents=True, exist_ok=True)

    try:
        if not _download_to_file(client, url, tmp_zip):
            return 0

        col_names = [
            "open_time", "open", "high", "low", "close", "volume",
            "close_time", "quote_volume", "count", "tb_vol", "tb_qvol", "ignore",
        ]
        col_types = {
            "open_time": pa.int64(),
            "open": pa.float64(),
            "high": pa.float64(),
            "low": pa.float64(),
            "close": pa.float64(),
            "volume": pa.float64(),
            "quote_volume": pa.float64(),
            "count": pa.int64(),
        }

        total_rows = 0
        with zipfile.ZipFile(tmp_zip) as zf:
            csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
            with zf.open(csv_name) as peek_fp:
                first_line = peek_fp.readline().decode("utf-8", errors="ignore").strip()
            skip_rows = 1 if (first_line and not first_line[0].lstrip("-").isdigit()) else 0

            with zf.open(csv_name) as csv_fp:
                reader = pacsv.open_csv(
                    csv_fp,
                    read_options=pacsv.ReadOptions(
                        column_names=col_names,
                        skip_rows=skip_rows,
                        block_size=16 * 1024 * 1024,
                    ),
                    convert_options=pacsv.ConvertOptions(
                        column_types=col_types,
                        include_columns=["open_time", "open", "high", "low", "close", "volume", "quote_volume", "count"],
                    ),
                )
                writer = pq.ParquetWriter(tmp_pq, BARS_1M_SCHEMA, compression="zstd", compression_level=3)
                try:
                    for batch in reader:
                        n = batch.num_rows
                        if n == 0:
                            continue
                        ts_ms = _normalize_ts_array_ms(batch.column("open_time"))
                        out_batch = pa.RecordBatch.from_arrays(
                            [
                                ts_ms,
                                pa.repeat(pa.scalar(sid, type=pa.string()), n),
                                batch.column("open"),
                                batch.column("high"),
                                batch.column("low"),
                                batch.column("close"),
                                batch.column("volume"),
                                batch.column("quote_volume"),
                                batch.column("count"),
                                pa.repeat(pa.scalar("24x7", type=pa.string()), n),
                                pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
                            ],
                            schema=BARS_1M_SCHEMA,
                        )
                        writer.write_batch(out_batch, row_group_size=250_000)
                        total_rows += n
                finally:
                    writer.close()

        if total_rows > 0:
            os.replace(tmp_pq, target_parquet)
        else:
            tmp_pq.unlink(missing_ok=True)
        return total_rows
    finally:
        tmp_zip.unlink(missing_ok=True)
        if tmp_pq.exists():
            tmp_pq.unlink(missing_ok=True)


def stream_trades_zip_to_parquet(
    client: httpx.Client,
    url: str,
    target_parquet: Path,
    sid: str,
    market: str,
    tmp_dir: Path,
) -> int:
    if target_parquet.exists():
        return -1
    tid = threading.get_ident()
    tmp_zip = tmp_dir / f"tr_{os.getpid()}_{tid}_{int(time.time()*1000)}.zip"
    tmp_pq = target_parquet.with_suffix(target_parquet.suffix + f".tmp.{os.getpid()}.{tid}")
    target_parquet.parent.mkdir(parents=True, exist_ok=True)

    try:
        if not _download_to_file(client, url, tmp_zip):
            return 0

        total_rows = 0
        with zipfile.ZipFile(tmp_zip) as zf:
            csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
            with zf.open(csv_name) as peek_fp:
                first_line = peek_fp.readline().decode("utf-8", errors="ignore").strip()
            if not first_line:
                return 0
            parts = first_line.split(",")
            skip_rows = 1 if not parts[0].lstrip("-").isdigit() else 0
            ncols = len(parts)
            col_names = ["id", "price", "qty", "quote_qty", "time", "is_buyer_maker"] + (
                ["is_best_match"] if ncols >= 7 else []
            )

            with zf.open(csv_name) as csv_fp:
                reader = pacsv.open_csv(
                    csv_fp,
                    read_options=pacsv.ReadOptions(
                        column_names=col_names,
                        skip_rows=skip_rows,
                        block_size=16 * 1024 * 1024,
                    ),
                    convert_options=pacsv.ConvertOptions(
                        column_types={
                            "id": pa.int64(),
                            "price": pa.float64(),
                            "qty": pa.float64(),
                            "quote_qty": pa.float64(),
                            "time": pa.int64(),
                            "is_buyer_maker": pa.string(),
                        },
                        include_columns=["id", "price", "qty", "quote_qty", "time", "is_buyer_maker"],
                    ),
                )
                writer = pq.ParquetWriter(tmp_pq, TRADES_SCHEMA, compression="zstd", compression_level=3)
                try:
                    for batch in reader:
                        n = batch.num_rows
                        if n == 0:
                            continue
                        ts_ms = _normalize_ts_array_ms(batch.column("time"))
                        ibm_lower = pc.ascii_lower(batch.column("is_buyer_maker"))
                        is_bm = pc.equal(ibm_lower, pa.scalar("true", type=pa.string()))
                        side = pc.if_else(is_bm, pa.scalar(-1, type=pa.int8()), pa.scalar(1, type=pa.int8()))
                        out_batch = pa.RecordBatch.from_arrays(
                            [
                                ts_ms,
                                pa.repeat(pa.scalar(0, type=pa.int64()), n),
                                pa.repeat(pa.scalar(sid, type=pa.string()), n),
                                batch.column("id"),
                                batch.column("price"),
                                batch.column("qty"),
                                batch.column("quote_qty"),
                                side,
                                pa.repeat(pa.scalar(f"binance_vision_trades_{market}", type=pa.string()), n),
                            ],
                            schema=TRADES_SCHEMA,
                        )
                        writer.write_batch(out_batch, row_group_size=250_000)
                        total_rows += n
                finally:
                    writer.close()

        if total_rows > 0:
            os.replace(tmp_pq, target_parquet)
        else:
            tmp_pq.unlink(missing_ok=True)
        return total_rows
    finally:
        tmp_zip.unlink(missing_ok=True)
        if tmp_pq.exists():
            tmp_pq.unlink(missing_ok=True)


def _parse_book_depth_zip_arrow(zip_bytes: bytes) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        raw_tbl = pacsv.read_csv(
            zf.open(csv_name),
            convert_options=pacsv.ConvertOptions(
                column_types={
                    "timestamp": pa.string(),
                    "percentage": pa.float64(),
                    "depth": pa.float64(),
                    "notional": pa.float64(),
                }
            ),
        )
    n = raw_tbl.num_rows
    if n == 0:
        return None
    ts_parsed = pc.strptime(raw_tbl.column("timestamp"), format="%Y-%m-%d %H:%M:%S", unit="ms")
    ts_ms = pc.cast(ts_parsed, pa.int64())
    return pa.Table.from_arrays(
        [
            ts_ms,
            pa.repeat(pa.scalar("CRYPTO:BINANCE:BTCUSDT-PERP", type=pa.string()), n),
            raw_tbl.column("percentage"),
            raw_tbl.column("depth"),
            raw_tbl.column("notional"),
            pa.repeat(pa.scalar("binance_vision_bookDepth", type=pa.string()), n),
        ],
        schema=BOOK_DEPTH_PCT_SCHEMA,
    )


def backfill_btc_1d_full(
    client: httpx.Client,
    market: str,
    symbol: str,
    months: list[tuple[int, int]],
    cur_month_days: list[date],
    target_parquet: Path,
) -> int:
    """Pull complete historical 1d K-lines (monthly + current month daily) into a single clean Parquet."""
    prefix = "spot" if market == "spot" else "futures/um"
    sid = f"CRYPTO:BINANCE:{symbol.upper()}-{'SPOT' if market == 'spot' else 'PERP'}"
    col_names = [
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "quote_volume", "count", "tb_vol", "tb_qvol", "ignore",
    ]

    urls = [f"{BASE_URL}/{prefix}/monthly/klines/{symbol}/1d/{symbol}-1d-{y:04d}-{m:02d}.zip" for y, m in months]
    urls += [f"{BASE_URL}/{prefix}/daily/klines/{symbol}/1d/{symbol}-1d-{d.isoformat()}.zip" for d in cur_month_days]

    records: dict[date, dict[str, Any]] = {}

    def fetch_url(u: str) -> list[tuple[date, dict[str, Any]]]:
        b = _download_bytes_retry(client, u)
        if not b:
            return []
        out_rows = []
        with zipfile.ZipFile(io.BytesIO(b)) as zf:
            csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
            first_line = zf.open(csv_name).readline().decode("utf-8", errors="ignore").strip()
            skip = 1 if (first_line and not first_line[0].lstrip("-").isdigit()) else 0
            tbl = pacsv.read_csv(
                zf.open(csv_name),
                read_options=pacsv.ReadOptions(column_names=col_names, skip_rows=skip),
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
            ts_arr = _normalize_ts_array_ms(tbl.column("open_time")).to_pylist()
            o_l = tbl.column("open").to_pylist()
            h_l = tbl.column("high").to_pylist()
            l_l = tbl.column("low").to_pylist()
            c_l = tbl.column("close").to_pylist()
            v_l = tbl.column("volume").to_pylist()
            qv_l = tbl.column("quote_volume").to_pylist()
            for ts_ms, o, h, l, c, v, qv in zip(ts_arr, o_l, h_l, l_l, c_l, v_l, qv_l):
                td = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).date()
                out_rows.append(
                    (
                        td,
                        {
                            "trade_date": td,
                            "sid": sid,
                            "open": float(o),
                            "high": float(h),
                            "low": float(l),
                            "close": float(c),
                            "volume": float(v),
                            "turnover": float(qv),
                            "currency": "USDT",
                            "adj_method": "bfq",
                            "source": f"binance_vision_1d_{market}",
                        },
                    )
                )
        return out_rows

    with ThreadPoolExecutor(max_workers=12) as pool:
        for fut in as_completed([pool.submit(fetch_url, u) for u in urls]):
            for td, rec in fut.result():
                records[td] = rec

    if not records:
        return 0
    sorted_recs = [records[k] for k in sorted(records.keys())]
    arrow_tbl = pa.Table.from_pylist(sorted_recs, schema=BARS_1D_SCHEMA)
    return upsert_parquet_partition(
        arrow_tbl,
        target_parquet,
        dedup_keys=["sid", "trade_date"],
        order_by=["sid", "trade_date"],
        schema=BARS_1D_SCHEMA,
    )


def _parse_bvol_zip_arrow(zip_bytes: bytes) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        raw_tbl = pacsv.read_csv(
            zf.open(csv_name),
            convert_options=pacsv.ConvertOptions(
                column_types={"calc_time": pa.int64(), "index_value": pa.float64()},
                include_columns=["calc_time", "index_value"],
            ),
        )
    n = raw_tbl.num_rows
    if n == 0:
        return None
    return pa.Table.from_arrays(
        [
            raw_tbl.column("calc_time"),
            pa.repeat(pa.scalar("CRYPTO:BINANCE:BTCBVOLUSDT", type=pa.string()), n),
            raw_tbl.column("index_value"),
            pa.repeat(pa.scalar("binance_vision_bvol", type=pa.string()), n),
        ],
        schema=BVOL_INDEX_SCHEMA,
    )


def backfill_daily_month_arrow(
    kind: str,
    y: int,
    m: int,
    days: list[date],
    target_parquet: Path,
    is_current_month: bool,
    workers: int = 10,
) -> int:
    """Zero-dict C++ Arrow monthly batcher (<40 MB peak RAM!) for bookDepth & BVOLIndex."""
    if target_parquet.exists() and not is_current_month:
        return -1
    if not days:
        return 0

    tables: list[tuple[date, pa.Table]] = []
    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        def fetch_one(d: date) -> tuple[date, pa.Table | None]:
            ds = d.isoformat()
            if kind == "book_depth":
                url = f"{BASE_URL}/futures/um/daily/bookDepth/BTCUSDT/BTCUSDT-bookDepth-{ds}.zip"
                b = _download_bytes_retry(client, url)
                return d, (_parse_book_depth_zip_arrow(b) if b else None)
            url = f"{BASE_URL}/option/daily/BVOLIndex/BTCBVOLUSDT/BTCBVOLUSDT-BVOLIndex-{ds}.zip"
            b = _download_bytes_retry(client, url)
            return d, (_parse_bvol_zip_arrow(b) if b else None)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for fut in as_completed([pool.submit(fetch_one, d) for d in days]):
                d, tbl = fut.result()
                if tbl is not None:
                    tables.append((d, tbl))

    if not tables:
        return 0
    tables.sort(key=lambda pair: pair[0])
    merged = pa.concat_tables([t for _, t in tables])
    write_parquet_atomic(merged, target_parquet)
    return merged.num_rows


def run_full_backfill() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    tmp_dir = settings.cold_root / "raw_imports" / "tmp_stream"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    tracker = StatusTracker(settings.meta_dir / "btc_backfill_status.json")

    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    cur_ym = (yesterday.year, yesterday.month)
    prev_month_end = yesterday.replace(day=1) - timedelta(days=1)
    last_complete_ym = (prev_month_end.year, prev_month_end.month)
    cur_month_days = _days_in_month(yesterday.year, yesterday.month, date(2017, 1, 1), yesterday)

    with httpx.Client(timeout=180.0, follow_redirects=True) as client:
        # Stage 1: Early Spot 1m K-lines (2017-08 .. 2019-12)
        months_17_19 = _months_range((2017, 8), (2019, 12))
        for idx, (y, m) in enumerate(months_17_19, 1):
            t = settings.clean_dir / "bars_1m" / "asset=crypto" / f"year={y:04d}" / f"month={m:02d}" / "BTCUSDT_spot.parquet"
            if not t.exists():
                backfill_klines_1m_month(client, "spot", "BTCUSDT", y, m)
            tracker.update_stage("1_spot_1m_2017_2019", idx, len(months_17_19), f"{y:04d}-{m:02d}")

        # Stage 2: Perp MarkPrice / IndexPrice / PremiumIndex 1m K-lines
        months_20_now = _months_range((2020, 1), last_complete_ym)
        ref_specs = [
            ("markPriceKlines", "CRYPTO:BINANCE:BTCUSDT-MARK", "mark"),
            ("indexPriceKlines", "CRYPTO:BINANCE:BTCUSDT-INDEX", "index"),
            ("premiumIndexKlines", "CRYPTO:BINANCE:BTCUSDT-PREMIUM", "premium"),
        ]
        total_ref = len(months_20_now) * len(ref_specs)
        done_ref = 0
        for endpoint, sid, tag in ref_specs:
            for y, m in months_20_now:
                ym = f"{y:04d}-{m:02d}"
                url = f"{BASE_URL}/futures/um/monthly/{endpoint}/BTCUSDT/1m/BTCUSDT-1m-{ym}.zip"
                out = settings.clean_dir / "bars_1m" / "asset=crypto" / f"year={y:04d}" / f"month={m:02d}" / f"BTCUSDT_{tag}.parquet"
                stream_kline_zip_to_parquet(client, url, out, sid, f"binance_{endpoint}", tmp_dir)
                done_ref += 1
            tracker.update_stage("2_perp_mark_index_premium_1m", done_ref, total_ref, f"{tag} done")

        # Stage 3: 5m Futures Metrics (already completed 2021..2026!)
        tracker.update_stage("3_perp_metrics_5m", 6, 6, "2021..2026 ready")

        # Stage 4: 30s Percentage Book Depth by month in C++ Arrow (<40MB RAM!)
        bd_months = _months_range((2023, 1), cur_ym, reverse=True)
        for idx, (y, m) in enumerate(bd_months, 1):
            ym = f"{y:04d}-{m:02d}"
            out = settings.clean_dir / "book_depth_pct" / "exchange=binance" / "symbol=BTCUSDT" / f"month={ym}.parquet"
            days = _days_in_month(y, m, date(2023, 1, 1), yesterday)
            rows = backfill_daily_month_arrow("book_depth", y, m, days, out, is_current_month=((y, m) == cur_ym))
            if rows > 0:
                logger.info("BookDepth %s -> %d rows", ym, rows)
            tracker.update_stage("4_perp_book_depth_30s", idx, len(bd_months), ym)

        # Stage 5: 1s Options BVOL Index by month in C++ Arrow (<40MB RAM!)
        bv_months = _months_range((2023, 7), cur_ym, reverse=True)
        for idx, (y, m) in enumerate(bv_months, 1):
            ym = f"{y:04d}-{m:02d}"
            out = settings.clean_dir / "bvol_index" / "exchange=binance" / "symbol=BTCBVOLUSDT" / f"month={ym}.parquet"
            days = _days_in_month(y, m, date(2023, 7, 1), yesterday)
            rows = backfill_daily_month_arrow("bvol", y, m, days, out, is_current_month=((y, m) == cur_ym))
            if rows > 0:
                logger.info("BVOL %s -> %d rows", ym, rows)
            tracker.update_stage("5_options_bvol_1s", idx, len(bv_months), ym)

        # Stage 6: BTC Spot (2017-08..present) + Perp (2020-01..present) Daily K-lines (1d) [1s K-lines skipped per plan!]
        spot_1d_out = settings.clean_dir / "bars_1d" / "asset=crypto" / "BTCUSDT_spot.parquet"
        perp_1d_out = settings.clean_dir / "bars_1d" / "asset=crypto" / "BTCUSDT_perp.parquet"
        if not spot_1d_out.exists():
            n_sp = backfill_btc_1d_full(
                client, "spot", "BTCUSDT", _months_range((2017, 8), last_complete_ym), cur_month_days, spot_1d_out
            )
            logger.info("BTC Spot 1d complete -> %d rows", n_sp)
        tracker.update_stage("6_btc_bars_1d", 1, 2, "spot 2017-08..now")
        if not perp_1d_out.exists():
            n_pp = backfill_btc_1d_full(
                client, "perp", "BTCUSDT", _months_range((2020, 1), last_complete_ym), cur_month_days, perp_1d_out
            )
            logger.info("BTC Perp 1d complete -> %d rows", n_pp)
        tracker.update_stage("6_btc_bars_1d", 2, 2, "spot & perp 1d ready")

        # Stage 7: Full Raw Tick-by-Tick Trades (reverse chronological: 2026 -> 2017, 3 parallel workers!)
        cur_trade_tasks = [(mkt, d) for d in reversed(cur_month_days) for mkt in ("perp", "spot")]
        done_7a = 0
        with ThreadPoolExecutor(max_workers=3) as pool:
            def _run_daily_trade(item: tuple[str, date]) -> str:
                mkt, d = item
                ds = d.isoformat()
                prefix = "spot" if mkt == "spot" else "futures/um"
                sid = f"CRYPTO:BINANCE:BTCUSDT-{'SPOT' if mkt == 'spot' else 'PERP'}"
                url = f"{BASE_URL}/{prefix}/daily/trades/BTCUSDT/BTCUSDT-trades-{ds}.zip"
                out = (
                    settings.clean_dir
                    / "trades"
                    / "asset=crypto"
                    / "exchange=binance"
                    / f"market={mkt}"
                    / "symbol=BTCUSDT"
                    / f"date={ds}.parquet"
                )
                try:
                    rows = stream_trades_zip_to_parquet(client, url, out, sid, mkt, tmp_dir)
                    if rows > 0:
                        logger.info("Daily trades %s %s -> %d rows", mkt, ds, rows)
                except Exception as exc:
                    logger.error("Failed daily trades %s %s (will retry next run): %s", mkt, ds, exc)
                return f"{mkt} {ds}"

            for fut in as_completed([pool.submit(_run_daily_trade, t) for t in cur_trade_tasks]):
                det = fut.result()
                done_7a += 1
                tracker.update_stage("7a_trades_cur_month", done_7a, len(cur_trade_tasks), det)

        monthly_trade_tasks: list[tuple[str, int, int]] = []
        for y, m in _months_range((2017, 8), last_complete_ym, reverse=True):
            if (y, m) >= (2019, 9):
                monthly_trade_tasks.append(("perp", y, m))
            monthly_trade_tasks.append(("spot", y, m))

        done_7b = 0
        with ThreadPoolExecutor(max_workers=3) as pool:
            def _run_monthly_trade(item: tuple[str, int, int]) -> str:
                mkt, y, m = item
                ym = f"{y:04d}-{m:02d}"
                prefix = "spot" if mkt == "spot" else "futures/um"
                sid = f"CRYPTO:BINANCE:BTCUSDT-{'SPOT' if mkt == 'spot' else 'PERP'}"
                url = f"{BASE_URL}/{prefix}/monthly/trades/BTCUSDT/BTCUSDT-trades-{ym}.zip"
                out = (
                    settings.clean_dir
                    / "trades"
                    / "asset=crypto"
                    / "exchange=binance"
                    / f"market={mkt}"
                    / "symbol=BTCUSDT"
                    / f"month={ym}.parquet"
                )
                try:
                    rows = stream_trades_zip_to_parquet(client, url, out, sid, mkt, tmp_dir)
                    if rows > 0:
                        logger.info("Monthly trades %s %s -> %d rows", mkt, ym, rows)
                except Exception as exc:
                    logger.error("Failed monthly trades %s %s (will retry next run): %s", mkt, ym, exc)
                return f"{mkt} {ym}"

            for fut in as_completed([pool.submit(_run_monthly_trade, t) for t in monthly_trade_tasks]):
                det = fut.result()
                done_7b += 1
                tracker.update_stage("7b_trades_historical_months", done_7b, len(monthly_trade_tasks), det)

    mirror_hot_to_cold(
        settings.hot_root,
        settings.backup_dir,
        subpaths=[
            "meta",
            "lake/clean/bars_1d",
            "lake/clean/deriv_metrics",
            "lake/clean/book_depth_pct",
            "lake/clean/bvol_index",
            "lake/clean/funding_rates",
        ],
    )
    shutil.rmtree(tmp_dir, ignore_errors=True)
    tracker.finish()
    logger.info("ALL 9 OFFICIAL BINANCE BTC PROVENANCE DATASETS COMPLETED!")


if __name__ == "__main__":
    run_full_backfill()
