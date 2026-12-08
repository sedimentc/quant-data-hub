"""2025-10-11 Historic Crypto Flash Crash 36-Hour All-Market Microstructure Forensics Collector.

Anchor Event (Verified from BTCUSDT-PERP 1m bars):
- Crash Climax T0: 2025-10-10 21:20:00 UTC (= 2025-10-11 05:20:00 UTC+8 Beijing Time)
  where BTC Perp plunged from 114,567 -> 101,516.5 (-11.9% in minutes, 131,850 BTC hourly vol).
- Target Window [T0 - 12h, T0 + 24h] (padded cleanly to exact hour boundaries):
  Start: 2025-10-10 09:00:00 UTC (2025-10-10 17:00:00 UTC+8) -> 1760086800000 ms
  End:   2025-10-11 22:00:00 UTC (2025-10-12 06:00:00 UTC+8) -> 1760220000000 ms

Downloads EVERYTHING available in this window across all active coins (621 Perps + 436 Spot):
- Stage E1: All 621 Perps 5m OI/Long-Short `metrics` + 1m `markPrice`/`indexPrice`/`premiumIndex` + 1s `BVOLIndex`
- Stage E2: All 621 Perps 30s +-0.2%..+-5% `bookDepth` orderbook liquidity walls
- Stage E3: All 621 Perps + 436 Spot (1,057 pairs) raw tick-by-tick `trades` (C++ Arrow streamed & sliced)
- Stage E4: Gate.io (`download.gatedata.org`) 37-hour full tick-by-tick Level-2 `orderbooks` (Perp + Spot Top 80 coins)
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
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.schemas import (
    BARS_1M_SCHEMA,
    BOOK_DEPTH_PCT_SCHEMA,
    BVOL_INDEX_SCHEMA,
    DERIV_METRICS_SCHEMA,
    TRADES_SCHEMA,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [crash_1011] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("crash_1011")

BASE_URL = "https://data.binance.vision/data"
GATE_BASE = "https://download.gatedata.org"
MANIFEST_PATH = Path(__file__).with_name("crypto_universe_manifest.json")

CRASH_DATES = ("2025-10-10", "2025-10-11")
WIN_START_MS = 1_760_086_800_000  # 2025-10-10 09:00:00 UTC (Beijing 10-10 17:00)
WIN_END_MS = 1_760_220_000_000    # 2025-10-11 22:00:00 UTC (Beijing 10-12 06:00)

KLINE_CSV_COLS = [
    "open_time", "open", "high", "low", "close", "volume",
    "close_time", "quote_volume", "count", "tb_vol", "tb_qvol", "ignore",
]


def _hourly_tags_37h() -> list[str]:
    cur = datetime(2025, 10, 10, 9, 0, tzinfo=timezone.utc)
    end = datetime(2025, 10, 11, 21, 0, tzinfo=timezone.utc)
    out = []
    while cur <= end:
        out.append(cur.strftime("%Y%m%d%H"))
        cur += timedelta(hours=1)
    return out


def _normalize_ts_ms(arr: pa.Array) -> pa.Array:
    mask = pc.greater(arr, pa.scalar(10_000_000_000_000, type=pa.int64()))
    div = pc.divide(arr, pa.scalar(1000, type=pa.int64()))
    return pc.if_else(mask, div, arr)


def _filter_window(tbl: pa.Table) -> pa.Table:
    if tbl.num_rows == 0:
        return tbl
    ts = tbl.column("ts_utc_ms")
    mask = pc.and_(
        pc.greater_equal(ts, pa.scalar(WIN_START_MS, type=pa.int64())),
        pc.less_equal(ts, pa.scalar(WIN_END_MS, type=pa.int64())),
    )
    return tbl.filter(mask)


def _atomic_write_parquet(tbl: pa.Table, dst: Path) -> None:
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


class CrashTracker:
    def __init__(self, status_file: Path, meta_info: dict[str, Any]) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "anchor_t0_utc": "2025-10-10T21:20:00Z",
            "anchor_t0_bj": "2025-10-11 05:20:00 (UTC+8)",
            "window_utc": "2025-10-10 09:00 UTC ~ 2025-10-11 22:00 UTC (37h)",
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


def _download_stream_file(client: httpx.Client, url: str, dst: Path, retries: int = 4) -> bool:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        for attempt in range(retries):
            try:
                with client.stream("GET", url) as resp:
                    if resp.status_code == 404:
                        return False
                    resp.raise_for_status()
                    with open(tmp, "wb") as fp:
                        for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                            fp.write(chunk)
                os.replace(tmp, dst)
                return True
            except Exception as exc:
                if attempt + 1 >= retries:
                    logger.warning("Stream failed %s: %s", url, exc)
                    return False
                time.sleep(1.5 * (attempt + 1))
        return False
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _parse_metrics_zip(zip_bytes: bytes, sid: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        raw = pacsv.read_csv(
            zf.open(csv_name),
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
    return _filter_window(
        pa.Table.from_arrays(
            [
                ts_ms,
                pa.repeat(pa.scalar(sid, type=pa.string()), n),
                raw.column("sum_open_interest"),
                raw.column("sum_open_interest_value"),
                raw.column("count_toptrader_long_short_ratio"),
                raw.column("sum_toptrader_long_short_ratio"),
                raw.column("count_long_short_ratio"),
                raw.column("sum_taker_long_short_vol_ratio"),
                pa.repeat(pa.scalar("binance_vision_metrics_1011", type=pa.string()), n),
            ],
            schema=DERIV_METRICS_SCHEMA,
        )
    )


def _parse_ref_kline_zip(zip_bytes: bytes, sid: str, source_tag: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        first = zf.open(csv_name).readline().decode("utf-8", errors="ignore").strip()
        if not first:
            return None
        skip = 1 if not first[0].lstrip("-").isdigit() else 0
        raw = pacsv.read_csv(
            zf.open(csv_name),
            read_options=pacsv.ReadOptions(column_names=KLINE_CSV_COLS, skip_rows=skip),
            convert_options=pacsv.ConvertOptions(
                strings_can_be_null=True,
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
    n = raw.num_rows
    if n == 0:
        return None
    ts_ms = _normalize_ts_ms(raw.column("open_time"))
    return _filter_window(
        pa.Table.from_arrays(
            [
                ts_ms,
                pa.repeat(pa.scalar(sid, type=pa.string()), n),
                raw.column("open"),
                raw.column("high"),
                raw.column("low"),
                raw.column("close"),
                raw.column("volume"),
                raw.column("quote_volume"),
                raw.column("count"),
                pa.repeat(pa.scalar("24x7", type=pa.string()), n),
                pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
            ],
            schema=BARS_1M_SCHEMA,
        )
    )


def _parse_book_depth_zip(zip_bytes: bytes, sid: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        raw = pacsv.read_csv(
            zf.open(csv_name),
            convert_options=pacsv.ConvertOptions(
                strings_can_be_null=True,
                column_types={
                    "timestamp": pa.string(),
                    "percentage": pa.float64(),
                    "depth": pa.float64(),
                    "notional": pa.float64(),
                },
            ),
        )
    n = raw.num_rows
    if n == 0:
        return None
    ts_parsed = pc.strptime(raw.column("timestamp"), format="%Y-%m-%d %H:%M:%S", unit="ms")
    ts_ms = pc.cast(ts_parsed, pa.int64())
    return _filter_window(
        pa.Table.from_arrays(
            [
                ts_ms,
                pa.repeat(pa.scalar(sid, type=pa.string()), n),
                raw.column("percentage"),
                raw.column("depth"),
                raw.column("notional"),
                pa.repeat(pa.scalar("binance_vision_bookDepth_1011", type=pa.string()), n),
            ],
            schema=BOOK_DEPTH_PCT_SCHEMA,
        )
    )


def _parse_bvol_zip(zip_bytes: bytes, sym: str) -> pa.Table | None:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_name = [n for n in zf.namelist() if n.endswith(".csv")][0]
        raw = pacsv.read_csv(
            zf.open(csv_name),
            convert_options=pacsv.ConvertOptions(
                column_types={"calc_time": pa.int64(), "index_value": pa.float64()},
                include_columns=["calc_time", "index_value"],
            ),
        )
    n = raw.num_rows
    if n == 0:
        return None
    return _filter_window(
        pa.Table.from_arrays(
            [
                raw.column("calc_time"),
                pa.repeat(pa.scalar(f"CRYPTO:BINANCE:{sym}", type=pa.string()), n),
                raw.column("index_value"),
                pa.repeat(pa.scalar("binance_vision_bvol_1011", type=pa.string()), n),
            ],
            schema=BVOL_INDEX_SCHEMA,
        )
    )


def fetch_perp_ref_and_metrics(client: httpx.Client, sym: str, event_root: Path) -> None:
    # 1. 5m OI & Long/Short metrics
    m_out = event_root / "deriv_metrics" / f"{sym}.parquet"
    if not m_out.exists():
        sid_p = f"CRYPTO:BINANCE:{sym}-PERP"
        tbls = []
        for ds in CRASH_DATES:
            b = _get_bytes(client, f"{BASE_URL}/futures/um/daily/metrics/{sym}/{sym}-metrics-{ds}.zip")
            if b:
                t = _parse_metrics_zip(b, sid_p)
                if t is not None and t.num_rows > 0:
                    tbls.append(t)
        if tbls:
            _atomic_write_parquet(pa.concat_tables(tbls), m_out)

    # 2. 1m markPrice, indexPrice, premiumIndex
    ref_specs = [
        ("markPriceKlines", f"CRYPTO:BINANCE:{sym}-MARK", "mark"),
        ("indexPriceKlines", f"CRYPTO:BINANCE:{sym}-INDEX", "index"),
        ("premiumIndexKlines", f"CRYPTO:BINANCE:{sym}-PREMIUM", "premium"),
    ]
    for ep, sid_r, tag in ref_specs:
        r_out = event_root / "bars_1m_ref" / f"{sym}_{tag}.parquet"
        if r_out.exists():
            continue
        tbls = []
        for ds in CRASH_DATES:
            b = _get_bytes(client, f"{BASE_URL}/futures/um/daily/{ep}/{sym}/1m/{sym}-1m-{ds}.zip")
            if b:
                t = _parse_ref_kline_zip(b, sid_r, f"binance_{ep}_1011")
                if t is not None and t.num_rows > 0:
                    tbls.append(t)
        if tbls:
            _atomic_write_parquet(pa.concat_tables(tbls), r_out)


def fetch_perp_book_depth(client: httpx.Client, sym: str, event_root: Path) -> int:
    out_pq = event_root / "book_depth_pct" / f"{sym}.parquet"
    if out_pq.exists():
        return -1
    sid = f"CRYPTO:BINANCE:{sym}-PERP"
    tbls = []
    for ds in CRASH_DATES:
        b = _get_bytes(client, f"{BASE_URL}/futures/um/daily/bookDepth/{sym}/{sym}-bookDepth-{ds}.zip")
        if b:
            t = _parse_book_depth_zip(b, sid)
            if t is not None and t.num_rows > 0:
                tbls.append(t)
    if not tbls:
        return 0
    merged = pa.concat_tables(tbls)
    _atomic_write_parquet(merged, out_pq)
    return merged.num_rows


def stream_crash_trades_pair(
    client: httpx.Client,
    market: str,
    sym: str,
    event_root: Path,
    tmp_dir: Path,
) -> int:
    out_pq = event_root / "trades" / "exchange=binance" / f"market={market}" / f"{sym}.parquet"
    if out_pq.exists():
        return -1

    prefix = "spot" if market == "spot" else "futures/um"
    sid = f"CRYPTO:BINANCE:{sym}-{'SPOT' if market == 'spot' else 'PERP'}"
    tid = threading.get_ident()
    tmp_pq = out_pq.with_suffix(f".parquet.tmp.{os.getpid()}.{tid}")
    out_pq.parent.mkdir(parents=True, exist_ok=True)

    total_written = 0
    writer: pq.ParquetWriter | None = None
    try:
        for ds in CRASH_DATES:
            url = f"{BASE_URL}/{prefix}/daily/trades/{sym}/{sym}-trades-{ds}.zip"
            tmp_zip = tmp_dir / f"c1011_{market}_{sym}_{ds}_{tid}.zip"
            try:
                if not _download_stream_file(client, url, tmp_zip):
                    continue
                with zipfile.ZipFile(tmp_zip) as zf:
                    csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
                    if not csv_names:
                        continue
                    csv_name = csv_names[0]
                    with zf.open(csv_name) as pf:
                        first_line = pf.readline().decode("utf-8", errors="ignore").strip()
                    if not first_line:
                        continue
                    parts = first_line.split(",")
                    skip_rows = 1 if not parts[0].lstrip("-").isdigit() else 0
                    col_names = ["id", "price", "qty", "quote_qty", "time", "is_buyer_maker"] + (
                        ["is_best_match"] if len(parts) >= 7 else []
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
                        for batch in reader:
                            if batch.num_rows == 0:
                                continue
                            ts_ms = _normalize_ts_ms(batch.column("time"))
                            w_mask = pc.and_(
                                pc.greater_equal(ts_ms, pa.scalar(WIN_START_MS, type=pa.int64())),
                                pc.less_equal(ts_ms, pa.scalar(WIN_END_MS, type=pa.int64())),
                            )
                            f_batch = batch.filter(w_mask)
                            n = f_batch.num_rows
                            if n == 0:
                                continue
                            f_ts = _normalize_ts_ms(f_batch.column("time"))
                            ibm_l = pc.ascii_lower(f_batch.column("is_buyer_maker"))
                            is_bm = pc.equal(ibm_l, pa.scalar("true", type=pa.string()))
                            side = pc.if_else(is_bm, pa.scalar(-1, type=pa.int8()), pa.scalar(1, type=pa.int8()))
                            out_batch = pa.RecordBatch.from_arrays(
                                [
                                    f_ts,
                                    pa.repeat(pa.scalar(0, type=pa.int64()), n),
                                    pa.repeat(pa.scalar(sid, type=pa.string()), n),
                                    f_batch.column("id"),
                                    f_batch.column("price"),
                                    f_batch.column("qty"),
                                    f_batch.column("quote_qty"),
                                    side,
                                    pa.repeat(pa.scalar(f"binance_trades_1011_{market}", type=pa.string()), n),
                                ],
                                schema=TRADES_SCHEMA,
                            )
                            if writer is None:
                                writer = pq.ParquetWriter(tmp_pq, TRADES_SCHEMA, compression="zstd", compression_level=3)
                            writer.write_batch(out_batch, row_group_size=250_000)
                            total_written += n
            finally:
                tmp_zip.unlink(missing_ok=True)

        if writer is not None:
            writer.close()
            writer = None
        if total_written > 0 and tmp_pq.exists():
            os.replace(tmp_pq, out_pq)
        else:
            tmp_pq.unlink(missing_ok=True)
        return total_written
    finally:
        if writer is not None:
            writer.close()
        if tmp_pq.exists():
            tmp_pq.unlink(missing_ok=True)


def fetch_gate_l2_symbol_37h(client: httpx.Client, gate_mkt: str, base: str, hours: list[str], event_root: Path) -> int:
    gate_sym = f"{base}_USDT"
    out_dir = event_root / "gate_l2_orderbooks" / gate_mkt / gate_sym
    saved = 0

    # Quick probe on crash climax hour (2025101021) first; if symbol wasn't on Gate, skip remaining 36 requests!
    climax_file = out_dir / f"{gate_sym}-2025101021.csv.gz"
    if not climax_file.exists():
        ok = _download_stream_file(
            client,
            f"{GATE_BASE}/{gate_mkt}/orderbooks/202510/{gate_sym}-2025101021.csv.gz",
            climax_file,
            retries=2,
        )
        if not ok:
            return 0
        saved += 1

    with ThreadPoolExecutor(max_workers=4) as sub:
        def _dl_hr(hr: str) -> int:
            dst = out_dir / f"{gate_sym}-{hr}.csv.gz"
            if dst.exists():
                return 0
            u = f"{GATE_BASE}/{gate_mkt}/orderbooks/202510/{gate_sym}-{hr}.csv.gz"
            return 1 if _download_stream_file(client, u, dst, retries=3) else 0

        for got in sub.map(_dl_hr, hours):
            saved += got
    return saved


def run_crash_20251011_forensics() -> None:
    settings = get_settings()
    settings.ensure_dirs()

    event_root = settings.cold_root / "events" / "crash_20251011_36h"
    tmp_dir = settings.cold_root / "raw_imports" / "tmp_crash_1011"
    event_root.mkdir(parents=True, exist_ok=True)
    tmp_dir.mkdir(parents=True, exist_ok=True)

    manifest = json.loads(MANIFEST_PATH.read_text())
    perps_oct = [x for x in manifest["binance_um_perp"] if "2025-10" in (x.get("months") or [])]
    spots_oct = [x for x in manifest["binance_spot_usdt"] if "2025-10" in (x.get("months") or [])]

    # Interleave Perp + Spot trades by rank/liquidity so BTC, ETH, SOL, BNB, XRP... complete first!
    trade_tasks: list[tuple[str, dict[str, Any]]] = [("perp", x) for x in perps_oct] + [("spot", x) for x in spots_oct]
    trade_tasks.sort(key=lambda it: (it[1].get("rank", 9999), -it[1].get("qvol_24h", 0.0), 0 if it[0] == "perp" else 1))

    # Top 80 unique base coins for Gate.io full tick-by-tick L2 orderbooks (Perp + Spot)
    gate_bases: list[str] = []
    seen_b = set()
    for x in perps_oct:
        b = x["base"]
        if b in ("USDC", "FDUSD", "USDT") or b in seen_b:
            continue
        seen_b.add(b)
        gate_bases.append(b)
        if len(gate_bases) >= 80:
            break
    gate_tasks = [(gm, b) for b in gate_bases for gm in ("futures_usdt", "spot")]

    tracker = CrashTracker(
        settings.meta_dir / "crash_20251011_status.json",
        meta_info={
            "perp_oct2025_coins": len(perps_oct),
            "spot_oct2025_coins": len(spots_oct),
            "total_trade_pairs": len(trade_tasks),
            "gate_l2_pairs": len(gate_tasks),
        },
    )

    limits = httpx.Limits(max_connections=28, max_keepalive_connections=24)
    with httpx.Client(timeout=120.0, follow_redirects=True, limits=limits) as client:
        # Stage E1: Options BVOL (1s) + All 621 Perps 5m OI/L-S Metrics + 1m Mark/Index/Premium
        logger.info("Stage E1: Fetching BVOL + %d Perps 5m Metrics & 1m Mark/Index/Premium...", len(perps_oct))
        for bsym in ("BTCBVOLUSDT", "ETHBVOLUSDT"):
            b_out = event_root / "bvol_index" / f"{bsym}.parquet"
            if not b_out.exists():
                btbls = []
                for ds in CRASH_DATES:
                    b = _get_bytes(client, f"{BASE_URL}/option/daily/BVOLIndex/{bsym}/{bsym}-BVOLIndex-{ds}.zip")
                    if b:
                        t = _parse_bvol_zip(b, bsym)
                        if t is not None and t.num_rows > 0:
                            btbls.append(t)
                if btbls:
                    _atomic_write_parquet(pa.concat_tables(btbls), b_out)

        done_e1 = 0
        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = {pool.submit(fetch_perp_ref_and_metrics, client, x["symbol"], event_root): x["symbol"] for x in perps_oct}
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    logger.error("E1 error %s: %s", sym, exc)
                done_e1 += 1
                if done_e1 % 5 == 0 or done_e1 == len(perps_oct):
                    tracker.update("e1_perp_metrics_mark_bvol", done_e1, len(perps_oct), sym)

        # Stage E2: All 621 Perps 30s Percentage Book Depth (+-0.2% .. +-5%)
        logger.info("Stage E2: Fetching %d Perps 30s Orderbook Depth Walls...", len(perps_oct))
        done_e2 = 0
        with ThreadPoolExecutor(max_workers=6) as pool:
            futs = {pool.submit(fetch_perp_book_depth, client, x["symbol"], event_root): x["symbol"] for x in perps_oct}
            for fut in as_completed(futs):
                sym = futs[fut]
                try:
                    fut.result()
                except Exception as exc:
                    logger.error("E2 bookDepth error %s: %s", sym, exc)
                done_e2 += 1
                if done_e2 % 5 == 0 or done_e2 == len(perps_oct):
                    tracker.update("e2_perp_book_depth_30s", done_e2, len(perps_oct), sym)

        # Stage E3: All 1,057 Perp + Spot Raw Tick-by-Tick Trades (36h window, priority-ordered!)
        logger.info("Stage E3: Streaming %d Perp+Spot 36h Raw Trades...", len(trade_tasks))
        done_e3 = 0
        with ThreadPoolExecutor(max_workers=3) as pool:
            pending = {}
            it = iter(trade_tasks)
            for _ in range(3):
                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(stream_crash_trades_pair, client, mkt, ent["symbol"], event_root, tmp_dir)
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

            while pending:
                done_f = next(as_completed(pending))
                label = pending.pop(done_f)
                try:
                    rows = done_f.result()
                    if rows > 0:
                        logger.info("Crash1011 trades %s -> %d rows", label, rows)
                except Exception as exc:
                    logger.error("E3 trades error %s: %s", label, exc)
                done_e3 += 1
                tracker.update("e3_all_trades_36h", done_e3, len(trade_tasks), label)

                nxt = next(it, None)
                if nxt is not None:
                    mkt, ent = nxt
                    f = pool.submit(stream_crash_trades_pair, client, mkt, ent["symbol"], event_root, tmp_dir)
                    pending[f] = f"{mkt.upper()} {ent['symbol']}"

        # Stage E4: Gate.io Direct Full Tick-by-Tick Level-2 Orderbook Replay Archives (37 hours)
        logger.info("Stage E4: Fetching Gate.io 37h Full L2 Orderbooks for %d pairs...", len(gate_tasks))
        hours_37 = _hourly_tags_37h()
        done_e4 = 0
        for gm, base in gate_tasks:
            try:
                fetch_gate_l2_symbol_37h(client, gm, base, hours_37, event_root)
            except Exception as exc:
                logger.error("E4 Gate L2 error %s %s: %s", gm, base, exc)
            done_e4 += 1
            tracker.update("e4_gate_l2_orderbooks_36h", done_e4, len(gate_tasks), f"{gm} {base}_USDT")

    tracker.finish()
    logger.info("ALL 2025-10-11 36H CRASH FORENSICS DATASETS COMPLETED!")


if __name__ == "__main__":
    run_crash_20251011_forensics()
