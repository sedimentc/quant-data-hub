"""Zero-proxy historical backfill from official Binance Data Vision (data.binance.vision).

Verified HTTP 200 directly from NAS without proxy.
Supports:
- spot / um (USD-M perpetual futures)
- klines_1m, aggTrades, trades, fundingRate
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import zipfile
from datetime import date, timedelta
from pathlib import Path

import httpx
import pyarrow as pa

from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1M_SCHEMA, FUNDING_RATES_SCHEMA, TRADES_SCHEMA
from quant_hub.storage import upsert_parquet_partition

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

BASE_URL = "https://data.binance.vision/data"


def _normalize_ts_ms(raw_ts: int) -> int:
    # Binance switched spot historical data to microseconds (16 digits) starting 2025-01-01
    if raw_ts > 10_000_000_000_000:
        return raw_ts // 1000
    return raw_ts


def _make_sid(market: str, symbol: str) -> str:
    suffix = "SPOT" if market == "spot" else "PERP"
    return f"CRYPTO:BINANCE:{symbol.upper()}-{suffix}"


def _market_prefix(market: str) -> str:
    return "spot" if market == "spot" else "futures/um"


def _download_zip_bytes(client: httpx.Client, url: str, archive_path: Path | None = None) -> bytes | None:
    if archive_path and archive_path.exists():
        return archive_path.read_bytes()
    resp = client.get(url)
    if resp.status_code == 404:
        logger.warning("Not found (404): %s", url)
        return None
    resp.raise_for_status()
    if archive_path:
        archive_path.parent.mkdir(parents=True, exist_ok=True)
        archive_path.write_bytes(resp.content)
    return resp.content


def _iter_csv_rows(zip_bytes: bytes):
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for name in zf.namelist():
            if not name.endswith(".csv"):
                continue
            with zf.open(name) as f:
                reader = csv.reader(io.TextIOWrapper(f, encoding="utf-8"))
                for row in reader:
                    if not row:
                        continue
                    # Skip header row if present
                    if not row[0].lstrip("-").isdigit():
                        continue
                    yield row


def backfill_klines_1m_month(
    client: httpx.Client,
    market: str,
    symbol: str,
    year: int,
    month: int,
    save_raw_zip: bool = False,
) -> int:
    settings = get_settings()
    ym = f"{year:04d}-{month:02d}"
    prefix = _market_prefix(market)
    url = f"{BASE_URL}/{prefix}/monthly/klines/{symbol}/1m/{symbol}-1m-{ym}.zip"
    raw_zip = (
        settings.raw_imports_dir / "binance_vision" / market / "klines_1m" / f"{symbol}-1m-{ym}.zip"
        if save_raw_zip
        else None
    )
    payload = _download_zip_bytes(client, url, raw_zip)
    if payload is None:
        return 0

    sid = _make_sid(market, symbol)
    ts_list, o_l, h_l, l_l, c_l, v_l, tv_l, cnt_l = [], [], [], [], [], [], [], []
    for row in _iter_csv_rows(payload):
        ts_list.append(_normalize_ts_ms(int(row[0])))
        o_l.append(float(row[1]))
        h_l.append(float(row[2]))
        l_l.append(float(row[3]))
        c_l.append(float(row[4]))
        v_l.append(float(row[5]))
        tv_l.append(float(row[7]))
        cnt_l.append(int(row[8]))

    if not ts_list:
        return 0

    n = len(ts_list)
    table = pa.table(
        {
            "ts_utc_ms": pa.array(ts_list, type=pa.int64()),
            "sid": pa.array([sid] * n, type=pa.string()),
            "open": pa.array(o_l, type=pa.float64()),
            "high": pa.array(h_l, type=pa.float64()),
            "low": pa.array(l_l, type=pa.float64()),
            "close": pa.array(c_l, type=pa.float64()),
            "volume": pa.array(v_l, type=pa.float64()),
            "turnover": pa.array(tv_l, type=pa.float64()),
            "trade_count": pa.array(cnt_l, type=pa.int64()),
            "session": pa.array(["24x7"] * n, type=pa.string()),
            "source": pa.array(["binance_vision"] * n, type=pa.string()),
        },
        schema=BARS_1M_SCHEMA,
    )
    target = (
        settings.clean_dir
        / "bars_1m"
        / "asset=crypto"
        / f"year={year:04d}"
        / f"month={month:02d}"
        / f"{symbol}_{market}.parquet"
    )
    rows = upsert_parquet_partition(
        table, target, dedup_keys=["sid", "ts_utc_ms"], order_by=["sid", "ts_utc_ms"], schema=BARS_1M_SCHEMA
    )
    logger.info("Backfilled klines_1m %s %s %s -> %d rows", market, symbol, ym, rows)
    return rows


def backfill_klines_1m_day(
    client: httpx.Client,
    market: str,
    symbol: str,
    day: date,
) -> int:
    """Backfill daily 1m klines (useful for the current incomplete month before monthly zip is published)."""
    settings = get_settings()
    day_str = day.isoformat()
    prefix = _market_prefix(market)
    url = f"{BASE_URL}/{prefix}/daily/klines/{symbol}/1m/{symbol}-1m-{day_str}.zip"
    payload = _download_zip_bytes(client, url)
    if payload is None:
        return 0

    sid = _make_sid(market, symbol)
    ts_list, o_l, h_l, l_l, c_l, v_l, tv_l, cnt_l = [], [], [], [], [], [], [], []
    for row in _iter_csv_rows(payload):
        ts_list.append(_normalize_ts_ms(int(row[0])))
        o_l.append(float(row[1]))
        h_l.append(float(row[2]))
        l_l.append(float(row[3]))
        c_l.append(float(row[4]))
        v_l.append(float(row[5]))
        tv_l.append(float(row[7]))
        cnt_l.append(int(row[8]))

    if not ts_list:
        return 0
    n = len(ts_list)
    table = pa.table(
        {
            "ts_utc_ms": pa.array(ts_list, type=pa.int64()),
            "sid": pa.array([sid] * n, type=pa.string()),
            "open": pa.array(o_l, type=pa.float64()),
            "high": pa.array(h_l, type=pa.float64()),
            "low": pa.array(l_l, type=pa.float64()),
            "close": pa.array(c_l, type=pa.float64()),
            "volume": pa.array(v_l, type=pa.float64()),
            "turnover": pa.array(tv_l, type=pa.float64()),
            "trade_count": pa.array(cnt_l, type=pa.int64()),
            "session": pa.array(["24x7"] * n, type=pa.string()),
            "source": pa.array(["binance_vision_daily"] * n, type=pa.string()),
        },
        schema=BARS_1M_SCHEMA,
    )
    target = (
        settings.clean_dir
        / "bars_1m"
        / "asset=crypto"
        / f"year={day.year:04d}"
        / f"month={day.month:02d}"
        / f"{symbol}_{market}.parquet"
    )
    rows = upsert_parquet_partition(
        table, target, dedup_keys=["sid", "ts_utc_ms"], order_by=["sid", "ts_utc_ms"], schema=BARS_1M_SCHEMA
    )
    logger.info("Backfilled klines_1m_day %s %s %s -> %d rows in month partition", market, symbol, day_str, rows)
    return rows


def backfill_trades_day(
    client: httpx.Client,
    market: str,
    symbol: str,
    day: date,
    use_agg: bool = False,
) -> int:
    settings = get_settings()
    day_str = day.isoformat()
    prefix = _market_prefix(market)
    kind = "aggTrades" if use_agg else "trades"
    url = f"{BASE_URL}/{prefix}/daily/{kind}/{symbol}/{symbol}-{kind}-{day_str}.zip"
    payload = _download_zip_bytes(client, url)
    if payload is None:
        return 0

    sid = _make_sid(market, symbol)
    ts_l, tid_l, px_l, qty_l, qqty_l, side_l = [], [], [], [], [], []
    for row in _iter_csv_rows(payload):
        if use_agg:
            # agg_trade_id, price, quantity, first_trade_id, last_trade_id, transact_time, is_buyer_maker
            tid = int(row[0])
            px = float(row[1])
            qty = float(row[2])
            qqty = px * qty
            ts = _normalize_ts_ms(int(row[5]))
            is_buyer_maker = str(row[6]).lower() == "true"
        else:
            # id, price, qty, quote_qty, time, is_buyer_maker, [is_best_match]
            tid = int(row[0])
            px = float(row[1])
            qty = float(row[2])
            qqty = float(row[3])
            ts = _normalize_ts_ms(int(row[4]))
            is_buyer_maker = str(row[5]).lower() == "true"
        # If buyer is maker, the aggressor (taker) is the seller (-1); otherwise buyer (+1)
        side = -1 if is_buyer_maker else 1
        ts_l.append(ts)
        tid_l.append(tid)
        px_l.append(px)
        qty_l.append(qty)
        qqty_l.append(qqty)
        side_l.append(side)

    if not ts_l:
        return 0

    n = len(ts_l)
    table = pa.table(
        {
            "ts_utc_ms": pa.array(ts_l, type=pa.int64()),
            "recv_utc_ms": pa.array([0] * n, type=pa.int64()),
            "sid": pa.array([sid] * n, type=pa.string()),
            "trade_id": pa.array(tid_l, type=pa.int64()),
            "price": pa.array(px_l, type=pa.float64()),
            "qty": pa.array(qty_l, type=pa.float64()),
            "quote_qty": pa.array(qqty_l, type=pa.float64()),
            "aggressor_side": pa.array(side_l, type=pa.int8()),
            "source": pa.array([f"binance_vision_{kind}"] * n, type=pa.string()),
        },
        schema=TRADES_SCHEMA,
    )
    target = (
        settings.clean_dir
        / "trades"
        / "asset=crypto"
        / "exchange=binance"
        / f"market={market}"
        / f"symbol={symbol}"
        / f"date={day_str}.parquet"
    )
    rows = upsert_parquet_partition(
        table, target, dedup_keys=["sid", "trade_id"], order_by=["ts_utc_ms", "trade_id"], schema=TRADES_SCHEMA
    )
    logger.info("Backfilled %s %s %s %s -> %d rows", kind, market, symbol, day_str, rows)
    return rows


def backfill_funding_month(client: httpx.Client, symbol: str, year: int, month: int) -> int:
    settings = get_settings()
    ym = f"{year:04d}-{month:02d}"
    url = f"{BASE_URL}/futures/um/monthly/fundingRate/{symbol}/{symbol}-fundingRate-{ym}.zip"
    payload = _download_zip_bytes(client, url)
    if payload is None:
        return 0

    sid = _make_sid("perp", symbol)
    ts_l, fr_l = [], []
    for row in _iter_csv_rows(payload):
        # calc_time, funding_interval_hours, last_funding_rate
        ts_l.append(_normalize_ts_ms(int(row[0])))
        fr_l.append(float(row[2]))

    if not ts_l:
        return 0
    n = len(ts_l)
    table = pa.table(
        {
            "ts_utc_ms": pa.array(ts_l, type=pa.int64()),
            "sid": pa.array([sid] * n, type=pa.string()),
            "funding_rate": pa.array(fr_l, type=pa.float64()),
            "mark_price": pa.array([float("nan")] * n, type=pa.float64()),
            "source": pa.array(["binance_vision"] * n, type=pa.string()),
        },
        schema=FUNDING_RATES_SCHEMA,
    )
    target = (
        settings.clean_dir
        / "funding_rates"
        / "exchange=binance"
        / f"symbol={symbol}"
        / f"year={year:04d}.parquet"
    )
    return upsert_parquet_partition(
        table, target, dedup_keys=["sid", "ts_utc_ms"], order_by=["ts_utc_ms"], schema=FUNDING_RATES_SCHEMA
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill historical BTC data from data.binance.vision (no proxy)")
    parser.add_argument(
        "--dataset", choices=["klines_1m", "klines_1m_daily", "trades", "aggTrades", "funding"], required=True
    )
    parser.add_argument("--market", choices=["spot", "perp"], default="spot")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--start", required=True, help="YYYY-MM for monthly datasets, YYYY-MM-DD for daily datasets")
    parser.add_argument("--end", required=True, help="YYYY-MM or YYYY-MM-DD (inclusive)")
    parser.add_argument("--skip-existing", action="store_true", help="Skip partitions that already exist on disk")
    args = parser.parse_args()

    settings = get_settings()
    settings.ensure_dirs()
    symbol = args.symbol.upper()

    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        if args.dataset in ("klines_1m", "funding"):
            sy, sm = map(int, args.start.split("-")[:2])
            ey, em = map(int, args.end.split("-")[:2])
            y, m = sy, sm
            while (y, m) <= (ey, em):
                if args.dataset == "klines_1m":
                    target = (
                        settings.clean_dir
                        / "bars_1m"
                        / "asset=crypto"
                        / f"year={y:04d}"
                        / f"month={m:02d}"
                        / f"{symbol}_{args.market}.parquet"
                    )
                    if args.skip_existing and target.exists():
                        logger.info("Skipping existing %s", target)
                    else:
                        backfill_klines_1m_month(client, args.market, symbol, y, m)
                else:
                    backfill_funding_month(client, symbol, y, m)
                m += 1
                if m > 12:
                    m = 1
                    y += 1
        elif args.dataset == "klines_1m_daily":
            cur = date.fromisoformat(args.start)
            end_d = date.fromisoformat(args.end)
            while cur <= end_d:
                backfill_klines_1m_day(client, args.market, symbol, cur)
                cur += timedelta(days=1)
        else:
            cur = date.fromisoformat(args.start)
            end_d = date.fromisoformat(args.end)
            while cur <= end_d:
                target = (
                    settings.clean_dir
                    / "trades"
                    / "asset=crypto"
                    / "exchange=binance"
                    / f"market={args.market}"
                    / f"symbol={symbol}"
                    / f"date={cur.isoformat()}.parquet"
                )
                if args.skip_existing and target.exists():
                    logger.info("Skipping existing %s", target)
                else:
                    backfill_trades_day(client, args.market, symbol, cur, use_agg=(args.dataset == "aggTrades"))
                cur += timedelta(days=1)


if __name__ == "__main__":
    main()
