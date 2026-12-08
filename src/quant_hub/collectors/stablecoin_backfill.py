"""Dedicated Multi-Exchange & On-Chain Stablecoin 1d + 1m Backfill Engine.

Covers our curated 15-coin USD Stablecoin Universe:
  USDT, USDC, USD1, USDGO, FDUSD, RLUSD, USDE, USDG, PYUSD, USDS, DAI, TUSD, USDD, BFUSD, U

Venues:
  - Binance Spot (USDCUSDT, USD1USDT, FDUSDUSDT, RLUSDUSDT, USDEUSDT, USDSUSDT, TUSDUSDT, BFUSDUSDT, UUSDT)
  - OKX Spot (USDC-USDT, USD1-USDT, RLUSD-USDT, USDG-USDT, PYUSD-USDT, USDS-USDT, DAI-USDT)
  - Bybit Spot (USDCUSDT, USD1USDT, RLUSDUSDT, USDEUSDT, PYUSDUSDT, USDSUSDT)
  - Gate.io Spot (USDC_USDT, USD1_USDT, FDUSD_USDT, RLUSD_USDT, USDE_USDT, USDG_USDT, PYUSD_USDT, USDS_USDT, TUSD_USDT, USDD_USDT, U_USDT)
  - Bitget Spot (USDCUSDT, USD1USDT, USDGOUSDT, RLUSDUSDT, USDEUSDT, PYUSDUSDT, USDSUSDT, TUSDUSDT, UUSDT)
  - MEXC Spot (USDCUSDT, USD1USDT, FDUSDUSDT, USDEUSDT, USDSUSDT, USDDUSDT, UUSDT)
  - Coinbase Fiat USD Spot (USDT-USD, USD1-USD, USDS-USD, DAI-USD)
  - On-Chain Flagship Pools via GeckoTerminal:
      * Solana Raydium/Orca: USDGO/USDC (B5UUGqshnzEp5XzkbnMn64rpJy5WMFJFU2JP8zd1yBX8), USD1/USDC (BCDdHonby65iduz3Ev3c9v5XjNkzyu5e56KRFHpBM4T9)
      * BSC PancakeSwap: USD1/USDT (0x9c4ee895e4f6ce07ada631c508d1306db7502cce)
      * Ethereum Uniswap: USDC/USDT (0x3416cf6c708da44db2624d63ea0aaef7113527c6)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from quant_hub.collectors.tier2_multi_exchange_klines import (
    InstrumentTask,
    _1d_path,
    _atomic_write_table,
    _backfill_gate_symbol_1m,
    _backfill_okx_symbol_1m,
    _backfill_paginated_symbol_1m,
    _fetch_bitget_1d,
    _fetch_bybit_1d,
    _fetch_coinbase_1d,
    _fetch_geckoterminal_1d,
    _fetch_gate_1d,
    _fetch_mexc_1d,
    _fetch_okx_1d,
    _make_client,
    _req_json,
    _rows_to_1d_table,
    _rows_to_1m_table,
)
from quant_hub.config import get_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [stablecoins] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("stablecoins")

STABLE_BASES: dict[str, int] = {
    "USDT": 3,
    "USDC": 5,
    "USD1": 10,
    "USDGO": 11,
    "FDUSD": 15,
    "USDE": 18,
    "RLUSD": 20,
    "USDS": 22,
    "PYUSD": 25,
    "USDG": 28,
    "DAI": 30,
    "TUSD": 35,
    "USDD": 40,
    "BFUSD": 45,
    "U": 50,
}


def _fetch_binance_spot_1d(cp: Any, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    cur_e = int(time.time() * 1000)
    for _ in range(12):
        r = _req_json(cp, "GET", f"https://api.binance.com/api/v3/klines?symbol={task.native_sym}&interval=1d&endTime={cur_e}&limit=1000")
        if not isinstance(r, list) or not r:
            break
        for it in r:
            rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[7])))
        oldest = min(int(x[0]) for x in r)
        if len(r) < 10 or oldest >= cur_e:
            break
        cur_e = oldest - 1
    return rows


def _backfill_binance_spot_1m(cp: Any, clean_dir: Path, task: InstrumentTask, cur_year: int, max_years: int = 2) -> None:
    now_ms = int(time.time() * 1000)
    for yr in range(cur_year, cur_year - max_years, -1):
        dst = clean_dir / "bars_1m" / "asset=crypto" / "exchange=binance" / "market=spot" / f"symbol={task.canon_sym}" / f"year={yr}.parquet"
        if dst.exists() and dst.stat().st_size > 200 and (yr < cur_year or (time.time() - dst.stat().st_mtime) < 86_400):
            continue
        yr_s = int(datetime(yr, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
        yr_e = min(now_ms, int(datetime(yr + 1, 1, 1, tzinfo=timezone.utc).timestamp() * 1000) - 60_000)
        cur_e = yr_e
        rows = []
        exhausted = False
        for _ in range(540):
            if cur_e < yr_s:
                break
            r = _req_json(cp, "GET", f"https://api.binance.com/api/v3/klines?symbol={task.native_sym}&interval=1m&startTime={yr_s}&endTime={cur_e}&limit=1000")
            if not isinstance(r, list) or not r:
                exhausted = True
                break
            for it in r:
                rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[7]), int(it[8])))
            oldest = min(int(x[0]) for x in r)
            if len(r) < 10 or oldest >= cur_e:
                if len(r) < 10:
                    exhausted = True
                break
            cur_e = oldest - 60_000
            time.sleep(0.06)
        tbl = _rows_to_1m_table(rows, task)
        if tbl is not None:
            _atomic_write_table(tbl, dst)
        if exhausted:
            break


def discover_stablecoin_tasks(proxy_url: str | None) -> list[InstrumentTask]:
    tasks: list[InstrumentTask] = []
    targets = set(STABLE_BASES.keys())
    with _make_client(proxy_url, timeout=15.0) as cp:
        # 1. Binance Spot
        r_bn = _req_json(cp, "GET", "https://api.binance.com/api/v3/ticker/24hr")
        if isinstance(r_bn, list):
            for it in r_bn:
                s = str(it.get("symbol") or "")
                if s.endswith("USDT") and s[:-4] in targets and float(it.get("lastPrice") or 0) > 0.5:
                    b = s[:-4]
                    tasks.append(InstrumentTask("binance", "spot", s, s, b, "USDT", STABLE_BASES[b], float(it.get("quoteVolume") or 0)))

        # 2. OKX Spot
        r_ok = _req_json(cp, "GET", "https://www.okx.com/api/v5/market/tickers?instType=SPOT")
        for it in (r_ok or {}).get("data", []) or []:
            iid = str(it.get("instId") or "")
            if iid.endswith("-USDT") and iid[:-5] in targets and float(it.get("last") or 0) > 0.5:
                b = iid[:-5]
                tasks.append(InstrumentTask("okx", "spot", f"{b}USDT", iid, b, "USDT", STABLE_BASES[b], float(it.get("volCcy24h") or 0)))

        # 3. Bybit Spot
        r_by = _req_json(cp, "GET", "https://api.bybit.com/v5/market/tickers?category=spot")
        for it in ((r_by or {}).get("result") or {}).get("list", []) or []:
            s = str(it.get("symbol") or "")
            if s.endswith("USDT") and s[:-4] in targets and float(it.get("lastPrice") or 0) > 0.5:
                b = s[:-4]
                tasks.append(InstrumentTask("bybit", "spot", s, s, b, "USDT", STABLE_BASES[b], float(it.get("turnover24h") or 0)))

        # 4. Gate Spot
        r_gt = _req_json(cp, "GET", "https://api.gateio.ws/api/v4/spot/tickers")
        if isinstance(r_gt, list):
            for it in r_gt:
                cid = str(it.get("currency_pair") or "")
                if cid.endswith("_USDT") and cid[:-5] in targets and float(it.get("last") or 0) > 0.5:
                    b = cid[:-5]
                    tasks.append(InstrumentTask("gate", "spot", f"{b}USDT", cid, b, "USDT", STABLE_BASES[b], float(it.get("quote_volume") or 0)))

        # 5. Bitget Spot (includes USDGOUSDT & USD1USDT!)
        r_bg = _req_json(cp, "GET", "https://api.bitget.com/api/v2/spot/market/tickers")
        for it in (r_bg or {}).get("data", []) or []:
            s = str(it.get("symbol") or "")
            if s.endswith("USDT") and s[:-4] in targets and float(it.get("lastPr") or 0) > 0.5:
                b = s[:-4]
                tasks.append(InstrumentTask("bitget", "spot", s, s, b, "USDT", STABLE_BASES[b], float(it.get("usdtVolume") or 0)))

        # 6. MEXC Spot
        r_mx = _req_json(cp, "GET", "https://api.mexc.com/api/v3/ticker/24hr")
        if isinstance(r_mx, list):
            for it in r_mx:
                s = str(it.get("symbol") or "")
                if s.endswith("USDT") and s[:-4] in targets and float(it.get("lastPrice") or 0) > 0.5:
                    b = s[:-4]
                    tasks.append(InstrumentTask("mexc", "spot", s, s, b, "USDT", STABLE_BASES[b], float(it.get("quoteVolume") or 0)))

        # 7. Coinbase Fiat USD Spot (USDT-USD, USD1-USD, USDS-USD, DAI-USD)
        for pid, b in [("USDT-USD", "USDT"), ("USD1-USD", "USD1"), ("USDS-USD", "USDS"), ("DAI-USD", "DAI")]:
            tasks.append(InstrumentTask("coinbase", "spot", f"{b}USD", pid, b, "USD", STABLE_BASES[b], 10_000_000.0))

    # 8. Curated High-TVL On-Chain Stablecoin Pools (Solana USDGO/USDC, Solana USD1/USDC, BSC USD1/USDT, ETH USDC/USDT)
    dex_stables = [
        InstrumentTask("raydium", "spot", "USDGOUSDC_SOLANA", "B5UUGqshnzEp5XzkbnMn64rpJy5WMFJFU2JP8zd1yBX8", "USDGO", "USDC", 11, 1_000_000.0, extra="solana"),
        InstrumentTask("raydium", "spot", "USD1USDC_SOLANA", "BCDdHonby65iduz3Ev3c9v5XjNkzyu5e56KRFHpBM4T9", "USD1", "USDC", 10, 1_000_000.0, extra="solana"),
        InstrumentTask("pancakeswap", "spot", "USD1USDT_BSC", "0x9c4ee895e4f6ce07ada631c508d1306db7502cce", "USD1", "USDT", 10, 5_000_000.0, extra="bsc"),
        InstrumentTask("uniswap", "spot", "USDCUSDT_ETH", "0x3416cf6c708da44db2624d63ea0aaef7113527c6", "USDC", "USDT", 5, 20_000_000.0, extra="eth"),
    ]
    tasks.extend(dex_stables)
    tasks.sort(key=lambda t: (t.rank, -t.qvol_24h, t.exchange, t.canon_sym))
    return tasks


def _write_status(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2))
    os.replace(tmp, path)


def run_stablecoin_1d_sync() -> dict[str, Any]:
    s = get_settings()
    s.ensure_dirs()
    tasks = discover_stablecoin_tasks(s.crypto_proxy_url)
    logger.info("Discovered %d active CEX & DEX stablecoin pairs for 1d sync", len(tasks))

    fetch_map = {
        "binance": _fetch_binance_spot_1d,
        "okx": _fetch_okx_1d,
        "bybit": _fetch_bybit_1d,
        "gate": _fetch_gate_1d,
        "bitget": _fetch_bitget_1d,
        "mexc": _fetch_mexc_1d,
        "coinbase": _fetch_coinbase_1d,
    }

    cex_tasks = [t for t in tasks if t.exchange in fetch_map]
    dex_tasks = [t for t in tasks if t.exchange not in fetch_map]
    ok_cnt = 0

    with _make_client(s.crypto_proxy_url, timeout=20.0) as cp:
        def _do_cex(t: InstrumentTask) -> bool:
            try:
                rows = fetch_map[t.exchange](cp, t)
                tbl = _rows_to_1d_table(rows, t)
                if tbl is not None and tbl.num_rows > 0:
                    _atomic_write_table(tbl, _1d_path(s.clean_dir, t))
                    return True
            except Exception as exc:
                logger.warning("Stable 1d failed %s: %s", t.sid, exc)
            return False

        with ThreadPoolExecutor(max_workers=8) as pool:
            for res in pool.map(_do_cex, cex_tasks):
                if res:
                    ok_cnt += 1

        for dt in dex_tasks:
            try:
                rows = _fetch_geckoterminal_1d(cp, dt)
                tbl = _rows_to_1d_table(rows, dt)
                if tbl is not None and tbl.num_rows > 0:
                    _atomic_write_table(tbl, _1d_path(s.clean_dir, dt))
                    ok_cnt += 1
            except Exception as exc:
                logger.warning("Stable DEX 1d failed %s: %s", dt.sid, exc)

    summary = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_pairs": len(tasks),
        "saved_1d_files": ok_cnt,
        "coins": sorted({t.base for t in tasks}),
    }
    _write_status(s.meta_dir / "stablecoin_status.json", summary)
    logger.info("Stablecoin 1d sync finished: %d / %d Parquet files ready", ok_cnt, len(tasks))
    return summary


def run_stablecoin_full_backfill(include_1m: bool = True) -> None:
    s = get_settings()
    summary = run_stablecoin_1d_sync()
    if not include_1m:
        return

    tasks = discover_stablecoin_tasks(s.crypto_proxy_url)
    now_dt = datetime.now(timezone.utc)
    cur_year = now_dt.year
    cur_ym = (now_dt.year, now_dt.month)

    done_1m = 0
    tot = len(tasks)
    with _make_client(s.crypto_proxy_url, timeout=22.0) as cp, _make_client(None, timeout=22.0) as cd:
        for t in tasks:
            try:
                if t.exchange == "binance":
                    _backfill_binance_spot_1m(cp, s.clean_dir, t, cur_year, max_years=2)
                elif t.exchange == "okx":
                    _backfill_okx_symbol_1m(cp, s.clean_dir, t, cur_year, cur_ym)
                elif t.exchange == "gate":
                    _backfill_gate_symbol_1m(cd, cp, s.clean_dir, t, cur_year, cur_ym)
                else:
                    # Gentle rate via primary proxy so we never contend with quant-tier2-klines lanes
                    _backfill_paginated_symbol_1m(cp, s.clean_dir, t, cur_year, bg_pool=None)
            except Exception as exc:
                logger.warning("Stable 1m failed %s: %s", t.sid, exc)
            done_1m += 1
            summary.update(
                {
                    "updated_at_utc": datetime.now(timezone.utc).isoformat(),
                    "done_1m": done_1m,
                    "total_1m": tot,
                    "current_1m": f"{t.exchange.upper()} {t.canon_sym}",
                    "status": "completed" if done_1m >= tot else "running_1m",
                }
            )
            _write_status(s.meta_dir / "stablecoin_status.json", summary)
    logger.info("Stablecoin 1m backfill completed (%d/%d)", done_1m, tot)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill USD1, USDGO & major stablecoin 1d + 1m data into NAS Parquet")
    parser.add_argument("--only-1d", action="store_true", help="Run fast 1d daily K-line sync only")
    args = parser.parse_args()
    run_stablecoin_full_backfill(include_1m=not args.only_1d)


if __name__ == "__main__":
    main()
