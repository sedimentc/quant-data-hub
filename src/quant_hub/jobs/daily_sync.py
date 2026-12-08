"""Daily orchestration job for UGREEN DXP4800 Plus.

Runs both one-shot (`--once`) and lightweight daemon (`--daemon`, triggers daily at UTC 00:20 & 10:30):
1. Compacts completed UTC days of BTC buffer chunks -> clean ZSTD daily Parquet files.
2. Syncs historical FX rates (Frankfurter) + SEC EDGAR US PIT financials (direct, no proxy).
3. Syncs Miana US/HK unadjusted daily bars if MIANA_API_TOKEN is configured.
4. Mirrors irreproducible datasets (meta, financials, corporate actions, live BTC L2 depth & trades)
   from GM7 NVMe (/volume1/quant_hot) -> WD Red 8TB HDD (/volume2/quant_cold/backup_from_ssd).
"""

from __future__ import annotations

import argparse
import gc
import logging
import time
from datetime import date, datetime, timedelta, timezone

from quant_hub.adapters.eastmoney_fx import sync_fx_rates
from quant_hub.adapters.miana import MianaAdapter
from quant_hub.adapters.sec_edgar import SecEdgarAdapter
from quant_hub.config import Settings, get_settings
from quant_hub.schemas import (
    ORDERBOOK_L2_DELTA_SCHEMA,
    ORDERBOOK_L2_SNAP_SCHEMA,
    TRADES_SCHEMA,
)
from quant_hub.storage import compact_buffer_day, mirror_hot_to_cold

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [daily_sync] %(message)s")
logger = logging.getLogger("daily_sync")


def compact_completed_btc_days(settings: Settings) -> None:
    today_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    dataset_specs = [
        ("trades", TRADES_SCHEMA, ["sid", "trade_id"], ["ts_utc_ms", "trade_id"]),
        ("orderbook_l2_snap", ORDERBOOK_L2_SNAP_SCHEMA, ["sid", "ts_utc_ms"], ["ts_utc_ms"]),
        ("orderbook_l2_delta", ORDERBOOK_L2_DELTA_SCHEMA, ["sid", "final_update_id", "is_snapshot"], ["ts_utc_ms", "final_update_id"]),
    ]

    for ds, schema, dedup_keys, order_by in dataset_specs:
        base = settings.buffer_dir / ds
        if not base.exists():
            continue
        for date_dir in sorted(base.rglob("date=*")):
            if not date_dir.is_dir():
                continue
            day_str = date_dir.name.split("=", 1)[1]
            if day_str >= today_utc:
                continue  # Leave today's active buffer untouched until UTC midnight passes
            rel_parent = date_dir.parent.relative_to(settings.buffer_dir)
            clean_file = settings.clean_dir / rel_parent / f"date={day_str}.parquet"
            compact_buffer_day(date_dir, clean_file, dedup_keys=dedup_keys, order_by=order_by, schema=schema)


def run_once(sync_sec: bool = True, lookback_days: int = 10) -> None:
    settings = get_settings()
    settings.ensure_dirs()
    today = date.today()
    start_d = today - timedelta(days=lookback_days)

    logger.info("=== 1. Compacting completed BTC & Multi-OI buffer days ===")
    try:
        compact_completed_btc_days(settings)
    except Exception:
        logger.exception("BTC buffer compaction failed")
    try:
        from quant_hub.collectors.oi_anomaly_collector import compact_multi_oi_buffers
        compact_multi_oi_buffers()
    except Exception:
        logger.exception("Multi-OI buffer compaction failed")

    logger.info("=== 2. Syncing FX rates (Frankfurter) ===")
    try:
        sync_fx_rates(start_d, today, settings)
    except Exception:
        logger.exception("FX sync failed")

    if settings.miana_api_token:
        logger.info("=== 3. Syncing US/HK unadjusted daily bars via Miana ===")
        try:
            miana = MianaAdapter(settings)
            for sym in settings.us_watchlist:
                try:
                    miana.sync_daily_bars("us", sym, start_d, today)
                except Exception:
                    logger.exception("Miana US sync failed for %s", sym)
            for sym in settings.hk_watchlist:
                try:
                    miana.sync_daily_bars("hk", sym, start_d, today)
                except Exception:
                    logger.exception("Miana HK sync failed for %s", sym)
        except Exception:
            logger.exception("Miana adapter initialization failed")
    else:
        logger.info("MIANA_API_TOKEN not set; skipping Miana daily bars sync.")

    if sync_sec:
        logger.info("=== 4. Syncing US PIT financials via SEC EDGAR ===")
        try:
            SecEdgarAdapter(settings).sync_symbols(settings.us_watchlist)
        except Exception:
            logger.exception("SEC EDGAR sync failed")

    logger.info("=== 4b. Syncing Stablecoin (USD1, USDGO, USDC, FDUSD, RLUSD, USDE...) 1d bars ===")
    try:
        from quant_hub.collectors.stablecoin_backfill import run_stablecoin_1d_sync
        run_stablecoin_1d_sync()
    except Exception:
        logger.exception("Stablecoin daily sync failed")

    logger.info("=== 4c. Syncing CSI 1000 (IM futures 1d/1m, MO options 1d, 000852 & ETFs 1d/1m) ===")
    if settings.miana_api_token:
        try:
            from quant_hub.collectors.csi1000_backfill import sync_csi1000_daily_incremental
            sync_csi1000_daily_incremental(preserve_status=True)
        except Exception:
            logger.exception("CSI 1000 daily incremental sync failed")
    else:
        logger.info("MIANA_API_TOKEN not set; skipping CSI 1000 sync.")

    logger.info("=== 4d. Syncing Full-Market 1d & 1m Incremental (Equities CN/HK/US, 99 Futures 1d+1m, Crypto 17 Venues) ===")
    try:
        from quant_hub.collectors.daily_full_market_sync import (
            SyncTracker,
            sync_all_equities_1d_incremental,
            sync_all_futures_1d_incremental,
            sync_all_futures_1m_incremental,
            sync_binance_1d_incremental,
            sync_cn_hk_1m_incremental,
            sync_tier2_16venues_incremental,
        )
        from quant_hub.collectors.phase1_and_queue_runner import sync_binance_1m_recent_days, sync_us_core_1m_yahoo

        tracker = SyncTracker(settings.meta_dir / "daily_full_sync_status.json")
        subtasks = [
            ("equities_1d", lambda: sync_all_equities_1d_incremental(tracker=tracker)),
            ("futures_1d", lambda: sync_all_futures_1d_incremental(lookback_days=10, tracker=tracker)),
            ("binance_1d", lambda: sync_binance_1d_incremental(tracker=tracker)),
            ("tier2_16venues_1d", lambda: sync_tier2_16venues_incremental(do_1d=True, do_1m=False, lookback_days_1d=12, include_dex=True, tracker=tracker)),
            ("binance_1m", lambda: sync_binance_1m_recent_days(lookback_days=4)),
            ("us_1m", lambda: sync_us_core_1m_yahoo(settings.clean_dir, settings.crypto_proxy_url, top_n=700, lookback_days=6)),
            ("futures_1m", lambda: sync_all_futures_1m_incremental(lookback_days=6, tracker=tracker)),
            ("cn_hk_1m", lambda: sync_cn_hk_1m_incremental(markets=("eq_hk", "eq_cn"), lookback_days=6, tracker=tracker)),
            ("tier2_16venues_1m", lambda: sync_tier2_16venues_incremental(do_1d=False, do_1m=True, lookback_days_1m=5, include_dex=True, tracker=tracker)),
        ]
        for st_name, st_fn in subtasks:
            try:
                st_fn()
            except Exception:
                logger.exception("Step 4d sub-task %s failed (continuing)", st_name)
            finally:
                gc.collect()
        tracker.finish()
    except Exception:
        logger.exception("Full-market 1d/1m incremental sync failed")

    logger.info("=== 5. Cross-disk disaster backup (GM7 NVMe -> WD 8TB HDD) ===")
    try:
        mirror_hot_to_cold(
            settings.hot_root,
            settings.backup_dir,
            subpaths=[
                "meta",
                "lake/clean/financials_pit",
                "lake/clean/corporate_actions",
                "lake/clean/fx_rates",
                "lake/clean/orderbook_l2_snap",
                "lake/clean/orderbook_l2_delta",
                "lake/clean/trades",
                "lake/clean/futures_meta",
                "lake/clean/futures_ticks/product=IM",
                "lake/clean/futures_daily_ext",
                "lake/clean/futures_1m_oi",
                "lake/clean/options_daily",
                "lake/clean/bars_1d/asset=futures_cn",
                "lake/clean/bars_1d/asset=index_cn",
                "lake/clean/bars_1d/asset=etf_cn",
                "lake/clean/bars_1m/asset=futures_cn",
                "lake/clean/bars_1m/asset=index_cn",
                "lake/clean/bars_1m/asset=etf_cn",
                "lake/clean/multi_oi",
            ],
        )
    except Exception:
        logger.exception("Cross-disk backup failed")

    logger.info("=== Daily sync cycle completed ===")


def run_daemon() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    slot_file = settings.meta_dir / "daily_sync_last_slot.txt"
    last_run_slot: str | None = slot_file.read_text(encoding="utf-8").strip() if slot_file.exists() else None
    logger.info("Starting daily_sync daemon (runs at UTC 00:20 and UTC 10:30, last_slot=%s)", last_run_slot)
    while True:
        now = datetime.now(timezone.utc)
        slot = f"{now.strftime('%Y-%m-%d')}_{now.hour:02d}"
        if (now.hour == 0 and now.minute >= 20) or (now.hour == 10 and now.minute >= 30):
            if last_run_slot != slot:
                last_run_slot = slot
                try:
                    slot_file.write_text(slot, encoding="utf-8")
                except Exception:
                    pass
                # Refresh SEC EDGAR on Sundays or first daily run
                run_once(sync_sec=(now.hour == 0 and now.weekday() == 6))
        time.sleep(30)


def main() -> None:
    parser = argparse.ArgumentParser(description="Daily compaction, sync, and cross-disk backup job")
    parser.add_argument("--daemon", action="store_true", help="Run continuously as a lightweight scheduler")
    parser.add_argument("--lookback-days", type=int, default=10)
    parser.add_argument("--skip-sec", action="store_true")
    args = parser.parse_args()

    if args.daemon:
        run_daemon()
    else:
        run_once(sync_sec=not args.skip_sec, lookback_days=args.lookback_days)


if __name__ == "__main__":
    main()
