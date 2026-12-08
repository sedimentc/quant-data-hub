"""Unified PyArrow schemas for all raw fact tables.

All timestamps are stored as UTC milliseconds (int64) or ISO dates to eliminate
cross-market timezone and DST bugs. All price bars are stored UNADJUSTED (不复权).
"""

from __future__ import annotations

import pyarrow as pa

# 1. Raw unadjusted 1-minute bars (all asset classes)
BARS_1M_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),      # Bar open time in UTC milliseconds
        ("sid", pa.string()),           # e.g. EQ:US:AAPL, CRYPTO:BINANCE:BTCUSDT-SPOT
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("turnover", pa.float64()),
        ("trade_count", pa.int64()),
        ("session", pa.string()),       # REG / PRE / POST / 24x7
        ("source", pa.string()),
    ]
)

# 2. Raw unadjusted daily bars
BARS_1D_SCHEMA = pa.schema(
    [
        ("trade_date", pa.date32()),    # Exchange local trading date
        ("sid", pa.string()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("turnover", pa.float64()),
        ("currency", pa.string()),
        ("adj_method", pa.string()),    # Always "bfq" (unadjusted) for canonical raw bars
        ("source", pa.string()),
    ]
)

# 3. Raw tick-by-tick trades (BTC spot/perp, future L2 stocks/futures)
TRADES_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),          # Exchange event/trade time UTC ms
        ("recv_utc_ms", pa.int64()),        # Local receive time UTC ms (0 for historical backfill)
        ("sid", pa.string()),
        ("trade_id", pa.int64()),
        ("price", pa.float64()),
        ("qty", pa.float64()),
        ("quote_qty", pa.float64()),
        ("aggressor_side", pa.int8()),      # 1 = buyer-initiated, -1 = seller-initiated, 0 = unknown
        ("source", pa.string()),
    ]
)

# 4. L2 Orderbook periodic snapshots (fixed Top-N levels in list columns for fast DuckDB/Polars vectorization)
ORDERBOOK_L2_SNAP_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("recv_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("last_update_id", pa.int64()),
        ("bid_px", pa.list_(pa.float64())),  # Descending: best bid first
        ("bid_sz", pa.list_(pa.float64())),
        ("ask_px", pa.list_(pa.float64())),  # Ascending: best ask first
        ("ask_sz", pa.list_(pa.float64())),
        ("best_bid", pa.float64()),
        ("best_ask", pa.float64()),
        ("mid_px", pa.float64()),
        ("spread_bps", pa.float64()),
        ("source", pa.string()),
    ]
)

# 5. Raw L2 Orderbook incremental delta events (lossless archive for full book replay)
ORDERBOOK_L2_DELTA_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("recv_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("first_update_id", pa.int64()),
        ("final_update_id", pa.int64()),
        ("prev_final_update_id", pa.int64()),
        ("is_snapshot", pa.bool_()),         # True for full REST sync snapshot; False for WS diff
        ("bid_px", pa.list_(pa.float64())),
        ("bid_sz", pa.list_(pa.float64())),
        ("ask_px", pa.list_(pa.float64())),
        ("ask_sz", pa.list_(pa.float64())),
        ("source", pa.string()),
    ]
)

# 6. Corporate actions (splits, dividends, rights issues)
CORPORATE_ACTIONS_SCHEMA = pa.schema(
    [
        ("sid", pa.string()),
        ("ex_date", pa.date32()),
        ("record_date", pa.date32()),
        ("pay_date", pa.date32()),
        ("action_type", pa.string()),        # DIVIDEND / SPLIT / BONUS / RIGHTS
        ("cash_dividend", pa.float64()),     # Per share cash dividend in original currency
        ("split_ratio", pa.float64()),       # e.g. 10.0 for 10-for-1 split, 0.1 for 1-for-10 reverse split
        ("currency", pa.string()),
        ("source", pa.string()),
    ]
)

# 7. Point-in-Time (PIT) Raw Financial Facts (SEC EDGAR / Miana / EastMoney)
FINANCIALS_PIT_SCHEMA = pa.schema(
    [
        ("sid", pa.string()),
        ("cik", pa.string()),
        ("period_start", pa.date32()),
        ("period_end", pa.date32()),         # Report period end (e.g. 2025-12-31)
        ("ann_date", pa.date32()),           # CRITICAL: True public filing/announcement date (prevents look-ahead bias)
        ("fiscal_year", pa.int32()),
        ("fiscal_period", pa.string()),      # Q1 / Q2 / Q3 / Q4 / FY
        ("form", pa.string()),               # 10-K / 10-Q / 20-F / INTERIM / ANNUAL
        ("metric", pa.string()),             # Standardized code: revenue, net_income, equity, shares_out, cfo, capex, cash_div_paid...
        ("raw_tag", pa.string()),            # Original XBRL tag or vendor item name
        ("value", pa.float64()),
        ("unit", pa.string()),               # USD / HKD / CNY / shares
        ("source", pa.string()),
    ]
)

# 8. Historical FX Rates (Frankfurter / ECB)
FX_RATES_SCHEMA = pa.schema(
    [
        ("rate_date", pa.date32()),
        ("base_ccy", pa.string()),           # e.g. USD
        ("quote_ccy", pa.string()),          # e.g. CNY / HKD
        ("rate", pa.float64()),
        ("source", pa.string()),
    ]
)

# 9. Funding Rates & Open Interest for Crypto Perps
FUNDING_RATES_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("funding_rate", pa.float64()),
        ("mark_price", pa.float64()),
        ("source", pa.string()),
    ]
)

# 10. Percentage Order Book Depth (30s ±0.2%..±5% cumulative BTC & USD depth)
BOOK_DEPTH_PCT_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("percentage", pa.float64()),        # -5, -4, -3, -2, -1, -0.2, +0.2, +1, +2, +3, +4, +5
        ("depth_qty", pa.float64()),         # Cumulative BTC quantity
        ("notional_usd", pa.float64()),      # Cumulative USD notional
        ("source", pa.string()),
    ]
)

# 11. 5-Minute Perpetual Futures Open Interest & Long/Short Ratio Metrics
DERIV_METRICS_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("open_interest", pa.float64()),
        ("open_interest_usd", pa.float64()),
        ("top_trader_ls_acct_ratio", pa.float64()),
        ("top_trader_ls_pos_ratio", pa.float64()),
        ("global_ls_acct_ratio", pa.float64()),
        ("taker_buy_sell_vol_ratio", pa.float64()),
        ("source", pa.string()),
    ]
)

# 12. 1-Second Options Implied Volatility Index (BTCBVOLUSDT)
BVOL_INDEX_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("sid", pa.string()),
        ("bvol_index", pa.float64()),
        ("source", pa.string()),
    ]
)

# 13. Multi-Exchange Perpetual OI, Implied Price, Basis & Funding Snapshots (1m / 5m / 4h-backfill)
MULTI_EXCHANGE_OI_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),            # UTC ms (bucket or exact snapshot timestamp)
        ("exchange", pa.string()),            # binance, okx, bybit, bitget, kucoin, gate, mexc, hyperliquid, deribit, dydx
        ("symbol", pa.string()),              # Canonical base coin, e.g. EVAA, BTC
        ("contract_code", pa.string()),       # Native exchange contract, e.g. EVAAUSDT, EVAAUSDTM
        ("oi_coin", pa.float64()),            # Open interest in 1-unit canonical tokens
        ("oi_usd", pa.float64()),             # Open interest notional in USD
        ("implied_price", pa.float64()),      # oi_usd / oi_coin (cross-check price)
        ("last_price", pa.float64()),         # Perpetual last traded price (normalized per 1 coin)
        ("mark_price", pa.float64()),         # Perpetual mark price
        ("index_price", pa.float64()),        # Exchange index price
        ("spot_price", pa.float64()),         # Same-exchange spot price (0.0 if absent)
        ("basis_bps", pa.float64()),          # Perp vs spot premium in bps (NaN if no spot)
        ("funding_rate", pa.float64()),       # Raw per-settlement funding rate (e.g. -0.005 = -0.5%)
        ("funding_interval_h", pa.float64()), # Settlement interval in hours (1, 2, 4, 8)
        ("vol_24h_usd", pa.float64()),        # 24h perp turnover in USD
        ("source", pa.string()),              # live_1m / live_5m / hist_4h_backfill
    ]
)
