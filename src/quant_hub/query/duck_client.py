"""Mac Mini research-side DuckDB + Polars query client.

Computes derived investment metrics dynamically from raw unadjusted facts:
1. Drawdown from All-Time High (ATH) at every timestamp/date (with dynamic split adjustment)
2. Point-in-Time (PIT) PE-TTM, PB, and Cash Dividend Yield via DuckDB ASOF JOIN (zero look-ahead bias)
3. BTC L2 Order Book Imbalance (OBI / OFI) & spread analytics
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import polars as pl

from quant_hub.config import Settings, get_settings


class QuantLakeClient:
    def __init__(self, hot_root: str | Path | None = None, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.hot_root = Path(hot_root) if hot_root else self.settings.hot_root
        self.clean_dir = self.hot_root / "lake" / "clean"
        self.con = duckdb.connect()

    def close(self) -> None:
        self.con.close()

    def __enter__(self) -> QuantLakeClient:
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def _query_pl(self, sql: str, params: list | None = None) -> pl.DataFrame:
        rel = self.con.sql(sql, params=params) if params is not None else self.con.sql(sql)
        arrow_tbl = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.arrow()
        return pl.from_arrow(arrow_tbl)

    def ath_drawdown_daily(self, sid: str, market: str = "us") -> pl.DataFrame:
        """Compute historical running ATH and drawdown-from-ATH at every trading day.

        Dynamically applies cumulative split adjustments from `corporate_actions` (if present)
        while preserving raw unadjusted prices as source of truth.
        """
        bars_glob = (self.clean_dir / "bars_1d" / f"asset=eq_{market.lower()}" / "**" / "*.parquet").as_posix()
        ca_glob = (self.clean_dir / "corporate_actions" / "**" / "*.parquet").as_posix()
        has_ca = any((self.clean_dir / "corporate_actions").rglob("*.parquet"))

        if has_ca:
            sql = f"""
            WITH raw_bars AS (
                SELECT trade_date, sid, open, high, low, close, volume
                FROM read_parquet('{bars_glob}')
                WHERE sid = ?
            ),
            splits AS (
                SELECT sid, ex_date, split_ratio
                FROM read_parquet('{ca_glob}')
                WHERE sid = ? AND action_type = 'SPLIT' AND split_ratio IS NOT NULL AND split_ratio > 0
            ),
            adj AS (
                SELECT
                    b.trade_date,
                    b.sid,
                    b.high / COALESCE(EXP(SUM(LN(s.split_ratio))), 1.0) AS adj_high,
                    b.close / COALESCE(EXP(SUM(LN(s.split_ratio))), 1.0) AS adj_close,
                    b.close AS raw_close
                FROM raw_bars b
                LEFT JOIN splits s
                  ON b.sid = s.sid AND b.trade_date < s.ex_date
                GROUP BY b.trade_date, b.sid, b.high, b.close
            )
            SELECT
                trade_date,
                sid,
                raw_close,
                adj_close,
                MAX(adj_high) OVER (
                    PARTITION BY sid ORDER BY trade_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS ath_so_far,
                adj_close / MAX(adj_high) OVER (
                    PARTITION BY sid ORDER BY trade_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) - 1.0 AS drawdown_from_ath
            FROM adj
            ORDER BY trade_date
            """
            return self._query_pl(sql, [sid, sid])

        sql = f"""
        SELECT
            trade_date,
            sid,
            close AS raw_close,
            close AS adj_close,
            MAX(high) OVER (
                PARTITION BY sid ORDER BY trade_date
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS ath_so_far,
            close / MAX(high) OVER (
                PARTITION BY sid ORDER BY trade_date
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) - 1.0 AS drawdown_from_ath
        FROM read_parquet('{bars_glob}')
        WHERE sid = ?
        ORDER BY trade_date
        """
        return self._query_pl(sql, [sid])

    def pit_valuation_us(self, sid: str) -> pl.DataFrame:
        """Compute strictly Point-in-Time (no look-ahead bias) Market Cap, PE-LYR, PB, and Dividend Yield.

        Uses DuckDB ASOF JOIN matching each trading day ONLY against SEC filings where ann_date <= trade_date,
        AND adjusts `shares_out` for any stock splits occurring between the filing's `period_end` and `trade_date`
        so Market Cap / PE / PB remain continuous across split dates before the next 10-Q is filed!
        """
        bars_glob = (self.clean_dir / "bars_1d" / "asset=eq_us" / "**" / "*.parquet").as_posix()
        fin_glob = (self.clean_dir / "financials_pit" / "market=US" / "*.parquet").as_posix()
        ca_glob = (self.clean_dir / "corporate_actions" / "**" / "*.parquet").as_posix()
        has_ca = any((self.clean_dir / "corporate_actions").rglob("*.parquet"))

        splits_cte = (
            f"""
            splits AS (
                SELECT sid, ex_date, split_ratio
                FROM read_parquet('{ca_glob}')
                WHERE sid = ? AND action_type = 'SPLIT' AND split_ratio IS NOT NULL AND split_ratio > 0
            ),
            """
            if has_ca
            else "splits AS (SELECT CAST(NULL AS VARCHAR) AS sid, CAST(NULL AS DATE) AS ex_date, 1.0 AS split_ratio WHERE FALSE),"
        )
        params = [sid, sid, sid] if has_ca else [sid, sid]

        sql = f"""
        WITH prices AS (
            SELECT trade_date, sid, close
            FROM read_parquet('{bars_glob}')
            WHERE sid = ?
            ORDER BY trade_date
        ),
        raw_fin AS (
            SELECT *
            FROM read_parquet('{fin_glob}')
            WHERE sid = ?
        ),
        {splits_cte}
        shares AS (
            SELECT ann_date, period_end AS shares_period_end, value AS raw_shares_out
            FROM raw_fin
            WHERE metric = 'shares_out' AND value > 0
            QUALIFY ROW_NUMBER() OVER (PARTITION BY ann_date ORDER BY period_end DESC) = 1
            ORDER BY ann_date
        ),
        equity AS (
            SELECT ann_date, value AS total_equity
            FROM raw_fin
            WHERE metric = 'equity'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY ann_date ORDER BY period_end DESC) = 1
            ORDER BY ann_date
        ),
        ni_fy AS (
            SELECT ann_date, value AS net_income_fy
            FROM raw_fin
            WHERE metric = 'net_income'
              AND (fiscal_period = 'FY' OR (period_start IS NOT NULL AND DATEDIFF('day', period_start, period_end) >= 350))
            QUALIFY ROW_NUMBER() OVER (PARTITION BY ann_date ORDER BY period_end DESC) = 1
            ORDER BY ann_date
        ),
        div_fy AS (
            SELECT ann_date, ABS(value) AS cash_div_fy
            FROM raw_fin
            WHERE metric = 'cash_div_paid'
              AND (fiscal_period = 'FY' OR (period_start IS NOT NULL AND DATEDIFF('day', period_start, period_end) >= 350))
            QUALIFY ROW_NUMBER() OVER (PARTITION BY ann_date ORDER BY period_end DESC) = 1
            ORDER BY ann_date
        ),
        joined AS (
            SELECT
                p.trade_date,
                p.sid,
                p.close,
                s.raw_shares_out,
                s.shares_period_end,
                e.total_equity,
                n.net_income_fy,
                d.cash_div_fy
            FROM prices p
            ASOF JOIN shares s ON p.trade_date >= s.ann_date
            ASOF LEFT JOIN equity e ON p.trade_date >= e.ann_date
            ASOF LEFT JOIN ni_fy n ON p.trade_date >= n.ann_date
            ASOF LEFT JOIN div_fy d ON p.trade_date >= d.ann_date
        ),
        split_adj_shares AS (
            SELECT
                j.trade_date,
                j.sid,
                j.close,
                j.raw_shares_out * COALESCE(EXP(SUM(LN(sp.split_ratio))), 1.0) AS shares_out,
                j.total_equity,
                j.net_income_fy,
                j.cash_div_fy
            FROM joined j
            LEFT JOIN splits sp
              ON j.sid = sp.sid
             AND sp.ex_date > j.shares_period_end
             AND sp.ex_date <= j.trade_date
            GROUP BY j.trade_date, j.sid, j.close, j.raw_shares_out, j.total_equity, j.net_income_fy, j.cash_div_fy
        )
        SELECT
            trade_date,
            sid,
            close,
            shares_out,
            close * shares_out AS market_cap,
            (close * shares_out) / NULLIF(net_income_fy, 0) AS pe_lyr,
            (close * shares_out) / NULLIF(total_equity, 0) AS pb,
            cash_div_fy / NULLIF(close * shares_out, 0) AS dividend_yield,
            cash_div_fy / NULLIF(net_income_fy, 0) AS payout_ratio
        FROM split_adj_shares
        ORDER BY trade_date
        """
        return self._query_pl(sql, params)

    def btc_orderbook_imbalance(self, day_str: str, market: str = "spot", top_k: int = 5) -> pl.DataFrame:
        """Compute Top-K order book imbalance (OBI) and spread stats for a recorded BTC day."""
        path = (
            self.clean_dir
            / "orderbook_l2_snap"
            / "asset=crypto"
            / "exchange=binance"
            / f"market={market}"
            / "symbol=BTCUSDT"
            / f"date={day_str}.parquet"
        )
        sql = f"""
        SELECT
            to_timestamp(ts_utc_ms / 1000.0) AS ts_utc,
            best_bid,
            best_ask,
            mid_px,
            spread_bps,
            list_sum(bid_sz[1:{top_k}]) AS bid_vol_k,
            list_sum(ask_sz[1:{top_k}]) AS ask_vol_k,
            (list_sum(bid_sz[1:{top_k}]) - list_sum(ask_sz[1:{top_k}]))
              / NULLIF(list_sum(bid_sz[1:{top_k}]) + list_sum(ask_sz[1:{top_k}]), 0) AS obi_{top_k}
        FROM read_parquet('{path.as_posix()}')
        ORDER BY ts_utc_ms
        """
        return self._query_pl(sql)
