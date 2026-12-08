"""Local end-to-end smoke test verifying Parquet schemas, dynamic split-adjusted ATH drawdown,
PIT ASOF JOIN valuation (PE/PB/Dividend Yield), and BTC L2 OBI calculations."""

from __future__ import annotations

import tempfile
from datetime import date
from pathlib import Path

import pyarrow as pa

from quant_hub.query.duck_client import QuantLakeClient
from quant_hub.schemas import (
    BARS_1D_SCHEMA,
    CORPORATE_ACTIONS_SCHEMA,
    FINANCIALS_PIT_SCHEMA,
    ORDERBOOK_L2_SNAP_SCHEMA,
)
from quant_hub.storage import write_parquet_atomic


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        hot = Path(tmp) / "quant_hot"
        clean = hot / "lake" / "clean"

        # 1. Synthetic unadjusted NVDA-like bars across a 10-for-1 split on 2024-06-10
        bars = pa.Table.from_pylist(
            [
                {"trade_date": date(2024, 6, 6), "sid": "EQ:US:NVDA", "open": 1200.0, "high": 1250.0, "low": 1190.0, "close": 1210.0, "volume": 1e6, "turnover": 1.2e9, "currency": "USD", "adj_method": "bfq", "source": "test"},
                {"trade_date": date(2024, 6, 7), "sid": "EQ:US:NVDA", "open": 1210.0, "high": 1220.0, "low": 1180.0, "close": 1208.0, "volume": 1e6, "turnover": 1.2e9, "currency": "USD", "adj_method": "bfq", "source": "test"},
                {"trade_date": date(2024, 6, 10), "sid": "EQ:US:NVDA", "open": 120.4, "high": 123.0, "low": 117.0, "close": 121.8, "volume": 1e7, "turnover": 1.2e9, "currency": "USD", "adj_method": "bfq", "source": "test"},
                {"trade_date": date(2024, 6, 11), "sid": "EQ:US:NVDA", "open": 121.5, "high": 122.0, "low": 118.0, "close": 115.0, "volume": 1e7, "turnover": 1.15e9, "currency": "USD", "adj_method": "bfq", "source": "test"},
            ],
            schema=BARS_1D_SCHEMA,
        )
        write_parquet_atomic(bars, clean / "bars_1d" / "asset=eq_us" / "year=2024" / "data.parquet")

        ca = pa.Table.from_pylist(
            [
                {"sid": "EQ:US:NVDA", "ex_date": date(2024, 6, 10), "record_date": date(2024, 6, 6), "pay_date": date(2024, 6, 7), "action_type": "SPLIT", "cash_dividend": 0.0, "split_ratio": 10.0, "currency": "USD", "source": "test"},
            ],
            schema=CORPORATE_ACTIONS_SCHEMA,
        )
        write_parquet_atomic(ca, clean / "corporate_actions" / "market=US" / "data.parquet")

        fin = pa.Table.from_pylist(
            [
                {"sid": "EQ:US:NVDA", "cik": "0001045810", "period_start": None, "period_end": date(2024, 4, 28), "ann_date": date(2024, 5, 29), "fiscal_year": 2024, "fiscal_period": "Q1", "form": "10-Q", "metric": "shares_out", "raw_tag": "dei:EntityCommonStockSharesOutstanding", "value": 2.46e9, "unit": "shares", "source": "sec_edgar"},
                {"sid": "EQ:US:NVDA", "cik": "0001045810", "period_start": None, "period_end": date(2024, 4, 28), "ann_date": date(2024, 5, 29), "fiscal_year": 2024, "fiscal_period": "Q1", "form": "10-Q", "metric": "equity", "raw_tag": "us-gaap:StockholdersEquity", "value": 49.1e9, "unit": "USD", "source": "sec_edgar"},
                {"sid": "EQ:US:NVDA", "cik": "0001045810", "period_start": date(2023, 1, 30), "period_end": date(2024, 1, 28), "ann_date": date(2024, 2, 21), "fiscal_year": 2024, "fiscal_period": "FY", "form": "10-K", "metric": "net_income", "raw_tag": "us-gaap:NetIncomeLoss", "value": 29.76e9, "unit": "USD", "source": "sec_edgar"},
                {"sid": "EQ:US:NVDA", "cik": "0001045810", "period_start": date(2023, 1, 30), "period_end": date(2024, 1, 28), "ann_date": date(2024, 2, 21), "fiscal_year": 2024, "fiscal_period": "FY", "form": "10-K", "metric": "cash_div_paid", "raw_tag": "us-gaap:PaymentsOfDividendsCommonStock", "value": 395e6, "unit": "USD", "source": "sec_edgar"},
            ],
            schema=FINANCIALS_PIT_SCHEMA,
        )
        write_parquet_atomic(fin, clean / "financials_pit" / "market=US" / "sec_edgar.parquet")

        ob = pa.Table.from_pylist(
            [
                {"ts_utc_ms": 1732406400000, "recv_utc_ms": 1732406400012, "sid": "CRYPTO:BINANCE:BTCUSDT-SPOT", "last_update_id": 1001, "bid_px": [98000.0, 97999.5, 97999.0], "bid_sz": [2.5, 1.5, 1.0], "ask_px": [98000.5, 98001.0, 98001.5], "ask_sz": [0.5, 1.0, 1.5], "best_bid": 98000.0, "best_ask": 98000.5, "mid_px": 98000.25, "spread_bps": 0.051, "source": "test"},
            ],
            schema=ORDERBOOK_L2_SNAP_SCHEMA,
        )
        write_parquet_atomic(
            ob,
            clean / "orderbook_l2_snap" / "asset=crypto" / "exchange=binance" / "market=spot" / "symbol=BTCUSDT" / "date=2024-11-24.parquet",
        )

        with QuantLakeClient(hot_root=hot) as client:
            dd = client.ath_drawdown_daily("EQ:US:NVDA", market="us")
            print("=== ATH Drawdown (Split-Adjusted Dynamically) ===")
            print(dd)
            # On 2024-06-11: adj_close=115.0, ath_so_far=125.0 -> drawdown = -8.0%
            assert abs(dd["drawdown_from_ath"][-1] - (-0.08)) < 1e-6

            val = client.pit_valuation_us("EQ:US:NVDA")
            print("\n=== PIT Valuation (ASOF JOIN + Split-Continuous Shares) ===")
            print(val)
            # Market cap & PE must stay continuous (~100x) across the 10-for-1 split on 2024-06-10!
            assert abs(val["pe_lyr"][1] - 99.85) < 0.2
            assert abs(val["pe_lyr"][2] - 100.68) < 0.2

            obi = client.btc_orderbook_imbalance("2024-11-24", market="spot", top_k=3)
            print("\n=== BTC Orderbook Imbalance ===")
            print(obi)
            # bid_vol=5.0, ask_vol=3.0 -> OBI = (5-3)/8 = 0.25
            assert abs(obi["obi_3"][0] - 0.25) < 1e-6

        print("\nALL SMOKE TESTS PASSED!")


if __name__ == "__main__":
    main()
