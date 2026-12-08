"""米安纳 (Miana) 适配器：港美股原生不复权 K 线 + TuShare 兼容三表/日线.

Endpoints verified in handoff pack (2026-11-24) & direct HTTP 200 from NAS:
- https://miana.com.cn/api/stock/v3/kline (method=bfq unadjusted)
- https://miana.com.cn/api/tushare/v1/{us_daily,hk_daily,us_income,hk_income,...}
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

import httpx
import pyarrow as pa

from quant_hub.config import Settings, get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA, FINANCIALS_PIT_SCHEMA
from quant_hub.storage import upsert_parquet_partition

logger = logging.getLogger(__name__)
# Prevent httpx INFO logs from printing query-string tokens
logging.getLogger("httpx").setLevel(logging.WARNING)


def _to_sid(market: str, symbol: str) -> str:
    m = market.upper()
    s = symbol.upper()
    if m == "HK":
        code = s.replace(".HK", "").zfill(5)
        return f"EQ:HKEX:{code}"
    return f"EQ:US:{s.replace('.US', '')}"


def _format_v3_symbol(market: str, symbol: str) -> str:
    m = market.upper()
    s = symbol.upper()
    if m == "US" and not s.endswith(".US"):
        return f"{s}.US"
    if m == "HK" and not s.endswith(".HK"):
        return f"{s.zfill(5)}.HK"
    return s


class MianaAdapter:
    BASE_V3 = "https://miana.com.cn/api/stock/v3"
    BASE_TS = "https://miana.com.cn/api/tushare/v1"

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        if not self.settings.miana_api_token:
            raise ValueError("Missing MIANA_API_TOKEN in environment / .env")
        self.token = self.settings.miana_api_token

    def fetch_kline_bfq(
        self,
        symbol: str,
        market: str,
        bar_type: str = "d1",
        begin_date: str = "2020-01-01 00:00:00",
        end_date: str | None = None,
        limit: int = 5000,
    ) -> list[dict[str, Any]]:
        """Fetch raw UNADJUSTED (bfq) klines from Miana stock/v3/kline.

        bar_type: e.g. 'd1' for daily, 'm1' for 1-minute (subject to vendor plan).
        """
        v3_symbol = _format_v3_symbol(market, symbol)
        params = {
            "token": self.token,
            "symbol": v3_symbol,
            "type": bar_type,
            "method": "bfq",
            "beginDate": begin_date,
            "endDate": end_date or datetime.now().strftime("%Y-%m-%d 23:59:59"),
            "limit": limit,
        }
        with httpx.Client(timeout=30.0) as client:
            resp = client.get(f"{self.BASE_V3}/kline", params=params)
            resp.raise_for_status()
            payload = resp.json()
        if str(payload.get("code")) != "200":
            raise RuntimeError(f"Miana v3/kline error for {symbol}: {payload.get('msg') or payload.get('code')}")
        return payload.get("data") or []

    def fetch_tushare_table(self, endpoint: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Call Miana TuShare-compatible endpoint (us_daily, hk_daily, us_income, hk_income, etc.)."""
        req_params = {"token": self.token, **params}
        with httpx.Client(timeout=30.0) as client:
            resp = client.get(f"{self.BASE_TS}/{endpoint}", params=req_params)
            resp.raise_for_status()
            payload = resp.json()
        if str(payload.get("code")) not in ("0", "200"):
            raise RuntimeError(f"Miana tushare/{endpoint} error: {payload.get('msg') or payload.get('code')}")
        table = payload.get("data") or {}
        fields = table.get("fields") or []
        items = table.get("items") or []
        return [dict(zip(fields, row)) for row in items]

    def sync_daily_bars(self, market: str, symbol: str, start_date: date, end_date: date) -> int:
        """Fetch unadjusted daily bars for US or HK stock and upsert into clean Parquet lake."""
        m = market.lower()
        assert m in ("us", "hk")
        sid = _to_sid(m, symbol)
        currency = "USD" if m == "us" else "HKD"

        rows = self.fetch_kline_bfq(
            symbol=symbol,
            market=m,
            bar_type="d1",
            begin_date=f"{start_date.isoformat()} 00:00:00",
            end_date=f"{end_date.isoformat()} 23:59:59",
            limit=10000,
        )
        if not rows:
            # Fallback to TuShare-compatible daily endpoint
            ts_rows = self.fetch_tushare_table(
                f"{m}_daily",
                {
                    "ts_code": symbol,
                    "start_date": start_date.strftime("%Y%m%d"),
                    "end_date": end_date.strftime("%Y%m%d"),
                    "fields": "ts_code,trade_date,open,high,low,close,vol,amount",
                },
            )
            records = []
            for r in ts_rows:
                td = str(r["trade_date"])
                d = date(int(td[:4]), int(td[4:6]), int(td[6:8]))
                records.append(
                    {
                        "trade_date": d,
                        "sid": sid,
                        "open": float(r["open"]),
                        "high": float(r["high"]),
                        "low": float(r["low"]),
                        "close": float(r["close"]),
                        "volume": float(r.get("vol") or 0.0),
                        "turnover": float(r.get("amount") or 0.0),
                        "currency": currency,
                        "adj_method": "bfq",
                        "source": "miana_tushare",
                    }
                )
        else:
            records = []
            for r in rows:
                d = date.fromisoformat(str(r["date"])[:10])
                records.append(
                    {
                        "trade_date": d,
                        "sid": sid,
                        "open": float(r["open"]),
                        "high": float(r["high"]),
                        "low": float(r["low"]),
                        "close": float(r["close"]),
                        "volume": float(r.get("volume") or r.get("vol") or 0.0),
                        "turnover": float(r.get("amount") or r.get("turnover") or 0.0),
                        "currency": currency,
                        "adj_method": "bfq",
                        "source": "miana_v3_bfq",
                    }
                )

        if not records:
            return 0

        # Partition by year for clean incremental maintenance
        by_year: dict[int, list[dict[str, Any]]] = {}
        for rec in records:
            by_year.setdefault(rec["trade_date"].year, []).append(rec)

        total = 0
        for year, y_records in by_year.items():
            table = pa.Table.from_pylist(y_records, schema=BARS_1D_SCHEMA)
            target = (
                self.settings.clean_dir
                / "bars_1d"
                / f"asset=eq_{m}"
                / f"year={year:04d}"
                / "data.parquet"
            )
            total += upsert_parquet_partition(
                table,
                target,
                dedup_keys=["sid", "trade_date"],
                order_by=["sid", "trade_date"],
                schema=BARS_1D_SCHEMA,
            )
        logger.info("Synced Miana daily %s (%s): %d records", sid, m, len(records))
        return len(records)

    def sync_income_statements(self, market: str, symbol: str, start_date: str = "20200101", end_date: str | None = None) -> int:
        """Pull income statement items via Miana TuShare-compatible endpoint."""
        m = market.lower()
        sid = _to_sid(m, symbol)
        rows = self.fetch_tushare_table(
            f"{m}_income",
            {
                "ts_code": symbol,
                "start_date": start_date,
                "end_date": end_date or date.today().strftime("%Y%m%d"),
                "fields": "ts_code,end_date,ind_name,ind_value",
            },
        )
        if not rows:
            return 0
        records = []
        for r in rows:
            val = r.get("ind_value")
            if val is None or val == "":
                continue
            ed = str(r["end_date"])
            end_d = date(int(ed[:4]), int(ed[4:6]), int(ed[6:8]))
            records.append(
                {
                    "sid": sid,
                    "cik": "",
                    "period_start": None,
                    "period_end": end_d,
                    # Note: Miana TuShare income endpoint may omit filing date; use SEC EDGAR for strict US PIT ann_date
                    "ann_date": end_d,
                    "fiscal_year": end_d.year,
                    "fiscal_period": f"Q{(end_d.month - 1) // 3 + 1}",
                    "form": "MIANA_INCOME",
                    "metric": str(r["ind_name"]),
                    "raw_tag": str(r["ind_name"]),
                    "value": float(val),
                    "unit": "USD" if m == "us" else "HKD",
                    "source": "miana_tushare",
                }
            )
        if not records:
            return 0
        table = pa.Table.from_pylist(records, schema=FINANCIALS_PIT_SCHEMA)
        target = self.settings.clean_dir / "financials_pit" / f"market={m.upper()}" / "miana_income.parquet"
        return upsert_parquet_partition(
            table,
            target,
            dedup_keys=["sid", "period_end", "raw_tag", "source"],
            order_by=["sid", "period_end", "ann_date"],
            schema=FINANCIALS_PIT_SCHEMA,
        )
