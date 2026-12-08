"""Free public adapters verified HTTP 200 directly from NAS:
1. Frankfurter (ECB) historical daily FX rates (USD/HKD/CNY)
2. EastMoney F10 original-currency financial reports (HK/US)
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

import httpx
import pyarrow as pa

from quant_hub.config import Settings, get_settings
from quant_hub.schemas import FX_RATES_SCHEMA
from quant_hub.storage import upsert_parquet_partition

logger = logging.getLogger(__name__)


def sync_fx_rates(start_date: date, end_date: date, settings: Settings | None = None) -> int:
    """Sync daily USD->CNY, USD->HKD, HKD->CNY historical FX rates from Frankfurter."""
    settings = settings or get_settings()
    url = f"https://api.frankfurter.dev/v1/{start_date.isoformat()}..{end_date.isoformat()}"
    records: list[dict[str, Any]] = []

    with httpx.Client(timeout=30.0) as client:
        for base, quotes in [("USD", "CNY,HKD"), ("HKD", "CNY,USD")]:
            resp = client.get(url, params={"base": base, "symbols": quotes})
            resp.raise_for_status()
            data = resp.json()
            for day_s, rates in (data.get("rates") or {}).items():
                d = date.fromisoformat(day_s)
                for q_ccy, rate_val in rates.items():
                    records.append(
                        {
                            "rate_date": d,
                            "base_ccy": base,
                            "quote_ccy": q_ccy,
                            "rate": float(rate_val),
                            "source": "frankfurter_ecb",
                        }
                    )

    if not records:
        return 0
    table = pa.Table.from_pylist(records, schema=FX_RATES_SCHEMA)
    target = settings.clean_dir / "fx_rates" / "daily.parquet"
    rows = upsert_parquet_partition(
        table,
        target,
        dedup_keys=["rate_date", "base_ccy", "quote_ccy"],
        order_by=["rate_date", "base_ccy", "quote_ccy"],
        schema=FX_RATES_SCHEMA,
    )
    logger.info("Synced FX rates (%s..%s): %d rows", start_date, end_date, rows)
    return rows


def fetch_eastmoney_hk_income(security_code: str = "00700", page_size: int = 200) -> list[dict[str, Any]]:
    """Fetch HK original-currency income statement rows from EastMoney F10."""
    url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
    params = {
        "reportName": "RPT_HKF10_FN_INCOME",
        "columns": "ALL",
        "filter": f'(SECURITY_CODE="{security_code}")',
        "pageNumber": 1,
        "pageSize": page_size,
    }
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(url, params=params)
        resp.raise_for_status()
        payload = resp.json()
    return (payload.get("result") or {}).get("data") or []
