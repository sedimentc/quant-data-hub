"""SEC EDGAR Official Free Point-in-Time (PIT) US Financials & Share Count Adapter.

Verified HTTP 200 directly from NAS without proxy.
Provides exact `filed` date (true public announcement date `ann_date`) to eliminate
look-ahead bias when computing historical PE-TTM, PB, PS, Dividend Yield, and FCF.
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date
from typing import Any

import httpx
import pyarrow as pa

from quant_hub.config import Settings, get_settings
from quant_hub.schemas import FINANCIALS_PIT_SCHEMA
from quant_hub.storage import upsert_parquet_partition

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
FACTS_URL_TMPL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"

# Map standard research metrics to prioritized US-GAAP / DEI XBRL tags
TAG_MAP: dict[str, list[tuple[str, str]]] = {
    "revenue": [
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "Revenues"),
        ("us-gaap", "SalesRevenueNet"),
    ],
    "net_income": [
        ("us-gaap", "NetIncomeLoss"),
        ("us-gaap", "ProfitLoss"),
    ],
    "equity": [
        ("us-gaap", "StockholdersEquity"),
        ("us-gaap", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"),
    ],
    "cfo": [
        ("us-gaap", "NetCashProvidedByUsedInOperatingActivities"),
    ],
    "capex": [
        ("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment"),
    ],
    "cash_div_paid": [
        ("us-gaap", "PaymentsOfDividendsCommonStock"),
        ("us-gaap", "PaymentsOfDividends"),
    ],
    "buyback_paid": [
        ("us-gaap", "PaymentsForRepurchaseOfCommonStock"),
    ],
    "shares_out": [
        ("dei", "EntityCommonStockSharesOutstanding"),
        ("us-gaap", "CommonStockSharesOutstanding"),
        ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding"),
    ],
}

VALID_FORMS = {"10-K", "10-Q", "10-K/A", "10-Q/A", "20-F", "20-F/A"}


class SecEdgarAdapter:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.headers = {
            "User-Agent": self.settings.sec_user_agent,
            "Accept-Encoding": "gzip, deflate",
        }
        self._ticker_to_cik: dict[str, str] | None = None

    def load_ticker_map(self, client: httpx.Client) -> dict[str, str]:
        if self._ticker_to_cik is not None:
            return self._ticker_to_cik
        resp = client.get(TICKERS_URL, headers=self.headers)
        resp.raise_for_status()
        raw = resp.json()
        mapping: dict[str, str] = {}
        for item in raw.values():
            ticker = str(item["ticker"]).upper()
            cik10 = str(item["cik_str"]).zfill(10)
            mapping[ticker] = cik10
        self._ticker_to_cik = mapping
        return mapping

    def sync_symbols(self, symbols: list[str]) -> int:
        all_records: list[dict[str, Any]] = []
        with httpx.Client(timeout=30.0, follow_redirects=True) as client:
            tmap = self.load_ticker_map(client)
            for sym in symbols:
                ticker = sym.upper()
                cik10 = tmap.get(ticker)
                if not cik10:
                    logger.warning("SEC CIK not found for %s (ADR/ETF may not file 10-K/10-Q)", ticker)
                    continue
                url = FACTS_URL_TMPL.format(cik10=cik10)
                resp = client.get(url, headers=self.headers)
                if resp.status_code == 404:
                    logger.warning("No companyfacts for %s (CIK %s)", ticker, cik10)
                    continue
                resp.raise_for_status()
                facts = resp.json().get("facts", {})
                recs = self._parse_facts(ticker, cik10, facts)
                all_records.extend(recs)
                logger.info("Parsed %d SEC PIT facts for %s (CIK %s)", len(recs), ticker, cik10)
                # Respect SEC fair-access rate limit (max 10 req/sec)
                time.sleep(0.15)

        if not all_records:
            return 0
        table = pa.Table.from_pylist(all_records, schema=FINANCIALS_PIT_SCHEMA)
        target = self.settings.clean_dir / "financials_pit" / "market=US" / "sec_edgar.parquet"
        return upsert_parquet_partition(
            table,
            target,
            dedup_keys=["sid", "period_start", "period_end", "ann_date", "metric", "raw_tag"],
            order_by=["sid", "ann_date", "period_end", "metric"],
            schema=FINANCIALS_PIT_SCHEMA,
        )

    def _parse_facts(self, ticker: str, cik10: str, facts: dict[str, Any]) -> list[dict[str, Any]]:
        sid = f"EQ:US:{ticker}"
        out: list[dict[str, Any]] = []
        for metric, tag_candidates in TAG_MAP.items():
            for taxonomy, tag in tag_candidates:
                node = facts.get(taxonomy, {}).get(tag)
                if not node:
                    continue
                units = node.get("units", {})
                for unit_name, items in units.items():
                    if unit_name not in ("USD", "shares"):
                        continue
                    for it in items:
                        form = str(it.get("form", ""))
                        if form not in VALID_FORMS:
                            continue
                        filed = it.get("filed")
                        end_s = it.get("end")
                        val = it.get("val")
                        if not filed or not end_s or val is None:
                            continue
                        start_s = it.get("start")
                        out.append(
                            {
                                "sid": sid,
                                "cik": cik10,
                                "period_start": date.fromisoformat(start_s) if start_s else None,
                                "period_end": date.fromisoformat(end_s),
                                "ann_date": date.fromisoformat(filed),
                                "fiscal_year": int(it.get("fy") or date.fromisoformat(end_s).year),
                                "fiscal_period": str(it.get("fp") or ""),
                                "form": form,
                                "metric": metric,
                                "raw_tag": f"{taxonomy}:{tag}",
                                "value": float(val),
                                "unit": unit_name,
                                "source": "sec_edgar",
                            }
                        )
        return out


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync US PIT financials & shares from SEC EDGAR")
    parser.add_argument("--symbols", help="Comma-separated tickers; defaults to US_WATCHLIST in .env")
    args = parser.parse_args()
    settings = get_settings()
    settings.ensure_dirs()
    syms = [s.strip() for s in args.symbols.split(",")] if args.symbols else settings.us_watchlist
    adapter = SecEdgarAdapter(settings)
    rows = adapter.sync_symbols(syms)
    logger.info("Total SEC EDGAR PIT rows stored: %d", rows)


if __name__ == "__main__":
    main()
