"""Tier-1 Full 3-Market Equities & Point-in-Time Financials Backfill Engine.

Covers ALL China A-Shares (active + delisted), HK Stocks, and US Stocks:
- Stage S1 (`s1_sec_edgar_all_us_pit`):
  Streams official SEC EDGAR `companyfacts.zip` (1.43 GB, ~18,000+ active & delisted US filers)
  into `/data/hot/lake/clean/financials_pit/market=US/sec_batch_*.parquet` with exact `filed` (`ann_date`).
- Stage S2 (`s2_cn_ashare_daily_bfq`):
  Saves survivorship-bias-free `cn_stock_basic` (L+D+P) & `hk_stock_basic`, then pulls 2026->2005
  full-market unadjusted A-share `daily` + `adj_factor` by `trade_date`.
- Stage S3 (`s3_hk_daily_bfq`):
  Pulls 2026->2005 full-market unadjusted HK `hk_daily` by `trade_date`.
- Stage S4 (`s4_us_daily_bfq`):
  Pulls 2026->2005 full-market unadjusted US `us_daily` by `trade_date` (with `offset=0,8000,...` pagination
  capturing all ~11,800+ US stocks/ETFs/ADRs).
- Stage S5 (`s5_cn_pit_financials_dividends`):
  Pulls all 5,925+ A-shares (including 344 delisted!) Point-in-Time `income`, `balancesheet`, `cashflow`,
  `fina_indicator` (parent/deducted net profit, YoY growth, ROE), and `dividend` (`corporate_actions`).
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import orjson
import pyarrow as pa
import pyarrow.parquet as pq

from quant_hub.adapters.sec_edgar import VALID_FORMS
from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, CORPORATE_ACTIONS_SCHEMA, FINANCIALS_PIT_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [eq_full] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("eq_full")

SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_BULK_ZIP_URL = "https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip"
MIANA_TS_BASE = "https://miana.com.cn/api/tushare/v1"

SEC_EXTENDED_TAGS: dict[str, list[tuple[str, str]]] = {
    "revenue": [
        ("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
        ("us-gaap", "Revenues"),
        ("us-gaap", "SalesRevenueNet"),
    ],
    "gross_profit": [("us-gaap", "GrossProfit")],
    "operating_income": [("us-gaap", "OperatingIncomeLoss")],
    "net_income": [("us-gaap", "NetIncomeLoss"), ("us-gaap", "ProfitLoss")],
    "total_assets": [("us-gaap", "Assets")],
    "total_liabilities": [("us-gaap", "Liabilities")],
    "equity": [
        ("us-gaap", "StockholdersEquity"),
        ("us-gaap", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"),
    ],
    "cash_and_equiv": [("us-gaap", "CashAndCashEquivalentsAtCarryingValue")],
    "cfo": [("us-gaap", "NetCashProvidedByUsedInOperatingActivities")],
    "cfi": [("us-gaap", "NetCashProvidedByUsedInInvestingActivities")],
    "cff": [("us-gaap", "NetCashProvidedByUsedInFinancingActivities")],
    "capex": [("us-gaap", "PaymentsToAcquirePropertyPlantAndEquipment")],
    "cash_div_paid": [("us-gaap", "PaymentsOfDividendsCommonStock"), ("us-gaap", "PaymentsOfDividends")],
    "buyback_paid": [("us-gaap", "PaymentsForRepurchaseOfCommonStock")],
    "shares_out": [
        ("dei", "EntityCommonStockSharesOutstanding"),
        ("us-gaap", "CommonStockSharesOutstanding"),
        ("us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding"),
    ],
}

ADJ_FACTOR_SCHEMA = pa.schema(
    [
        ("trade_date", pa.date32()),
        ("sid", pa.string()),
        ("adj_factor", pa.float64()),
        ("source", pa.string()),
    ]
)


def _atomic_write_pq(tbl: pa.Table, dst: Path) -> None:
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


def _parse_ymd(s: Any) -> date | None:
    if not s:
        return None
    st = str(s).strip().replace("-", "")
    if len(st) != 8 or not st.isdigit():
        return None
    try:
        return date(int(st[:4]), int(st[4:6]), int(st[6:8]))
    except ValueError:
        return None


class EqTracker:
    def __init__(self, status_file: Path) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "initializing",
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


def _miana_call(client: httpx.Client, token: str, endpoint: str, params: dict[str, Any], retries: int = 8) -> list[dict[str, Any]]:
    req = {"token": token, **params}
    for attempt in range(retries):
        try:
            r = client.get(f"{MIANA_TS_BASE}/{endpoint}", params=req)
            r.raise_for_status()
            payload = orjson.loads(r.content)
            if str(payload.get("code")) not in ("0", "200"):
                msg = str(payload.get("msg") or payload.get("code"))
                if "频" in msg or "limit" in msg.lower() or "429" in msg:
                    time.sleep(2.5 * (attempt + 1))
                    continue
                return []
            tbl = payload.get("data") or {}
            fields = tbl.get("fields") or []
            items = tbl.get("items") or []
            return [dict(zip(fields, row)) for row in items]
        except Exception as exc:
            safe_err = re.sub(r"token=[^&'\"\s]+", "token=***", str(exc))
            if attempt + 1 >= retries:
                logger.warning("Miana %s failed (%s): %s", endpoint, {k: v for k, v in params.items() if k != "token"}, safe_err)
                return []
            time.sleep(2.5 * (attempt + 1))
    return []


def run_stage_s1_sec_bulk(settings, tracker: EqTracker) -> None:
    us_pit_dir = settings.clean_dir / "financials_pit" / "market=US"
    us_pit_dir.mkdir(parents=True, exist_ok=True)
    done_marker = us_pit_dir / "_sec_bulk_complete.json"
    if done_marker.exists():
        meta = json.loads(done_marker.read_text())
        tracker.update("s1_sec_edgar_all_us_pit", meta["total_ciks"], meta["total_ciks"], "SEC 全美股财报已就绪")
        return

    sec_zip = settings.cold_root / "raw_imports" / "sec_companyfacts.zip"
    sec_zip.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": settings.sec_user_agent, "Accept-Encoding": "gzip, deflate"}
    px_url = settings.crypto_proxy_url.strip() if settings.crypto_proxy_url else None
    sec_client_kw: dict[str, Any] = {"timeout": 600.0, "follow_redirects": True, "headers": headers}
    if px_url:
        sec_client_kw["proxy"] = px_url

    with httpx.Client(**sec_client_kw) as client:
        cik_to_ticker: dict[str, str] = {}
        try:
            r_tk = client.get(SEC_TICKERS_URL)
            r_tk.raise_for_status()
            for item in r_tk.json().values():
                cik10 = str(item["cik_str"]).zfill(10)
                tkr = str(item["ticker"]).upper().strip()
                if cik10 not in cik_to_ticker and tkr:
                    cik_to_ticker[cik10] = tkr
        except Exception as exc:
            logger.warning("Ticker map warning: %s", exc)

        if not sec_zip.exists() or sec_zip.stat().st_size < 1_000_000_000:
            logger.info("Downloading SEC EDGAR companyfacts.zip (1.43 GB)...")
            tracker.update("s1_sec_edgar_all_us_pit", 0, 100, "正在直连下载 SEC 1.43GB 整包...")
            tmp_z = sec_zip.with_suffix(".zip.tmp")
            downloaded_mb = 0
            with client.stream("GET", SEC_BULK_ZIP_URL) as resp:
                resp.raise_for_status()
                total_b = int(resp.headers.get("content-length") or 1_430_000_000)
                with open(tmp_z, "wb") as fp:
                    for chunk in resp.iter_bytes(chunk_size=4 * 1024 * 1024):
                        fp.write(chunk)
                        downloaded_mb += len(chunk) / (1024 * 1024)
                        if int(downloaded_mb) % 40 < 5:
                            pct_dl = min(99, int(downloaded_mb * 1024 * 1024 / total_b * 40))
                            tracker.update("s1_sec_edgar_all_us_pit", pct_dl, 100, f"下载整包 {downloaded_mb:.0f} MB")
            os.replace(tmp_z, sec_zip)

    logger.info("Parsing SEC companyfacts.zip in streaming batches...")
    with zipfile.ZipFile(sec_zip) as zf:
        json_names = sorted(n for n in zf.namelist() if n.endswith(".json"))
        total_ciks = len(json_names)
        batch_size = 1000
        for b_idx in range(0, total_ciks, batch_size):
            batch_no = b_idx // batch_size
            out_pq = us_pit_dir / f"sec_batch_{batch_no:02d}.parquet"
            chunk_names = json_names[b_idx : b_idx + batch_size]
            if out_pq.exists():
                tracker.update("s1_sec_edgar_all_us_pit", min(b_idx + batch_size, total_ciks), total_ciks, f"跳过已存在 batch_{batch_no:02d}")
                continue

            recs: list[dict[str, Any]] = []
            for jname in chunk_names:
                # e.g. CIK0000320193.json
                stem = Path(jname).stem.upper()
                cik10 = stem.replace("CIK", "").zfill(10)
                tkr = cik_to_ticker.get(cik10)
                sid = f"EQ:US:{tkr}" if tkr else f"EQ:US:CIK{cik10}"
                try:
                    doc = orjson.loads(zf.read(jname))
                except Exception:
                    continue
                facts = doc.get("facts") or {}
                for metric, cands in SEC_EXTENDED_TAGS.items():
                    for tax, tag in cands:
                        node = (facts.get(tax) or {}).get(tag)
                        if not node:
                            continue
                        for unit_name, items in (node.get("units") or {}).items():
                            if unit_name not in ("USD", "shares"):
                                continue
                            for it in items:
                                form = str(it.get("form") or "")
                                if form not in VALID_FORMS:
                                    continue
                                filed = it.get("filed")
                                end_s = it.get("end")
                                val = it.get("val")
                                if not filed or not end_s or val is None:
                                    continue
                                start_s = it.get("start")
                                try:
                                    end_d = date.fromisoformat(end_s[:10])
                                    ann_d = date.fromisoformat(filed[:10])
                                    st_d = date.fromisoformat(start_s[:10]) if start_s else None
                                except ValueError:
                                    continue
                                recs.append(
                                    {
                                        "sid": sid,
                                        "cik": cik10,
                                        "period_start": st_d,
                                        "period_end": end_d,
                                        "ann_date": ann_d,
                                        "fiscal_year": int(it.get("fy") or end_d.year),
                                        "fiscal_period": str(it.get("fp") or ""),
                                        "form": form,
                                        "metric": metric,
                                        "raw_tag": f"{tax}:{tag}",
                                        "value": float(val),
                                        "unit": unit_name,
                                        "source": "sec_edgar_bulk",
                                    }
                                )
            if recs:
                tbl = pa.Table.from_pylist(recs, schema=FINANCIALS_PIT_SCHEMA)
                _atomic_write_pq(tbl, out_pq)
            del recs
            tracker.update(
                "s1_sec_edgar_all_us_pit",
                min(b_idx + batch_size, total_ciks),
                total_ciks,
                f"已解析美股公司 {min(b_idx + batch_size, total_ciks)}/{total_ciks}",
            )

    # Remove initial 8-stock seed file if bulk completed so no duplicates
    seed_f = us_pit_dir / "sec_edgar.parquet"
    if seed_f.exists():
        seed_f.unlink(missing_ok=True)
    done_marker.write_text(json.dumps({"total_ciks": total_ciks, "completed_at": datetime.now(timezone.utc).isoformat()}))


def _weekdays_in_year(y: int, today_d: date) -> list[date]:
    d = date(y, 1, 1)
    end_d = min(date(y, 12, 31), today_d)
    out = []
    while d <= end_d:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def run_stage_s2_cn_daily(client: httpx.Client, token: str, settings, tracker: EqTracker) -> list[str]:
    # 1. Stock master (L + D + P -> zero survivorship bias!)
    cn_all: list[dict[str, Any]] = []
    for st in ("L", "D", "P"):
        rows = _miana_call(client, token, "stock_basic", {"list_status": st, "fields": "ts_code,symbol,name,area,industry,market,list_status,list_date,delist_date"})
        cn_all.extend(rows)
    if cn_all:
        _atomic_write_pq(pa.Table.from_pylist(cn_all), settings.meta_dir / "cn_stock_basic.parquet")

    hk_all = _miana_call(client, token, "hk_basic", {})
    if hk_all:
        _atomic_write_pq(pa.Table.from_pylist(hk_all), settings.meta_dir / "hk_stock_basic.parquet")

    today_d = datetime.now(timezone.utc).date()
    years = list(range(today_d.year, 2004, -1))
    for idx, y in enumerate(years, 1):
        out_1d = settings.clean_dir / "bars_1d" / "asset=eq_cn" / f"year={y:04d}.parquet"
        out_adj = settings.clean_dir / "adj_factors" / "asset=eq_cn" / f"year={y:04d}.parquet"
        if out_1d.exists() and out_adj.exists():
            tracker.update("s2_cn_ashare_daily_bfq", idx, len(years), f"跳过已完成 {y} 年")
            continue

        days = _weekdays_in_year(y, today_d)
        bar_recs: list[dict[str, Any]] = []
        adj_recs: list[dict[str, Any]] = []

        def _fetch_cn_day(d: date) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
            ds = d.strftime("%Y%m%d")
            b_out, a_out = [], []
            d_rows = _miana_call(client, token, "daily", {"trade_date": ds})
            if not d_rows:
                return b_out, a_out
            for r in d_rows:
                if r.get("close") is None or r.get("open") is None:
                    continue
                c_val = float(r["close"])
                o_val = float(r["open"]) if r.get("open") is not None else c_val
                b_out.append(
                    {
                        "trade_date": d,
                        "sid": f"EQ:CN:{r['ts_code']}",
                        "open": o_val,
                        "high": float(r["high"]) if r.get("high") is not None else max(o_val, c_val),
                        "low": float(r["low"]) if r.get("low") is not None else min(o_val, c_val),
                        "close": c_val,
                        "volume": float(r.get("vol") or 0.0) * 100.0,
                        "turnover": float(r.get("amount") or 0.0) * 1000.0,
                        "currency": "CNY",
                        "adj_method": "bfq",
                        "source": "miana_cn_daily",
                    }
                )
            a_rows = _miana_call(client, token, "adj_factor", {"trade_date": ds})
            for r in a_rows:
                if r.get("adj_factor") is not None:
                    a_out.append(
                        {
                            "trade_date": d,
                            "sid": f"EQ:CN:{r['ts_code']}",
                            "adj_factor": float(r["adj_factor"]),
                            "source": "miana_adj_factor",
                        }
                    )
            return b_out, a_out

        with ThreadPoolExecutor(max_workers=4) as pool:
            for b_part, a_part in pool.map(_fetch_cn_day, days):
                bar_recs.extend(b_part)
                adj_recs.extend(a_part)

        if bar_recs:
            bar_recs.sort(key=lambda x: (x["sid"], x["trade_date"]))
            _atomic_write_pq(pa.Table.from_pylist(bar_recs, schema=BARS_1D_SCHEMA), out_1d)
        if adj_recs:
            adj_recs.sort(key=lambda x: (x["sid"], x["trade_date"]))
            _atomic_write_pq(pa.Table.from_pylist(adj_recs, schema=ADJ_FACTOR_SCHEMA), out_adj)
        tracker.update("s2_cn_ashare_daily_bfq", idx, len(years), f"A股 {y} 年 ({len(bar_recs)} 条)")

    return sorted({r["ts_code"] for r in cn_all if r.get("ts_code")})


def run_stage_s3_hk_daily(client: httpx.Client, token: str, settings, tracker: EqTracker) -> None:
    today_d = datetime.now(timezone.utc).date()
    years = list(range(today_d.year, 2004, -1))
    for idx, y in enumerate(years, 1):
        out_1d = settings.clean_dir / "bars_1d" / "asset=eq_hk" / f"year={y:04d}_full.parquet"
        if out_1d.exists():
            tracker.update("s3_hk_daily_bfq", idx, len(years), f"跳过港股 {y} 年")
            continue

        days = _weekdays_in_year(y, today_d)
        bar_recs: list[dict[str, Any]] = []

        def _fetch_hk_day(d: date) -> list[dict[str, Any]]:
            ds = d.strftime("%Y%m%d")
            out = []
            offset = 0
            while True:
                rows = _miana_call(client, token, "hk_daily", {"trade_date": ds, "offset": offset, "limit": 8000})
                if not rows:
                    break
                for r in rows:
                    if r.get("close") is None:
                        continue
                    c_val = float(r["close"])
                    o_val = float(r["open"]) if r.get("open") is not None else c_val
                    code = str(r["ts_code"]).replace(".HK", "").zfill(5)
                    out.append(
                        {
                            "trade_date": d,
                            "sid": f"EQ:HKEX:{code}",
                            "open": o_val,
                            "high": float(r["high"]) if r.get("high") is not None else max(o_val, c_val),
                            "low": float(r["low"]) if r.get("low") is not None else min(o_val, c_val),
                            "close": c_val,
                            "volume": float(r.get("vol") or 0.0),
                            "turnover": float(r.get("amount") or 0.0),
                            "currency": "HKD",
                            "adj_method": "bfq",
                            "source": "miana_hk_daily",
                        }
                    )
                if len(rows) < 8000:
                    break
                offset += 8000
            return out

        with ThreadPoolExecutor(max_workers=4) as pool:
            for part in pool.map(_fetch_hk_day, days):
                bar_recs.extend(part)

        if bar_recs:
            bar_recs.sort(key=lambda x: (x["sid"], x["trade_date"]))
            _atomic_write_pq(pa.Table.from_pylist(bar_recs, schema=BARS_1D_SCHEMA), out_1d)
            old_seed = settings.clean_dir / "bars_1d" / "asset=eq_hk" / f"year={y:04d}"
            if old_seed.exists():
                shutil.rmtree(old_seed, ignore_errors=True)
        tracker.update("s3_hk_daily_bfq", idx, len(years), f"港股 {y} 年 ({len(bar_recs)} 条)")


def run_stage_s4_us_daily(client: httpx.Client, token: str, settings, tracker: EqTracker) -> None:
    today_d = datetime.now(timezone.utc).date()
    years = list(range(today_d.year, 2004, -1))
    for idx, y in enumerate(years, 1):
        out_1d = settings.clean_dir / "bars_1d" / "asset=eq_us" / f"year={y:04d}_full.parquet"
        if out_1d.exists():
            tracker.update("s4_us_daily_bfq", idx, len(years), f"跳过美股 {y} 年")
            continue

        days = _weekdays_in_year(y, today_d)
        bar_recs: list[dict[str, Any]] = []

        def _fetch_us_day(d: date) -> list[dict[str, Any]]:
            ds = d.strftime("%Y%m%d")
            out = []
            offset = 0
            while True:
                rows = _miana_call(client, token, "us_daily", {"trade_date": ds, "offset": offset, "limit": 8000})
                if not rows:
                    break
                for r in rows:
                    if r.get("close") is None:
                        continue
                    c_val = float(r["close"])
                    o_val = float(r["open"]) if r.get("open") is not None else c_val
                    tkr = str(r["ts_code"]).upper().strip()
                    out.append(
                        {
                            "trade_date": d,
                            "sid": f"EQ:US:{tkr}",
                            "open": o_val,
                            "high": float(r["high"]) if r.get("high") is not None else max(o_val, c_val),
                            "low": float(r["low"]) if r.get("low") is not None else min(o_val, c_val),
                            "close": c_val,
                            "volume": float(r.get("vol") or 0.0),
                            "turnover": float(r.get("amount") or 0.0),
                            "currency": "USD",
                            "adj_method": "bfq",
                            "source": "miana_us_daily",
                        }
                    )
                if len(rows) < 8000:
                    break
                offset += 8000
            return out

        with ThreadPoolExecutor(max_workers=4) as pool:
            for part in pool.map(_fetch_us_day, days):
                bar_recs.extend(part)

        if bar_recs:
            bar_recs.sort(key=lambda x: (x["sid"], x["trade_date"]))
            _atomic_write_pq(pa.Table.from_pylist(bar_recs, schema=BARS_1D_SCHEMA), out_1d)
            old_seed = settings.clean_dir / "bars_1d" / "asset=eq_us" / f"year={y:04d}"
            if old_seed.exists():
                shutil.rmtree(old_seed, ignore_errors=True)
        tracker.update("s4_us_daily_bfq", idx, len(years), f"美股 {y} 年 ({len(bar_recs)} 条)")


CN_FINA_FIELDS = {
    "income": [
        ("total_revenue", "CNY"),
        ("revenue", "CNY"),
        ("operate_profit", "CNY"),
        ("total_profit", "CNY"),
        ("n_income", "CNY"),
        ("n_income_attr_p", "CNY"),
        ("basic_eps", "CNY"),
    ],
    "balancesheet": [
        ("total_share", "shares"),
        ("total_assets", "CNY"),
        ("total_liab", "CNY"),
        ("total_hldr_eqy_exc_min_int", "CNY"),
        ("money_cap", "CNY"),
    ],
    "cashflow": [
        ("n_cashflow_act", "CNY"),
        ("n_cashflow_inv_act", "CNY"),
        ("n_cash_flows_fnc_act", "CNY"),
        ("c_pay_acq_const_fiolta", "CNY"),
        ("c_dist_div_prof_cp_int", "CNY"),
    ],
    "fina_indicator": [
        ("profit_dedt", "CNY"),
        ("roe", "pct"),
        ("grossprofit_margin", "pct"),
        ("tr_yoy", "pct"),
        ("or_yoy", "pct"),
        ("netprofit_yoy", "pct"),
        ("dt_netprofit_yoy", "pct"),
    ],
}


def _fetch_one_cn_fundamentals(client: httpx.Client, token: str, ts_code: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    sid = f"EQ:CN:{ts_code}"
    fin_out: list[dict[str, Any]] = []
    ca_out: list[dict[str, Any]] = []

    for ep, field_specs in CN_FINA_FIELDS.items():
        rows = _miana_call(client, token, ep, {"ts_code": ts_code})
        for r in rows:
            if ep != "fina_indicator" and str(r.get("report_type") or "1") != "1":
                continue
            end_d = _parse_ymd(r.get("end_date"))
            ann_d = _parse_ymd(r.get("f_ann_date") or r.get("ann_date")) or end_d
            if not end_d or not ann_d:
                continue
            q = (end_d.month - 1) // 3 + 1
            fp = "FY" if end_d.month == 12 else f"Q{q}"
            for col_name, unit in field_specs:
                val = r.get(col_name)
                if val is None or val == "":
                    continue
                try:
                    fval = float(val)
                except (TypeError, ValueError):
                    continue
                fin_out.append(
                    {
                        "sid": sid,
                        "cik": "",
                        "period_start": date(end_d.year, 1, 1),
                        "period_end": end_d,
                        "ann_date": ann_d,
                        "fiscal_year": end_d.year,
                        "fiscal_period": fp,
                        "form": f"CN_{ep.upper()}",
                        "metric": col_name,
                        "raw_tag": f"{ep}:{col_name}",
                        "value": fval,
                        "unit": unit,
                        "source": "miana_cn_pit",
                    }
                )

    div_rows = _miana_call(client, token, "dividend", {"ts_code": ts_code})
    for r in div_rows:
        if str(r.get("div_proc") or "") != "实施":
            continue
        ex_d = _parse_ymd(r.get("ex_date"))
        if not ex_d:
            continue
        rec_d = _parse_ymd(r.get("record_date"))
        pay_d = _parse_ymd(r.get("pay_date"))
        cash_div = float(r.get("cash_div_tax") or r.get("cash_div") or 0.0)
        stk_div = float(r.get("stk_div") or 0.0)
        split_ratio = 1.0 + stk_div if stk_div > 0 else 1.0
        ca_out.append(
            {
                "sid": sid,
                "ex_date": ex_d,
                "record_date": rec_d,
                "pay_date": pay_d,
                "action_type": "DIV_SPLIT" if (cash_div > 0 and stk_div > 0) else ("SPLIT" if stk_div > 0 else "DIVIDEND"),
                "cash_dividend": cash_div,
                "split_ratio": split_ratio,
                "currency": "CNY",
                "source": "miana_cn_dividend",
            }
        )
    return fin_out, ca_out


def run_stage_s5_cn_pit_financials(client: httpx.Client, token: str, cn_codes: list[str], settings, tracker: EqTracker) -> None:
    if not cn_codes:
        return
    fin_dir = settings.clean_dir / "financials_pit" / "market=CN"
    ca_dir = settings.clean_dir / "corporate_actions" / "market=CN"
    batch_sz = 150
    total = len(cn_codes)

    for b_start in range(0, total, batch_sz):
        b_no = b_start // batch_sz
        out_fin = fin_dir / f"batch_{b_no:02d}.parquet"
        out_ca = ca_dir / f"batch_{b_no:02d}.parquet"
        chunk = cn_codes[b_start : b_start + batch_sz]
        if out_fin.exists():
            try:
                existing_sids = len(set(pq.read_table(out_fin, columns=["sid"]).column("sid").to_pylist()))
            except Exception:
                existing_sids = 0
            if existing_sids >= max(1, int(len(chunk) * 0.85)):
                tracker.update("s5_cn_pit_financials_dividends", min(b_start + batch_sz, total), total, f"已校验批次 {b_no:02d} ({existing_sids}只)")
                continue

        fin_batch: list[dict[str, Any]] = []
        ca_batch: list[dict[str, Any]] = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            futs = {pool.submit(_fetch_one_cn_fundamentals, client, token, code): code for code in chunk}
            for fut in as_completed(futs):
                try:
                    f_part, c_part = fut.result()
                    fin_batch.extend(f_part)
                    ca_batch.extend(c_part)
                except Exception as exc:
                    logger.warning("CN fina warn %s: %s", futs[fut], exc)

        if fin_batch:
            _atomic_write_pq(pa.Table.from_pylist(fin_batch, schema=FINANCIALS_PIT_SCHEMA), out_fin)
        if ca_batch:
            _atomic_write_pq(pa.Table.from_pylist(ca_batch, schema=CORPORATE_ACTIONS_SCHEMA), out_ca)
        tracker.update(
            "s5_cn_pit_financials_dividends",
            min(b_start + batch_sz, total),
            total,
            f"A股三表+分红 {min(b_start + batch_sz, total)}/{total}",
        )


def run_tier1_equities_full() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    tracker = EqTracker(settings.meta_dir / "tier1_equities_status.json")

    # Stage S1: Official SEC EDGAR All-US Point-in-Time 3-Statements (companyfacts.zip)
    run_stage_s1_sec_bulk(settings, tracker)

    token = settings.miana_api_token
    if not token:
        raise RuntimeError("MIANA_API_TOKEN missing in .env")

    limits = httpx.Limits(max_connections=16, max_keepalive_connections=12)
    with httpx.Client(timeout=45.0, follow_redirects=True, limits=limits) as client:
        cn_codes = run_stage_s2_cn_daily(client, token, settings, tracker)
        run_stage_s3_hk_daily(client, token, settings, tracker)
        run_stage_s4_us_daily(client, token, settings, tracker)
        run_stage_s5_cn_pit_financials(client, token, cn_codes, settings, tracker)

    tracker.finish()
    logger.info("ALL TIER-1 A/HK/US EQUITIES & POINT-IN-TIME FINANCIALS COMPLETED!")


if __name__ == "__main__":
    run_tier1_equities_full()
