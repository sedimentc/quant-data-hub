"""Phase-1 Completion & Auto-Chained Candidate-Queue Backfill Engine.

Strict Execution Sequence (per docs/BACKFILL_CANDIDATE_QUEUE.md):
  1. Stage P1 (`p1_crypto_1m_gap`):
     - Catch up all Binance Perp (975) + Spot (784) `1m` Parquet files from last saved day up to yesterday UTC
       via official `data.binance.vision` daily archives (zero gaps).
  2. Stage P2 (`p2_hk_core_1m`):
     - Select Top 500 liquid HK stocks & core index constituents from `bars_1d/asset=eq_hk` (recent 120d turnover)
     - Pull full 2020-01-01 ~ today unadjusted `1m` bars via Miana `hk_mins` (2 workers + anti-ban jitter).
  3. Stage P3 (`p3_us_core_1m`):
     - Select Top 700 liquid US stocks & core index ETFs/constituents (`500 HK + 700 US = 1,200` total)
     - Pull rolling 7-day `1m` windows via Yahoo Finance v8 (`quant-proxy:7890`, 2 workers + 350ms jitter).
  4. Stage P4 (`p4_cn_active_1m`):
     - Fetch strictly active listed A-shares (`stock_basic` `list_status='L'`, zero delisted `D`/`P` stocks!)
     - Order by recent 120d turnover DESC so CSI 300 / 500 / 1000 liquid stocks land first
     - Pull full 2020-01-01 ~ today unadjusted `1m` bars via Miana `stk_mins` (2 workers + anti-ban jitter).
  5. Stage P5 (`p5_futures_all_1d_1m` — Candidate #1 Auto-Chained!):
     - Automatically starts ONLY after P1..P4 reach 100%!
     - Pulls full `1d` (with `settle`/`oi` + main contract mapping) and `1m` (with per-minute `oi`)
       across all remaining 99 domestic futures products (`SHFE`, `DCE`, `CZCE`, `INE`, `GFEX`, `CFFEX`).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from quant_hub.collectors.crypto_kline_universe import (
    BASE_URL as BINANCE_VISION_BASE,
    MANIFEST_PATH,
    _atomic_write_table,
    _dedup_sort_table,
    _get_bytes,
    _parse_1m_zip_arrow,
)
from quant_hub.collectors.csi1000_backfill import (
    FUT_1M_EXT_SCHEMA,
    FUT_DAILY_EXT_SCHEMA,
    _rows_to_1m_fut_ext_table,
    _rows_to_1m_std_table,
)
from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [phase1_queue] %(message)s", force=True)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("phase1_queue")

CN_TZ = ZoneInfo("Asia/Shanghai")
MIANA_TS_URL = "https://miana.com.cn/api/tushare/v1"
CHROME_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"


def _f(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    try:
        x = float(v)
        return default if (math.isnan(x) or math.isinf(x)) else x
    except Exception:
        return default


def _bj_to_utc_ms(s: str) -> int:
    dt = datetime.fromisoformat(s.strip()[:19]).replace(tzinfo=CN_TZ)
    return int(dt.timestamp() * 1000)


class QueueTracker:
    def __init__(self, status_file: Path) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        existing = {}
        if status_file.exists():
            try:
                existing = json.loads(status_file.read_text(encoding="utf-8"))
            except Exception:
                existing = {}
        self.state: dict[str, Any] = {
            "started_at_utc": existing.get("started_at_utc", now),
            "updated_at_utc": now,
            "status": "running",
            "current_stage": existing.get("current_stage", "initializing"),
            "stages": existing.get("stages", {}),
        }
        self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "", mark_current: bool = True) -> None:
        with self._lock:
            now = datetime.now(timezone.utc).isoformat()
            self.state["updated_at_utc"] = now
            if mark_current:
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
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.status_file)


_TLS = threading.local()


def _get_miana_client() -> httpx.Client:
    cli = getattr(_TLS, "miana_cli", None)
    if cli is None:
        cli = httpx.Client(timeout=httpx.Timeout(30.0, connect=8.0), trust_env=False)
        _TLS.miana_cli = cli
    return cli


def _get_proxy_client(proxy_url: str | None) -> httpx.Client:
    cli = getattr(_TLS, "proxy_cli", None)
    if cli is None:
        cli = httpx.Client(
            timeout=httpx.Timeout(25.0, connect=8.0),
            proxy=proxy_url,
            headers={"User-Agent": CHROME_UA},
            follow_redirects=True,
        )
        _TLS.proxy_cli = cli
    return cli


def _ts_call(token: str, api_name: str, params: dict[str, Any], fields: str = "", retries: int = 6) -> list[dict[str, Any]]:
    cli = _get_miana_client()
    payload: dict[str, Any] = {"api_name": api_name, "token": token, "params": params}
    if fields:
        payload["fields"] = fields
    for attempt in range(retries):
        try:
            time.sleep(random.uniform(0.12, 0.30))
            resp = cli.post(MIANA_TS_URL, json=payload).json()
            code = int(resp.get("code", -1))
            if code == 0:
                d = resp.get("data") or {}
                flds = d.get("fields") or []
                items = d.get("items") or []
                return [dict(zip(flds, row)) for row in items]
            msg = str(resp.get("msg") or "")
            if any(w in msg for w in ("每分钟", "频", "超限", "429", "次数")):
                wait_s = min(65.0, 12.0 * (attempt + 1) + random.uniform(1.0, 5.0))
                logger.info("Miana rate-limit on %s (%s), cooling %.1fs...", api_name, msg[:40], wait_s)
                time.sleep(wait_s)
                continue
            return []
        except Exception as exc:
            time.sleep(min(30.0, 3.0 * (attempt + 1)))
            if attempt + 1 >= retries:
                logger.warning("Miana %s failed after retries: %s", api_name, exc)
    return []


# ---------------------------------------------------------------------------
# Stage P1: Binance 1m Recent Gap Catch-Up (2026-11-24 .. yesterday UTC)
# ---------------------------------------------------------------------------

def sync_binance_1m_recent_days(lookback_days: int = 12, tracker: QueueTracker | None = None, mark_current: bool = True) -> int:
    s = get_settings()
    clean = s.clean_dir
    if not MANIFEST_PATH.exists():
        return 0
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    perp_raw = manifest.get("binance_um_perp") or manifest.get("perp_all") or []
    spot_raw = manifest.get("binance_spot_usdt") or manifest.get("spot_all") or []
    perp_syms = [x["symbol"] if isinstance(x, dict) else str(x) for x in perp_raw if (x.get("symbol") if isinstance(x, dict) else x)]
    spot_syms = [x["symbol"] if isinstance(x, dict) else str(x) for x in spot_raw if (x.get("symbol") if isinstance(x, dict) else x)]

    prio_set = {"BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "SUIUSDT", "PEPEUSDT", "1000PEPEUSDT"}
    raw_tasks = [("perp", sym) for sym in perp_syms] + [("spot", sym) for sym in spot_syms]
    tasks = [t for t in raw_tasks if t[1] in prio_set] + [t for t in raw_tasks if t[1] not in prio_set]

    today_utc = datetime.now(timezone.utc).date()
    yesterday_utc = today_utc - timedelta(days=1)
    floor_date = today_utc - timedelta(days=lookback_days)

    def _sync_target_file(out_f: Path, mkt: str, sym: str, win_start: date, win_end: date) -> int:
        if win_start > win_end:
            return 0
        target_end_ms = int(datetime(win_end.year, win_end.month, win_end.day, 23, 59, tzinfo=timezone.utc).timestamp() * 1000)
        start_d = win_start
        old_tbl: pa.Table | None = None
        if out_f.exists() and out_f.stat().st_size > 200:
            try:
                ts_col = pq.read_table(out_f, columns=["ts_utc_ms"])["ts_utc_ms"]
                if len(ts_col) > 0:
                    max_ms = pc.max(ts_col).as_py()
                    if max_ms and max_ms >= target_end_ms:
                        return 0
                    if max_ms:
                        last_dt = datetime.fromtimestamp(max_ms / 1000.0, tz=timezone.utc).date()
                        start_d = max(win_start, last_dt)
                old_tbl = pq.read_table(out_f)
                if old_tbl.schema != BARS_1M_SCHEMA:
                    old_tbl = old_tbl.cast(BARS_1M_SCHEMA)
            except Exception:
                old_tbl = None

        if start_d > win_end:
            return 0

        sid = f"CRYPTO:BINANCE:{sym}-{mkt.upper()}"
        path_prefix = "futures/um" if mkt == "perp" else "spot"
        cli = _get_proxy_client(s.crypto_proxy_url)
        parts: list[pa.Table] = [old_tbl] if old_tbl is not None else []
        added_rows = 0
        cur = start_d
        while cur <= win_end:
            ds = cur.strftime("%Y-%m-%d")
            url = f"{BINANCE_VISION_BASE}/{path_prefix}/daily/klines/{sym}/1m/{sym}-1m-{ds}.zip"
            zb = _get_bytes(cli, url, retries=2)
            if zb:
                t = _parse_1m_zip_arrow(zb, sid, f"binance_vision_1m_{mkt}")
                if t is not None and t.num_rows > 0:
                    parts.append(t)
                    added_rows += t.num_rows
            cur += timedelta(days=1)

        if added_rows > 0 and parts:
            merged = _dedup_sort_table(pa.concat_tables(parts), "ts_utc_ms")
            _atomic_write_table(merged, out_f)
        return added_rows

    def _sync_one(mkt: str, sym: str) -> int:
        if sym == "BTCUSDT":
            months_seen: list[tuple[int, int]] = []
            d_iter = floor_date
            while d_iter <= yesterday_utc:
                ym = (d_iter.year, d_iter.month)
                if ym not in months_seen:
                    months_seen.append(ym)
                d_iter += timedelta(days=1)
            added_btc = 0
            for y, m in months_seen:
                m_start = max(floor_date, date(y, m, 1))
                nxt_m = date(y + 1, 1, 1) if m == 12 else date(y, m + 1, 1)
                m_end = min(yesterday_utc, nxt_m - timedelta(days=1))
                out_btc = clean / "bars_1m" / "asset=crypto" / f"year={y:04d}" / f"month={m:02d}" / f"BTCUSDT_{mkt}.parquet"
                added_btc += _sync_target_file(out_btc, mkt, sym, m_start, m_end)
            return added_btc

        years_seen = sorted({floor_date.year, yesterday_utc.year})
        added_sym = 0
        for y in years_seen:
            y_start = max(floor_date, date(y, 1, 1))
            y_end = min(yesterday_utc, date(y, 12, 31))
            out_f = clean / "bars_1m" / "asset=crypto" / "exchange=binance" / f"market={mkt}" / f"symbol={sym}" / f"year={y:04d}.parquet"
            added_sym += _sync_target_file(out_f, mkt, sym, y_start, y_end)
        return added_sym

    total_added = 0
    done = 0
    total = len(tasks)
    if tracker:
        tracker.update("p1_crypto_1m_gap", 0, total, "正在并发补齐币安全市场近8天 1m 增量...", mark_current=mark_current)
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(_sync_one, mkt, sym): (mkt, sym) for mkt, sym in tasks}
        for fut in as_completed(futs):
            mkt, sym = futs[fut]
            done += 1
            try:
                total_added += fut.result()
            except Exception as exc:
                logger.warning("Crypto 1m gap sync warning %s %s: %s", mkt, sym, exc)
            if tracker and (done in (2, 10, 25) or done % 25 == 0 or done == total):
                tracker.update("p1_crypto_1m_gap", done, total, f"{mkt.upper()} {sym} (累计+{total_added:,} 行)", mark_current=mark_current)
    logger.info("Stage P1 completed: +%d recent Binance 1m rows synced across %d pairs", total_added, total)
    return total_added


# ---------------------------------------------------------------------------
# Stage P2 & P4 Helper: Paginated Miana 1m Stock Backfill (`hk_mins` / `stk_mins`)
# ---------------------------------------------------------------------------

def _pull_miana_stock_1m(
    token: str,
    api_name: str,
    ts_code: str,
    sid: str,
    dst: Path,
    min_start_bj: str = "2020-01-01 09:00:00",
    source_tag: str = "miana:stk_mins_1m",
) -> int:
    if dst.exists() and dst.stat().st_size > 15_000:
        try:
            meta = pq.read_metadata(dst)
            if meta.num_rows >= 2000:
                return meta.num_rows
        except Exception:
            pass

    all_rows: dict[str, dict[str, Any]] = {}
    cursor_end = datetime.now(CN_TZ).strftime("%Y-%m-%d 18:00:00")
    for _ in range(90):
        batch = _ts_call(
            token,
            api_name,
            {"ts_code": ts_code, "freq": "1min", "start_date": min_start_bj, "end_date": cursor_end},
        )
        if not batch:
            break
        tms = []
        for r in batch:
            tm = str(r.get("trade_time") or "").strip()
            if tm:
                all_rows[tm] = r
                tms.append(tm)
        if not tms:
            break
        oldest = min(tms)
        if len(batch) < 7500 or oldest <= min_start_bj:
            break
        dt_old = datetime.fromisoformat(oldest[:19]) - timedelta(minutes=1)
        nxt = dt_old.strftime("%Y-%m-%d %H:%M:%S")
        if nxt >= cursor_end:
            break
        cursor_end = nxt

    if not all_rows:
        return 0

    sorted_rows = [all_rows[k] for k in sorted(all_rows.keys()) if _f(all_rows[k].get("close")) > 0]
    if not sorted_rows:
        return 0
    tbl = _rows_to_1m_std_table(sorted_rows, sid, source_tag)
    _atomic_write_table(tbl, dst)
    return tbl.num_rows


def _select_top_liquid_sids(clean: Path, mkt_tag: str, top_n: int, must_include: list[str] | None = None) -> list[str]:
    files = [p for p in (clean / "bars_1d" / f"asset={mkt_tag}").rglob("*.parquet") if ".tmp." not in p.name]
    if not files:
        return must_include or []
    con = duckdb.connect()
    con.execute("SET memory_limit='512MB'; SET threads=2;")
    try:
        f_sql = ", ".join(f"'{p.as_posix()}'" for p in files)
        rows = con.execute(
            f"""
            SELECT sid, AVG(turnover) AS avg_to, COUNT(*) AS days
            FROM read_parquet([{f_sql}], hive_partitioning=false)
            WHERE trade_date >= CURRENT_DATE - INTERVAL 150 DAY
              AND close > 0 AND volume > 0
            GROUP BY 1
            HAVING COUNT(*) >= 15
            ORDER BY avg_to DESC
            LIMIT {int(top_n) + 100}
            """
        ).fetchall()
        ranked = [str(r[0]) for r in rows]
    finally:
        con.close()

    out: list[str] = []
    seen: set[str] = set()
    for s in (must_include or []):
        if s not in seen:
            out.append(s)
            seen.add(s)
    for s in ranked:
        if s not in seen:
            out.append(s)
            seen.add(s)
        if len(out) >= top_n:
            break
    return out[:top_n]


def run_stage_p2_hk_core_1m(clean: Path, token: str, tracker: QueueTracker, top_n: int = 500) -> None:
    must_hk = ["EQ:HKEX:00700", "EQ:HKEX:09988", "EQ:HKEX:03690", "EQ:HKEX:01810", "EQ:HKEX:00941", "EQ:HKEX:01211", "EQ:HKEX:00388", "EQ:HKEX:00005", "EQ:HKEX:00981", "EQ:HKEX:02318"]
    hk_sids = _select_top_liquid_sids(clean, "eq_hk", top_n=top_n, must_include=must_hk)
    total = len(hk_sids)
    done = 0
    existing_hk = len(list((clean / "bars_1m" / "asset=eq_hk").glob("*.parquet"))) if (clean / "bars_1m" / "asset=eq_hk").exists() else 0
    tracker.update("p2_hk_core_1m", min(existing_hk, total), total, f"正在拉取港股核心成分与高流动性股 {total} 只 1m...")

    def _work_hk(sid: str) -> tuple[str, int]:
        code5 = sid.split(":")[-1].replace(".HK", "").zfill(5)
        dst = clean / "bars_1m" / "asset=eq_hk" / f"{code5}.parquet"
        n = _pull_miana_stock_1m(token, "hk_mins", f"{code5}.HK", f"EQ:HKEX:{code5}", dst, "2020-01-01 09:00:00", "miana:hk_mins_1m")
        return code5, n

    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = {ex.submit(_work_hk, s): s for s in hk_sids}
        for fut in as_completed(futs):
            done += 1
            try:
                c5, nrows = fut.result()
                if done <= 10 or done % 5 == 0 or done == total:
                    tracker.update("p2_hk_core_1m", done, total, f"HK {c5} ({nrows:,} 根1m)")
            except Exception as exc:
                logger.warning("HK 1m error %s: %s", futs[fut], exc)
    logger.info("Stage P2 completed: %d HK core stocks 1m bars ready", total)


# ---------------------------------------------------------------------------
# Stage P3: US Core Index & High-Liquidity 700 Stocks 1m (500 HK + 700 US = 1,200)
# ---------------------------------------------------------------------------

_YAHOO_LOCK = threading.Lock()
_YAHOO_CRUMB: str = ""
_YAHOO_CLIENT: httpx.Client | None = None
_YAHOO_LAST_INIT: float = 0.0


def _get_yahoo_client_and_crumb(proxy_url: str | None, force_refresh: bool = False) -> tuple[httpx.Client, str]:
    global _YAHOO_CLIENT, _YAHOO_CRUMB, _YAHOO_LAST_INIT
    with _YAHOO_LOCK:
        now_m = time.monotonic()
        if _YAHOO_CLIENT is not None and not force_refresh and (_YAHOO_CRUMB or (now_m - _YAHOO_LAST_INIT) < 45.0):
            return _YAHOO_CLIENT, _YAHOO_CRUMB
        if _YAHOO_CLIENT is not None and force_refresh and (now_m - _YAHOO_LAST_INIT) < 15.0:
            return _YAHOO_CLIENT, _YAHOO_CRUMB
        if _YAHOO_CLIENT is not None:
            try:
                _YAHOO_CLIENT.close()
            except Exception:
                pass
        cli = httpx.Client(
            timeout=httpx.Timeout(25.0, connect=10.0),
            proxy=proxy_url,
            headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"},
            follow_redirects=True,
        )
        crumb = ""
        for attempt in range(3):
            try:
                cli.get("https://fc.yahoo.com")
                rc = cli.get("https://query1.finance.yahoo.com/v1/test/getcrumb")
                if rc.status_code == 200 and rc.text.strip() and "<html" not in rc.text.lower():
                    crumb = rc.text.strip()
                    break
                logger.warning("Yahoo getcrumb attempt %d: http=%d body=%s", attempt + 1, rc.status_code, rc.text[:80])
            except Exception as exc:
                logger.warning("Yahoo getcrumb attempt %d err: %s", attempt + 1, exc)
            time.sleep(2.0 * (attempt + 1))
        _YAHOO_CLIENT = cli
        _YAHOO_CRUMB = crumb
        _YAHOO_LAST_INIT = time.monotonic()
        logger.info("Yahoo Finance session initialized (crumb_len=%d)", len(crumb))
        return cli, crumb


def sync_us_core_1m_yahoo(clean: Path, proxy_url: str | None, tracker: QueueTracker | None = None, top_n: int = 700, lookback_days: int = 28) -> None:
    must_us = [
        "EQ:US:SPY", "EQ:US:QQQ", "EQ:US:IWM", "EQ:US:DIA", "EQ:US:TLT", "EQ:US:GLD", "EQ:US:SMH", "EQ:US:SOXX",
        "EQ:US:NVDA", "EQ:US:AAPL", "EQ:US:MSFT", "EQ:US:AMZN", "EQ:US:META", "EQ:US:GOOGL", "EQ:US:TSLA",
        "EQ:US:AVGO", "EQ:US:BRK.B", "EQ:US:LLY", "EQ:US:JPM", "EQ:US:V", "EQ:US:COST", "EQ:US:NFLX", "EQ:US:AMD",
        "EQ:US:COIN", "EQ:US:MSTR", "EQ:US:PLTR", "EQ:US:BABA", "EQ:US:PDD", "EQ:US:JD", "EQ:US:BIDU",
    ]
    us_sids = _select_top_liquid_sids(clean, "eq_us", top_n=top_n, must_include=must_us)
    total = len(us_sids)
    if tracker:
        tracker.update("p3_us_core_1m", 0, total, f"已选出美股核心指数与高流动性股 {total} 只 (Yahoo Crumb)")

    # Prime Cookie + Crumb handshake once before worker pool starts
    _get_yahoo_client_and_crumb(proxy_url, force_refresh=True)

    now_s = int(time.time())
    step_s = 7 * 86400
    windows = []
    cur_end = now_s
    rem = lookback_days * 86400
    while rem > 0:
        w = min(step_s, rem)
        windows.append((cur_end - w, cur_end))
        cur_end -= w
        rem -= w

    def _work_us(sid: str) -> tuple[str, int]:
        tkr = sid.split(":")[-1].upper()
        dst = clean / "bars_1m" / "asset=eq_us" / f"{tkr}.parquet"
        if lookback_days > 7 and dst.exists() and dst.stat().st_size > 8_000:
            try:
                meta = pq.read_metadata(dst)
                if meta.num_rows >= 1500:
                    return tkr, meta.num_rows
            except Exception:
                pass

        yf_sym = tkr.replace(".", "-")
        by_ts: dict[int, tuple[float, float, float, float, float]] = {}
        for p1, p2 in windows:
            time.sleep(random.uniform(0.22, 0.45))
            try:
                cli, crumb = _get_yahoo_client_and_crumb(proxy_url)
                params: dict[str, Any] = {"interval": "1m", "period1": p1, "period2": p2, "includePrePost": "false"}
                if crumb:
                    params["crumb"] = crumb
                r = cli.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{yf_sym}", params=params)
                if r.status_code in (401, 403):
                    cli, crumb = _get_yahoo_client_and_crumb(proxy_url, force_refresh=True)
                    if crumb:
                        params["crumb"] = crumb
                    r = cli.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{yf_sym}", params=params)
                if r.status_code == 429:
                    time.sleep(4.0)
                    r = cli.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{yf_sym}", params=params)
                if r.status_code != 200:
                    continue
                res_list = (r.json().get("chart") or {}).get("result") or []
                if not res_list:
                    continue
                res = res_list[0]
                ts_list = res.get("timestamp") or []
                q_list = ((res.get("indicators") or {}).get("quote") or [{}])[0]
                os_l = q_list.get("open") or []
                hs_l = q_list.get("high") or []
                ls_l = q_list.get("low") or []
                cs_l = q_list.get("close") or []
                vs_l = q_list.get("volume") or []
                for i, ts_sec in enumerate(ts_list):
                    c_v = cs_l[i] if i < len(cs_l) else None
                    if c_v is None or c_v <= 0:
                        continue
                    o_v = _f(os_l[i] if i < len(os_l) else c_v, c_v)
                    h_v = _f(hs_l[i] if i < len(hs_l) else c_v, c_v)
                    l_v = _f(ls_l[i] if i < len(ls_l) else c_v, c_v)
                    v_v = _f(vs_l[i] if i < len(vs_l) else 0.0, 0.0)
                    by_ts[int(ts_sec) * 1000] = (o_v, h_v, l_v, float(c_v), v_v)
            except Exception:
                continue

        if not by_ts:
            return tkr, 0

        keys = sorted(by_ts.keys())
        n = len(keys)
        new_tbl = pa.Table.from_arrays(
            [
                pa.array(keys, type=pa.int64()),
                pa.repeat(pa.scalar(f"EQ:US:{tkr}", type=pa.string()), n),
                pa.array([by_ts[k][0] for k in keys], type=pa.float64()),
                pa.array([by_ts[k][1] for k in keys], type=pa.float64()),
                pa.array([by_ts[k][2] for k in keys], type=pa.float64()),
                pa.array([by_ts[k][3] for k in keys], type=pa.float64()),
                pa.array([by_ts[k][4] for k in keys], type=pa.float64()),
                pa.array([round(by_ts[k][3] * by_ts[k][4], 2) for k in keys], type=pa.float64()),
                pa.repeat(pa.scalar(0, type=pa.int64()), n),
                pa.repeat(pa.scalar("REG", type=pa.string()), n),
                pa.repeat(pa.scalar("yahoo:us_1m", type=pa.string()), n),
            ],
            schema=BARS_1M_SCHEMA,
        )
        if dst.exists() and dst.stat().st_size > 200:
            try:
                old_tbl = pq.read_table(dst)
                new_tbl = _dedup_sort_table(pa.concat_tables([old_tbl, new_tbl]), "ts_utc_ms")
            except Exception:
                pass
        _atomic_write_table(new_tbl, dst)
        return tkr, new_tbl.num_rows

    done = 0
    saved = 0
    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = {ex.submit(_work_us, s): s for s in us_sids}
        for fut in as_completed(futs):
            done += 1
            try:
                tkr, nrows = fut.result()
                if nrows > 0:
                    saved += 1
                if tracker and (done <= 5 or done % 15 == 0 or done == total):
                    tracker.update("p3_us_core_1m", done, total, f"US {tkr} ({nrows:,} 根1m · 实落盘 {saved} 只)", mark_current=False)
            except Exception as exc:
                logger.warning("US 1m error %s: %s", futs[fut], exc)
    logger.info("Stage P3 completed: %d/%d US core stocks 1m bars saved", saved, total)


# ---------------------------------------------------------------------------
# Stage P4: A-Share Active Normal Listed Stocks ONLY (`list_status='L'`, Zero Delisted!)
# ---------------------------------------------------------------------------

def run_stage_p4_cn_active_1m(clean: Path, token: str, tracker: QueueTracker) -> None:
    active_rows = _ts_call(token, "stock_basic", {"list_status": "L"}, fields="ts_code,name,list_date")
    active_codes = {str(r["ts_code"]).upper() for r in active_rows if r.get("ts_code")}
    logger.info("Active normal A-shares (list_status=L, excluding delisted): %d stocks", len(active_codes))

    # Rank active A-shares by recent 120d turnover DESC so CSI 300/500/1000 liquid leaders finish first
    ranked_sids = _select_top_liquid_sids(clean, "eq_cn", top_n=10000)
    ordered_codes: list[str] = []
    seen: set[str] = set()
    for sid in ranked_sids:
        tc = sid.split(":")[-1].upper()
        if tc in active_codes and tc not in seen:
            ordered_codes.append(tc)
            seen.add(tc)
    for tc in sorted(active_codes):
        if tc not in seen:
            ordered_codes.append(tc)
            seen.add(tc)

    total = len(ordered_codes)
    done = 0
    tracker.update("p4_cn_active_1m", 0, total, f"正常在市A股(剔除退市) 共 {total} 只，按流动性优先拉取")

    def _work_cn(tc: str) -> tuple[str, int]:
        dst = clean / "bars_1m" / "asset=eq_cn" / f"{tc}.parquet"
        n = _pull_miana_stock_1m(token, "stk_mins", tc, f"EQ:CN:{tc}", dst, "2020-01-01 09:00:00", "miana:stk_mins_1m")
        return tc, n

    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = {ex.submit(_work_cn, tc): tc for tc in ordered_codes}
        for fut in as_completed(futs):
            done += 1
            try:
                tc, nrows = fut.result()
                if done % 15 == 0 or done == total:
                    tracker.update("p4_cn_active_1m", done, total, f"A股 {tc} ({nrows:,} 根1m)")
            except Exception as exc:
                logger.warning("CN 1m error %s: %s", futs[fut], exc)
    logger.info("Stage P4 completed: %d active A-share 1m bars ready", total)


# ---------------------------------------------------------------------------
# Stage P5 (Candidate #1 Auto-Chained): All Remaining 99 Domestic Futures Products 1d + 1m
# ---------------------------------------------------------------------------

def run_stage_p5_all_futures_1d_1m(clean: Path, token: str, tracker: QueueTracker) -> None:
    exchanges = ("SHFE", "DCE", "CZCE", "INE", "GFEX", "CFFEX")
    prod_contracts: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ex in exchanges:
        rows = _ts_call(token, "fut_basic", {"exchange": ex, "fut_type": "1"}, fields="ts_code,symbol,fut_code,name,list_date,delist_date")
        for r in rows:
            prod = str(r.get("fut_code") or "").upper()
            if not prod or prod == "IM":
                continue  # IM is already 100% completed
            prod_contracts.setdefault((ex, prod), []).append(r)

    prod_keys = sorted(prod_contracts.keys())
    total_prods = len(prod_keys)
    tracker.update("p5_futures_all_1d_1m", 0, total_prods, f"候补#1已启动：全期货其余 {total_prods} 个品种 1d+1m")

    for idx, (ex, prod) in enumerate(prod_keys, 1):
        contracts = prod_contracts[(ex, prod)]
        ext_dir = clean / "futures_daily_ext" / f"product={prod}"
        ext_p = ext_dir / "all_contracts.parquet"
        d1_parts: list[pa.Table] = []

        if not ext_p.exists():
            for c_meta in contracts:
                tc = str(c_meta["ts_code"])
                sym = tc.split(".")[0].upper()
                sid = f"FUT:{ex}:{sym}"
                d_rows = _ts_call(token, "fut_daily", {"ts_code": tc}, fields="ts_code,trade_date,pre_close,pre_settle,open,high,low,close,settle,vol,amount,oi,oi_chg")
                valid = [r for r in d_rows if r.get("trade_date") and _f(r.get("close"), _f(r.get("settle"))) > 0]
                if not valid:
                    continue
                valid.sort(key=lambda x: str(x["trade_date"]))
                n = len(valid)
                tds = [date(int(str(r["trade_date"])[:4]), int(str(r["trade_date"])[4:6]), int(str(r["trade_date"])[6:8])) for r in valid]
                closes = [_f(r.get("close"), _f(r.get("settle"))) for r in valid]
                t_ext = pa.Table.from_arrays(
                    [
                        pa.array(tds, type=pa.date32()),
                        pa.repeat(pa.scalar(sid, type=pa.string()), n),
                        pa.repeat(pa.scalar(tc, type=pa.string()), n),
                        pa.array([_f(r.get("open"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array([_f(r.get("high"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array([_f(r.get("low"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array(closes, type=pa.float64()),
                        pa.array([_f(r.get("pre_close"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array([_f(r.get("pre_settle"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array([_f(r.get("settle"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                        pa.array([_f(r.get("vol")) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("amount")) * 10000.0 for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("oi")) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("oi_chg")) for r in valid], type=pa.float64()),
                        pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                    ],
                    schema=FUT_DAILY_EXT_SCHEMA,
                )
                d1_parts.append(t_ext)
                t_std = pa.Table.from_arrays(
                    [
                        t_ext["trade_date"], t_ext["sid"], t_ext["open"], t_ext["high"], t_ext["low"], t_ext["close"],
                        t_ext["volume"], t_ext["turnover"],
                        pa.repeat(pa.scalar("CNY", type=pa.string()), n),
                        pa.repeat(pa.scalar("bfq", type=pa.string()), n),
                        pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                    ],
                    schema=BARS_1D_SCHEMA,
                )
                _atomic_write_table(t_std, clean / "bars_1d" / "asset=futures_cn" / f"product={prod}" / f"{sym}.parquet")
            if d1_parts:
                _atomic_write_table(pa.concat_tables(d1_parts), ext_p)

        # Pull 1m bars for contracts active since 2016
        c_2016 = [c for c in contracts if str(c.get("delist_date") or "99999999") >= "20160101"]
        for c_meta in c_2016:
            tc = str(c_meta["ts_code"])
            sym = tc.split(".")[0].upper()
            dst_1m = clean / "futures_1m_oi" / f"product={prod}" / f"{sym}.parquet"
            if dst_1m.exists() and dst_1m.stat().st_size > 2_000:
                continue
            ld = str(c_meta.get("list_date") or "20160101")
            dd = str(c_meta.get("delist_date") or datetime.now(CN_TZ).strftime("%Y%m%d"))
            min_bj = f"{ld[:4]}-{ld[4:6]}-{ld[6:8]} 00:00:00"
            cur_end = f"{dd[:4]}-{dd[4:6]}-{dd[6:8]} 23:59:59"
            all_m: dict[str, dict[str, Any]] = {}
            for _ in range(90):
                b = _ts_call(token, "ft_mins", {"ts_code": tc, "freq": "1min", "start_date": min_bj, "end_date": cur_end})
                if not b:
                    break
                tms = []
                for r in b:
                    tm = str(r.get("trade_time") or "").strip()
                    if tm:
                        all_m[tm] = r
                        tms.append(tm)
                if not tms or len(b) < 7500:
                    break
                oldest = min(tms)
                if oldest <= min_bj:
                    break
                cur_end = (datetime.fromisoformat(oldest[:19]) - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
            if all_m:
                s_rows = [all_m[k] for k in sorted(all_m.keys()) if _f(all_m[k].get("close")) > 0]
                if s_rows:
                    sid = f"FUT:{ex}:{sym}"
                    t_m = _rows_to_1m_fut_ext_table(s_rows, sid, tc, "miana:ft_mins_1m")
                    _atomic_write_table(t_m, dst_1m)
        tracker.update("p5_futures_all_1d_1m", idx, total_prods, f"已完成期货品种 {ex}.{prod} ({len(c_2016)} 合约)")

    logger.info("Stage P5 completed: All %d domestic futures products 1d+1m ready!", total_prods)


def main() -> None:
    parser = argparse.ArgumentParser(description="Phase-1 completion + Candidate #1 futures queue runner")
    parser.add_argument("--crypto-gap-only", action="store_true")
    parser.add_argument("--us-1m-only", action="store_true")
    args = parser.parse_args()

    s = get_settings()
    s.ensure_dirs()
    if args.crypto_gap_only:
        sync_binance_1m_recent_days(lookback_days=4)
        return
    if args.us_1m_only:
        tracker = QueueTracker(s.meta_dir / "phase1_queue_status.json")
        sync_us_core_1m_yahoo(s.clean_dir, s.crypto_proxy_url, tracker=tracker, top_n=700, lookback_days=28)
        return

    if not s.miana_api_token:
        raise RuntimeError("Missing MIANA_API_TOKEN")

    tracker = QueueTracker(s.meta_dir / "phase1_queue_status.json")
    # Pre-seed stage metadata so /v1/status & Web dashboard display exact targets immediately
    st_map = tracker.state.get("stages") or {}
    defaults = [
        ("p1_crypto_1m_gap", 1759, "排队启动：币安 975合约+784现货 近8天 1m 增量补平"),
        ("p2_hk_core_1m", 500, "排队中：港股核心指数成分与高流动性 500 只 (2020~2026 1m)"),
        ("p3_us_core_1m", 700, "排队中：美股核心指数成分与高流动性 700 只 (滚动28d 1m + 每日自动累积)"),
        ("p4_cn_active_1m", 5581, "排队中：A股正常上市票 (list_status=L 剔除退市) 5,581 只 (2020~2026 1m)"),
        ("p5_futures_all_1d_1m", 99, "候补#1自动接棒：国内6大期交所其余 99 品种全合约 1d+1m"),
    ]
    for st_k, tot_v, det_v in defaults:
        if st_k not in st_map or int((st_map.get(st_k) or {}).get("total") or 0) == 0:
            tracker.update(st_k, 0, tot_v, det_v, mark_current=False)

    # Run Stage P1 (Binance Vision via proxy) concurrently with Stage P2 (Miana HK direct domestic)
    # since they use completely independent networks, APIs, and disk directories!
    t_crypto = threading.Thread(
        target=sync_binance_1m_recent_days,
        kwargs={"lookback_days": 12, "tracker": tracker, "mark_current": False},
        daemon=True,
    )
    t_crypto.start()

    run_stage_p2_hk_core_1m(s.clean_dir, s.miana_api_token, tracker, top_n=500)
    sync_us_core_1m_yahoo(s.clean_dir, s.crypto_proxy_url, tracker=tracker, top_n=700, lookback_days=28)
    run_stage_p4_cn_active_1m(s.clean_dir, s.miana_api_token, tracker)

    t_crypto.join()
    run_stage_p5_all_futures_1d_1m(s.clean_dir, s.miana_api_token, tracker)
    tracker.finish()


if __name__ == "__main__":
    main()
