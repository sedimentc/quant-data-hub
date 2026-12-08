"""Multi-Exchange Perpetual Open Interest (OI), Price & Funding Persistent Collector.

Dual-track persistence architecture tailored for 8GB NAS (UGREEN DXP4800 Plus):
1. High-Frequency 1m Track (`granularity=1m`):
   Every 60s captures ALL exchanges' live OI (coin & USD), implied price (oi_usd / oi_coin),
   last/mark/index/spot prices, perp-spot basis (bps), and funding rates for High-Freq Watch coins
   (e.g. EVAA + starred anomaly coins). Stored in memory ring buffer + Parquet chunks.
2. Full-Market 5m Snapshot Track (`granularity=5m`):
   Every 5 minutes captures ALL 600+ perpetual contracts across Binance, OKX, Bybit, Bitget,
   KuCoin, Gate, MEXC, Hyperliquid, Deribit, dYdX into buffer chunks.
3. 4-Hour Rolling 8h-History Backfill Track (`4h backfill -> 8h continuous 5m curve`):
   Every 4 hours (and on-demand per coin) pulls the last 8 hours of native 5-minute OI history
   from exchanges that expose historical OI endpoints (Binance, OKX, Bybit, Gate) and merges +
   compacts all buffer chunks into clean ZSTD daily Parquet files under:
     /data/hot/lake/clean/multi_oi/granularity=5m/date=YYYY-MM-DD.parquet
     /data/hot/lake/clean/multi_oi/granularity=1m/symbol={SYM}/date=YYYY-MM-DD.parquet
   Exchanges without native 5m OI history (KuCoin, Bitget, MEXC, HL) are seamlessly covered by
   Tracks 1 & 2.
"""

from __future__ import annotations

import argparse
import bisect
import gc
import json
import logging
import math
import os
import re
import threading
import time
import uuid
from collections import OrderedDict, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.schemas import MULTI_EXCHANGE_OI_SCHEMA
from quant_hub.storage import upsert_parquet_partition, write_parquet_atomic

logger = logging.getLogger("oi_collector")

OI_VENUES = (
    "binance", "okx", "bybit", "bitget", "kucoin", "gate", "mexc",
    "bingx", "htx", "aster", "hyperliquid", "deribit", "dydx",
)
HIST_OI_VENUES = ("binance", "okx", "bybit", "gate", "htx")
CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_LOCK = threading.Lock()
_PARQUET_WRITE_LOCK = threading.Lock()
_DUCKDB_READ_SEM = threading.BoundedSemaphore(2)
_RING_WARM_LOCK = threading.Lock()
_HIST_CACHE_LOCK = threading.Lock()
_STATUS_CACHE_LOCK = threading.Lock()
_DAEMON_STARTED = False

# In-memory ring buffers for zero-latency 1m curves & 15m/1h/4h OI delta calculations
# _MEM_1M[sym] -> deque of (ts_utc_ms, total_oi_coin, total_oi_usd, fair_price, max_basis_bps, venue_map)
_MEM_1M: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=480))  # 8h @ 1m
# Per-venue OI snapshots keyed by symbol for apples-to-apples 15m/1h/4h OI delta calculation (7h @ 5m = 84 pts)
_MEM_5M_TOTALS: dict[str, deque[tuple[int, dict[str, float]]]] = defaultdict(lambda: deque(maxlen=84))
_RING_WARMED = False

_LAST_1M_TS = 0
_LAST_5M_TS = 0
_LAST_4H_BACKFILL_TS = 0
_LAST_COMPACT_TS = 0
_COMPACT_FAIL_UNTIL: dict[str, float] = {}
_BACKFILL_RUNNING = False
_ON_DEMAND_BACKFILLED: dict[str, float] = {}
_DEEP_HIST_CACHE: OrderedDict[tuple[str, str], tuple[float, float, list[dict[str, Any]]]] = OrderedDict()
_SPOT_HIST_CACHE: OrderedDict[tuple[str, str], tuple[float, float, int, dict[int, float]]] = OrderedDict()
_RECENT_OI_CHG_CACHE: tuple[float, dict[str, dict[str, float | None]]] = (0.0, {})
_STORAGE_STATUS_CACHE: tuple[float, dict[str, Any]] = (0.0, {})


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def _make_client(proxy_url: str | None, timeout: float = 8.0) -> httpx.Client:
    kwargs: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": True,
        "headers": {"User-Agent": CHROME_UA, "Accept": "application/json"},
    }
    if proxy_url:
        kwargs["proxy"] = proxy_url
    return httpx.Client(**kwargs)


def _high_freq_file() -> Path:
    return get_settings().meta_dir / "oi_high_freq_watch.json"


def _status_file() -> Path:
    return get_settings().meta_dir / "oi_collector_status.json"


_HF_FILE_LOCK = threading.Lock()
_LAST_GOOD_HF: list[str] | None = None
_CUTOVER_LOCK = threading.Lock()
_SINGLE_SIDED_CUTOVER_MS: int | None = None


def _norm_sym(sym: str, max_len: int = 24) -> str:
    """Unicode-safe symbol normalizer preserving ASCII & CJK tickers (e.g. 币安人生, EVAA, AIGENSYN)."""
    raw = str(sym or "").strip().upper()
    if not raw:
        return ""
    return "".join(ch for ch in raw if ch.isalnum())[:max_len]


def _cutover_file() -> Path:
    return get_settings().meta_dir / "oi_single_sided_cutover.json"


def get_single_sided_cutover_ms() -> int:
    """Return persistent cutover timestamp (ms) when Bybit/Gate switched from double-sided to single-sided OI (P0-1)."""
    global _SINGLE_SIDED_CUTOVER_MS
    if _SINGLE_SIDED_CUTOVER_MS is not None:
        return _SINGLE_SIDED_CUTOVER_MS
    with _CUTOVER_LOCK:
        if _SINGLE_SIDED_CUTOVER_MS is not None:
            return _SINGLE_SIDED_CUTOVER_MS
        env_v = os.environ.get("OI_SINGLE_SIDED_CUTOVER_MS", "").strip()
        if env_v.isdigit():
            _SINGLE_SIDED_CUTOVER_MS = int(env_v)
            return _SINGLE_SIDED_CUTOVER_MS
        p = _cutover_file()
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                ts_v = int(data.get("cutover_ts_ms") or 0)
                if ts_v > 0:
                    _SINGLE_SIDED_CUTOVER_MS = ts_v
                    return ts_v
            except Exception:
                pass
        now_ms = int(time.time() * 1000)
        try:
            _atomic_write_json_file(
                p,
                {
                    "cutover_ts_ms": now_ms,
                    "cutover_utc": datetime.now(timezone.utc).isoformat(),
                    "venues_halved_before_v2": ["bybit", "gate"],
                    "note": "Rows from bybit/gate without _v2 source suffix are halved (x0.5) on read for seamless single-sided continuity.",
                },
            )
        except Exception:
            pass
        _SINGLE_SIDED_CUTOVER_MS = now_ms
        return now_ms


# DuckDB expression normalizing pre-v2 double-sided Bybit/Gate Parquet rows on read without rewriting old files (P0-1)
_OI_SIDE_FACTOR_SQL = (
    "CASE WHEN exchange IN ('bybit', 'gate') "
    "AND NOT ends_with(COALESCE(source, ''), '_v2') "
    "THEN 0.5 ELSE 1.0 END"
)


def _atomic_write_json_file(path: Path, data: Any) -> None:
    import tempfile

    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def get_high_freq_syms() -> list[str]:
    global _LAST_GOOD_HF
    p = _high_freq_file()
    with _HF_FILE_LOCK:
        if not p.exists():
            return ["EVAA"]
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(data, list):
                res = [_norm_sym(x) for x in data if _norm_sym(x)]
                _LAST_GOOD_HF = list(res)
                return res
        except Exception as exc:
            logger.warning("Failed to parse %s: %s", p.name, exc)
        if _LAST_GOOD_HF is not None:
            return list(_LAST_GOOD_HF)
        return []


def _save_high_freq_syms_locked(syms: list[str]) -> list[str]:
    global _LAST_GOOD_HF
    seen: set[str] = set()
    clean: list[str] = []
    for x in syms:
        s = _norm_sym(x)
        if s and s not in seen:
            seen.add(s)
            clean.append(s)
            if len(clean) >= 40:
                break
    _atomic_write_json_file(_high_freq_file(), clean)
    _LAST_GOOD_HF = list(clean)
    try:
        from quant_hub.api.live_radar import set_high_freq_oi_syms
        set_high_freq_oi_syms(set(clean))
    except Exception:
        pass
    return clean


def save_high_freq_syms(syms: list[str]) -> list[str]:
    with _HF_FILE_LOCK:
        return _save_high_freq_syms_locked(syms)


def update_high_freq_syms(action: str, sym: str = "", syms: list[str] | None = None) -> list[str]:
    global _LAST_GOOD_HF
    with _HF_FILE_LOCK:
        p = _high_freq_file()
        if p.exists():
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if not isinstance(raw, list):
                    raise ValueError("not a list")
                cur = [_norm_sym(x) for x in raw if _norm_sym(x)]
                _LAST_GOOD_HF = list(cur)
            except Exception as exc:
                if _LAST_GOOD_HF is not None and action == "set" and syms is not None:
                    cur = list(_LAST_GOOD_HF)
                else:
                    raise RuntimeError(f"高频池配置文件损坏，拒绝覆盖保存: {type(exc).__name__}") from exc
        else:
            cur = ["EVAA"]
        if action == "set" and syms is not None:
            return _save_high_freq_syms_locked(syms)
        s = _norm_sym(sym)
        if not s:
            return cur
        if action == "remove":
            cur = [x for x in cur if x != s]
        elif action == "toggle":
            if s in cur:
                cur = [x for x in cur if x != s]
            else:
                cur.insert(0, s)
        elif action == "add":
            if s not in cur:
                cur.insert(0, s)
        return _save_high_freq_syms_locked(cur)


def _rows_to_table(rows: list[dict[str, Any]]) -> pa.Table:
    if not rows:
        return pa.Table.from_pylist([], schema=MULTI_EXCHANGE_OI_SCHEMA)
    return pa.Table.from_pylist(rows, schema=MULTI_EXCHANGE_OI_SCHEMA)


def _snapshot_rows_from_state(
    state: dict[str, Any],
    source_tag: str,
    target_syms: set[str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Convert live multi-exchange state into canonical MULTI_EXCHANGE_OI_SCHEMA rows."""
    ts_ms = int(state.get("ts_utc_ms") or int(time.time() * 1000))
    # Align 5m snapshots to minute boundary for cleaner grouping
    if source_tag == "live_5m":
        ts_ms = (ts_ms // 60_000) * 60_000
    all_perp = state.get("perp") or {}
    all_spot = state.get("spot") or {}

    rows: list[dict[str, Any]] = []
    sym_summaries: dict[str, dict[str, Any]] = {}

    from quant_hub.api.live_radar import filter_consistent_perp_venues
    from quant_hub.api.oi_monitor import get_dw_bulk_snapshot, is_gate_synthetic_spot, is_non_crypto_rwa

    dw_bulk_snap = get_dw_bulk_snapshot()

    def _dw_venue_open_flag(dw_map: dict[str, list[dict[str, Any]]], vid: str) -> bool | None:
        rlist = dw_map.get(vid) or []
        if not rlist:
            return None
        return any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist)

    syms = sorted(target_syms) if target_syms is not None else sorted(all_perp.keys())
    for sym in syms:
        raw_pmap = all_perp.get(sym) or {}
        if not raw_pmap:
            continue
        pmap, _ = filter_consistent_perp_venues(raw_pmap, OI_VENUES)
        if not pmap:
            continue
        smap = all_spot.get(sym) or {}
        est_pxs = [_f(q.get("last")) for q in pmap.values() if _f(q.get("last")) > 0]
        est_med = sorted(est_pxs)[len(est_pxs) // 2] if est_pxs else 0.0
        gate_synth = is_gate_synthetic_spot(sym)
        sym_is_rwa = is_non_crypto_rwa(sym)
        dw_sym_map = dw_bulk_snap.get(sym) or {}
        # M1: Reference spot consensus across transferable CEX spot venues (exclude closed-DW island spots & Gate vouchers)
        spot_prices = [
            _f(sq.get("last"))
            for sv, sq in smap.items()
            if _f(sq.get("last")) > 0
            and _f(sq.get("vol24hU")) >= 1_000
            and str(sq.get("quoteQuality") or "ok") == "ok"
            and not (sv == "gate" and gate_synth)
            and not (sym_is_rwa and sv == "gate")
            and (_dw_venue_open_flag(dw_sym_map, sv) is not False)
            and (est_med <= 0 or 0.04 <= (_f(sq.get("last")) / est_med) <= 25.0)
        ]
        spot_prices_sorted = sorted(spot_prices)
        ref_spot = spot_prices_sorted[len(spot_prices_sorted) // 2] if spot_prices_sorted else 0.0

        tot_oi_coin = 0.0
        tot_oi_usd = 0.0
        vwap_num, vwap_den = 0.0, 0.0
        max_basis = float("-inf")
        venue_snap: dict[str, dict[str, Any]] = {}

        for vid in OI_VENUES:
            q = pmap.get(vid)
            if not q:
                continue
            last_px = _f(q.get("last"))
            if last_px <= 0:
                continue
            # M6: Never persist stale/missing polling or failed-batch OI as 0; only explicit oiStatus=='ok' accepts 0
            raw_oi_st = str(q.get("oiStatus") or "").strip().lower()
            if raw_oi_st in ("stale", "missing"):
                continue
            mark_px = _f(q.get("markPx"))
            idx_px = _f(q.get("indexPx"))
            oi_u = _f(q.get("oiU"))
            oi_c = _f(q.get("oiCoin"))
            if raw_oi_st != "ok" and oi_u <= 0.0 and oi_c <= 0.0:
                continue
            oi_status = "ok"
            if oi_c <= 0 and oi_u > 0:
                oi_c = oi_u / (mark_px if mark_px > 0 else last_px)
            if oi_u <= 0 and oi_c > 0:
                oi_u = oi_c * (mark_px if mark_px > 0 else last_px)
            implied_px = (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else last_px
            same_spot_raw = _f((smap.get(vid) or {}).get("last"))
            if vid == "gate" and (gate_synth or sym_is_rwa):
                same_spot_raw = 0.0
            if _dw_venue_open_flag(dw_sym_map, vid) is False:
                same_spot_raw = 0.0
            same_spot = same_spot_raw if (same_spot_raw > 0 and (est_med <= 0 or 0.04 <= (same_spot_raw / est_med) <= 25.0)) else 0.0
            sp_ref = same_spot if same_spot > 0 else ref_spot
            basis_bps = ((last_px - sp_ref) / sp_ref * 10000.0) if sp_ref > 0 else None
            if basis_bps is not None and math.isfinite(basis_bps):
                max_basis = max(max_basis, basis_bps)
            raw_fp = q.get("fundingPct")
            try:
                fp_val = float(raw_fp) if raw_fp is not None else None
                if fp_val is not None and not math.isfinite(fp_val):
                    fp_val = None
            except Exception:
                fp_val = None
            fr = (fp_val / 100.0) if fp_val is not None else None
            f_int = _f(q.get("fundingIntervalH"))
            vol_u = _f(q.get("vol24hU"))

            tot_oi_coin += oi_c
            tot_oi_usd += oi_u
            w = max(vol_u, 1.0)
            vwap_num += last_px * w
            vwap_den += w
            venue_snap[vid] = {
                "oi_coin": oi_c,
                "oi_usd": oi_u,
                "oi_status": oi_status,
                "last": last_px,
                "spot": sp_ref,
                "basis_bps": basis_bps if (basis_bps is not None and math.isfinite(basis_bps)) else 0.0,
                "funding_pct": fp_val,
            }

            rows.append(
                {
                    "ts_utc_ms": ts_ms,
                    "exchange": vid,
                    "symbol": sym,
                    "contract_code": str(q.get("code") or ""),
                    "oi_coin": oi_c,
                    "oi_usd": oi_u,
                    "implied_price": implied_px,
                    "last_price": last_px,
                    "mark_price": mark_px or None,
                    "index_price": idx_px or None,
                    "spot_price": sp_ref,
                    "basis_bps": basis_bps,
                    "funding_rate": fr,
                    "funding_interval_h": f_int or None,
                    "vol_24h_usd": vol_u,
                    "source": (source_tag + "_nas_v2") if q.get("quoteSource") == "nas_radar" else (source_tag + "_v2"),
                }
            )

        if tot_oi_usd > 0 or venue_snap:
            fair_p = (vwap_num / vwap_den) if vwap_den > 0 else 0.0
            primary_b = ((est_med - ref_spot) / ref_spot * 10000.0) if (est_med > 0 and ref_spot > 0) else (max_basis if max_basis > float("-inf") else 0.0)
            sym_summaries[sym] = {
                "ts_utc_ms": ts_ms,
                "total_oi_coin": tot_oi_coin,
                "total_oi_usd": tot_oi_usd,
                "fair_price": fair_p,
                "max_basis_bps": round(primary_b, 1) if math.isfinite(primary_b) else 0.0,
                "venues": venue_snap,
                "coverage": frozenset(vid for vid, quote in venue_snap.items() if quote.get("oi_status") == "ok"),
            }

    return rows, sym_summaries


def capture_live_1m_once() -> int:
    """Capture 1-minute high-frequency OI snapshot for all High-Freq Watch coins."""
    global _LAST_1M_TS
    from quant_hub.api.live_radar import get_full_live_state

    hf_syms = set(get_high_freq_syms())
    if not hf_syms:
        with _LOCK:
            for k in list(_MEM_1M.keys()):
                del _MEM_1M[k]
        return 0
    state = get_full_live_state(touch_viewer=False)
    now_ms = int(state.get("ts_utc_ms") or int(time.time() * 1000))
    if _LAST_1M_TS > 0 and (now_ms - _LAST_1M_TS) < 50_000:
        return 0
    rows, summaries = _snapshot_rows_from_state(state, source_tag="live_1m", target_syms=hf_syms)
    if not rows:
        return 0

    day_str = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
    s = get_settings()

    # Update in-memory ring buffer immediately (monotonic timestamp guard + prune removed HF coins)
    with _LOCK:
        _LAST_1M_TS = now_ms
        for k in list(_MEM_1M.keys()):
            if k not in hf_syms:
                del _MEM_1M[k]
        for sym, summ in summaries.items():
            dq = _MEM_1M[sym]
            if not dq or int(summ.get("ts_utc_ms") or 0) > int(dq[-1].get("ts_utc_ms") or 0):
                dq.append(summ)

    # Write per-symbol buffer chunk (tiny ~3 KB atomic write)
    by_sym: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_sym[r["symbol"]].append(r)

    for sym, srows in by_sym.items():
        buf_dir = s.buffer_dir / "multi_oi" / "1m" / f"symbol={sym}" / f"date={day_str}"
        chunk_path = buf_dir / f"chunk_{now_ms}.parquet"
        write_parquet_atomic(_rows_to_table(srows), chunk_path)

    return len(rows)


def capture_live_5m_once() -> int:
    """Capture 5-minute full-market OI snapshot across ALL exchanges and ALL coins."""
    global _LAST_5M_TS
    from quant_hub.api.live_radar import get_full_live_state

    state = get_full_live_state(touch_viewer=False)
    now_ms = int(state.get("ts_utc_ms") or int(time.time() * 1000))
    if _LAST_5M_TS > 0 and (now_ms - _LAST_5M_TS) < 240_000:
        return 0
    rows, summaries = _snapshot_rows_from_state(state, source_tag="live_5m", target_syms=None)
    if not rows:
        return 0

    day_str = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
    s = get_settings()

    with _LOCK:
        _LAST_5M_TS = now_ms
        for sym, summ in summaries.items():
            vmap = {
                vid: float(q["oi_coin"])
                for vid, q in (summ.get("venues") or {}).items()
                if q.get("oi_status") == "ok" and float(q.get("oi_coin") or 0.0) >= 0.0
            }
            if vmap:
                dq = _MEM_5M_TOTALS[sym]
                ts_v = int(summ["ts_utc_ms"])
                if not dq or ts_v > dq[-1][0]:
                    dq.append((ts_v, vmap))

    buf_dir = s.buffer_dir / "multi_oi" / "5m" / f"date={day_str}"
    chunk_path = buf_dir / f"chunk_{now_ms}.parquet"
    write_parquet_atomic(_rows_to_table(rows), chunk_path)
    return len(rows)


# ---------------------------------------------------------------------------
# 4-Hour Rolling Backfill of Recent 8 Hours Continuous 5m OI History
# ---------------------------------------------------------------------------

def _split_symbol_mult(raw_base: str) -> tuple[str, float]:
    b = raw_base.upper().strip()
    if b.startswith("1000000") and len(b) > 7:
        return b[7:], 1_000_000.0
    if b.startswith("10000") and len(b) > 5:
        return b[5:], 10_000.0
    if b.startswith("1000") and len(b) > 4:
        return b[4:], 1000.0
    if b.startswith("1M") and len(b) > 3 and b[2:].isalpha():
        return b[2:], 1_000_000.0
    if b.endswith("1000") and len(b) > 4 and b[:-4].isalpha():
        return b[:-4], 1000.0
    return b, 1.0


def _make_hist_row(
    ts: int, exchange: str, sym: str, code: str, oi_c: float, oi_u: float, imp: float, source: str = "hist_4h_backfill_v2"
) -> dict[str, Any]:
    return {
        "ts_utc_ms": ts,
        "exchange": exchange,
        "symbol": sym,
        "contract_code": code,
        "oi_coin": oi_c,
        "oi_usd": oi_u,
        "implied_price": imp,
        "last_price": imp,
        "mark_price": 0.0,
        "index_price": 0.0,
        "spot_price": 0.0,
        "basis_bps": None,
        "funding_rate": None,
        "funding_interval_h": 0.0,
        "vol_24h_usd": 0.0,
        "source": source,
    }


def _fetch_binance_hist(client: httpx.Client, sym: str, code: str, period: str = "5m", limit: int = 500) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        r = client.get(
            f"https://fapi.binance.com/futures/data/openInterestHist?symbol={code}&period={period}&limit={min(limit, 500)}",
            timeout=6.0,
        )
        if r.status_code != 200:
            return rows
        arr = r.json() or []
        _, mult = _split_symbol_mult(code[:-4] if code.endswith("USDT") else code)
        for it in arr:
            ts = int(_f(it.get("timestamp")))
            oi_raw = _f(it.get("sumOpenInterest"))
            oi_u = _f(it.get("sumOpenInterestValue"))
            if ts <= 0 or oi_raw <= 0:
                continue
            oi_c = oi_raw * mult
            imp = (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else 0.0
            rows.append(_make_hist_row(ts, "binance", sym, code, oi_c, oi_u, imp))
    except Exception:
        pass
    return rows


def _fetch_binance_8h_5m(client: httpx.Client, sym: str, code: str) -> list[dict[str, Any]]:
    return _fetch_binance_hist(client, sym, code, period="5m", limit=100)


def _fetch_okx_hist(client: httpx.Client, sym: str, code: str, period: str = "5m", pages: int = 2) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    okx_p = {"5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"}.get(period, period)
    seen_ts: set[int] = set()
    end_cursor = ""
    try:
        for _ in range(max(1, min(pages, 3))):
            url = f"https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-history?instId={code}&period={okx_p}&limit=100"
            if end_cursor:
                url += f"&end={end_cursor}"
            r = client.get(url, timeout=5.0)
            if r.status_code != 200:
                break
            arr = (r.json() or {}).get("data") or []
            if not arr:
                break
            oldest_ts = None
            for it in arr:
                if not isinstance(it, list) or len(it) < 4:
                    continue
                ts = int(_f(it[0]))
                oi_c = _f(it[2])
                oi_u = _f(it[3])
                if ts <= 0 or oi_u <= 0 or ts in seen_ts:
                    continue
                seen_ts.add(ts)
                if oldest_ts is None or ts < oldest_ts:
                    oldest_ts = ts
                imp = (oi_u / oi_c) if oi_c > 0 else 0.0
                rows.append(_make_hist_row(ts, "okx", sym, code, oi_c, oi_u, imp))
            if not oldest_ts or len(arr) < 90:
                break
            end_cursor = str(oldest_ts)
    except Exception:
        pass
    return rows


def _fetch_okx_8h_5m(client: httpx.Client, sym: str, code: str) -> list[dict[str, Any]]:
    return _fetch_okx_hist(client, sym, code, period="5m", pages=1)


def _fetch_bybit_hist(
    client: httpx.Client, sym: str, code: str, period: str = "5m", pages: int = 1, fallback_px: float = 0.0
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    bb_iv = {"5m": "5min", "15m": "15min", "1h": "1h", "4h": "4h", "1d": "1d"}.get(period, "5min")
    kl_iv = {"5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"}.get(period, "5")
    step_ms = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}.get(period, 300_000)
    raw_items: list[dict[str, Any]] = []
    cursor = ""
    try:
        for _ in range(max(1, min(pages, 3))):
            url = f"https://api.bybit.com/v5/market/open-interest?category=linear&symbol={code}&intervalTime={bb_iv}&limit=200"
            if cursor:
                url += f"&cursor={cursor}"
            r = client.get(url, timeout=6.0)
            if r.status_code != 200:
                break
            res = (r.json() or {}).get("result") or {}
            arr = res.get("list") or []
            if not arr:
                break
            raw_items.extend(arr)
            cursor = str(res.get("nextPageCursor") or "")
            if not cursor or len(arr) < 180:
                break
        if not raw_items:
            return rows

        # Pull matching kline close prices so oi_usd tracks real historical price
        px_map: dict[int, float] = {}
        try:
            kl_limit = min(400, len(raw_items) + 10)
            kr = client.get(
                f"https://api.bybit.com/v5/market/kline?category=linear&symbol={code}&interval={kl_iv}&limit={kl_limit}",
                timeout=5.0,
            )
            if kr.status_code == 200:
                for krow in ((kr.json() or {}).get("result") or {}).get("list") or []:
                    if len(krow) >= 5:
                        px_map[int(_f(krow[0]))] = _f(krow[4])
        except Exception:
            pass

        _, mult = _split_symbol_mult(code[:-4] if code.endswith("USDT") else code)
        seen_ts: set[int] = set()
        for it in raw_items:
            ts = int(_f(it.get("timestamp")))
            # P0-1: Use native singleOpenInterest (fallback double-sided openInterest * 0.5)
            oi_raw = _f(it.get("singleOpenInterest"))
            if oi_raw <= 0:
                oi_raw = _f(it.get("openInterest")) * 0.5
            if ts <= 0 or oi_raw <= 0 or ts in seen_ts:
                continue
            seen_ts.add(ts)
            bucket = (ts // step_ms) * step_ms
            px_raw = px_map.get(bucket) or px_map.get(ts) or (fallback_px * mult)
            oi_c = oi_raw * mult
            oi_u = oi_raw * px_raw if px_raw > 0 else 0.0
            imp = (px_raw / mult) if px_raw > 0 else fallback_px
            rows.append(_make_hist_row(ts, "bybit", sym, code, oi_c, oi_u, imp))
    except Exception:
        pass
    return rows


def _fetch_bybit_8h_5m(client: httpx.Client, sym: str, code: str, fallback_px: float = 0.0) -> list[dict[str, Any]]:
    return _fetch_bybit_hist(client, sym, code, period="5m", pages=1, fallback_px=fallback_px)


def _fetch_gate_hist(client: httpx.Client, sym: str, code: str, period: str = "5m", limit: int = 200) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        r = client.get(
            f"https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract={code}&interval={period}&limit={min(limit, 200)}",
            timeout=6.0,
        )
        if r.status_code != 200:
            return rows
        arr = r.json() or []
        if not isinstance(arr, list):
            return rows
        _, mult = _split_symbol_mult(code[:-5] if code.endswith("_USDT") else code)
        for it in arr:
            ts_s = int(_f(it.get("time")))
            # P0-1: Gate contract_stats.open_interest_usd is double-sided -> halve to match single-sided position_size
            oi_u = _f(it.get("open_interest_usd")) * 0.5
            if ts_s <= 0 or oi_u <= 0:
                continue
            ts = ts_s * 1000 if ts_s < 10_000_000_000 else ts_s
            mark_p = _f(it.get("mark_price"))
            if mark_p <= 0:
                continue
            oi_c = oi_u / (mark_p / mult)
            imp = (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else 0.0
            row = _make_hist_row(ts, "gate", sym, code, oi_c, oi_u, imp)
            lfr = it.get("last_funding_rate")
            if lfr is not None and str(lfr).strip() != "":
                fv = _f(lfr, float("nan"))
                row["funding_rate"] = fv if math.isfinite(fv) else None
            rows.append(row)
    except Exception:
        pass
    return rows


def _fetch_gate_8h_5m(client: httpx.Client, sym: str, code: str) -> list[dict[str, Any]]:
    return _fetch_gate_hist(client, sym, code, period="5m", limit=100)


def _fetch_htx_hist(client: httpx.Client, sym: str, code: str, period: str = "5m", size: int = 200) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    htx_p = {"5m": "5min", "15m": "15min", "1h": "60min", "4h": "4hour", "1d": "1day"}.get(period, "5min")
    try:
        r = client.get(
            f"https://api.hbdm.com/linear-swap-api/v1/swap_his_open_interest?contract_code={code}&period={htx_p}&amount_type=2&size={min(size, 200)}",
            timeout=6.0,
        )
        if r.status_code != 200:
            return rows
        ticks = ((r.json() or {}).get("data") or {}).get("tick") or []
        for it in ticks:
            ts = int(_f(it.get("ts")))
            oi_c = _f(it.get("volume"))
            oi_u = _f(it.get("value"))
            if ts <= 0 or oi_c <= 0:
                continue
            imp = (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else 0.0
            rows.append(_make_hist_row(ts, "htx", sym, code, oi_c, oi_u, imp))
    except Exception:
        pass
    return rows


def _fetch_htx_8h_5m(client: httpx.Client, sym: str, code: str) -> list[dict[str, Any]]:
    return _fetch_htx_hist(client, sym, code, period="5m", size=100)


def _write_5m_buffer_rows(rows: list[dict[str, Any]], tag: str = "bf") -> int:
    """Write 5m OI rows as small per-day buffer chunks so compaction merges them in one streaming pass (N9)."""
    if not rows:
        return 0
    s = get_settings()
    by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        day_str = datetime.fromtimestamp(r["ts_utc_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        by_day[day_str].append(r)
    now_ms = int(time.time() * 1000)
    written = 0
    for day_str, drows in by_day.items():
        buf_dir = s.buffer_dir / "multi_oi" / "5m" / f"date={day_str}"
        chunk_path = buf_dir / f"chunk_{now_ms}_{tag}_{uuid.uuid4().hex[:6]}.parquet"
        write_parquet_atomic(_rows_to_table(drows), chunk_path)
        written += len(drows)
    return written


def _persist_rows_by_day(rows: list[dict[str, Any]], granularity: str = "5m") -> int:
    if not rows:
        return 0
    s = get_settings()
    by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        day_str = datetime.fromtimestamp(r["ts_utc_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        by_day[day_str].append(r)

    total = 0
    with _PARQUET_WRITE_LOCK:
        for day_str, drows in by_day.items():
            if granularity == "5m":
                dst = s.clean_dir / "multi_oi" / "granularity=5m" / f"date={day_str}.parquet"
            else:
                sym = drows[0]["symbol"]
                dst = s.clean_dir / "multi_oi" / "granularity=1m" / f"symbol={sym}" / f"date={day_str}.parquet"
            total += upsert_parquet_partition(
                _rows_to_table(drows),
                dst,
                dedup_keys=["ts_utc_ms", "exchange", "symbol"],
                order_by=["ts_utc_ms", "exchange", "symbol"],
                schema=MULTI_EXCHANGE_OI_SCHEMA,
            )
    return total


def compact_multi_oi_buffers(max_batches_per_pass: int | None = None) -> dict[str, Any]:
    """Merge pending 5m and 1m buffer chunks into clean deduplicated ZSTD Parquet partitions.

    Uses per-batch locking, explicit GC, bounded batch budgets (to stay well within 550MB RAM),
    and per-partition failure cooldown (600s) so an I/O error can never trigger a tight swap loop.
    """
    global _LAST_COMPACT_TS
    s = get_settings()
    compacted_5m = 0
    compacted_1m = 0
    batches_done = 0
    more_pending = False
    now_m = time.monotonic()

    # Prune expired failure backoff entries
    for fk in [k for k, exp in list(_COMPACT_FAIL_UNTIL.items()) if exp <= now_m]:
        _COMPACT_FAIL_UNTIL.pop(fk, None)

    b5 = s.buffer_dir / "multi_oi" / "5m"
    if b5.exists():
        for day_dir in sorted(b5.glob("date=*")):
            all_chunks = sorted(day_dir.glob("chunk_*.parquet"))
            if not all_chunks:
                try:
                    day_dir.rmdir()
                except OSError:
                    pass
                continue
            day_str = day_dir.name.split("=", 1)[1]
            fail_key = f"5m:{day_str}"
            if _COMPACT_FAIL_UNTIL.get(fail_key, 0.0) > time.monotonic():
                continue
            # Batch max 24 chunks per upsert pass to cap peak RAM inside 550MB cgroup (N3/N25)
            for i in range(0, len(all_chunks), 24):
                if max_batches_per_pass is not None and batches_done >= max_batches_per_pass:
                    more_pending = True
                    break
                batch = all_chunks[i : i + 24]
                tables = []
                good_chunks = []
                for ch in batch:
                    try:
                        tables.append(pq.read_table(ch).cast(MULTI_EXCHANGE_OI_SCHEMA))
                        good_chunks.append(ch)
                    except Exception as exc:
                        logger.warning("Quarantining corrupt 5m buffer chunk %s: %s", ch.name, exc)
                        try:
                            qdir = s.buffer_dir / "multi_oi" / "_corrupt"
                            qdir.mkdir(parents=True, exist_ok=True)
                            os.replace(ch, qdir / ch.name)
                        except OSError:
                            pass
                if tables:
                    try:
                        merged = pa.concat_tables(tables)
                        dst = s.clean_dir / "multi_oi" / "granularity=5m" / f"date={day_str}.parquet"
                        with _PARQUET_WRITE_LOCK:
                            compacted_5m += upsert_parquet_partition(
                                merged,
                                dst,
                                dedup_keys=["ts_utc_ms", "exchange", "symbol"],
                                order_by=["symbol", "ts_utc_ms", "exchange"],
                                schema=MULTI_EXCHANGE_OI_SCHEMA,
                            )
                            for ch in good_chunks:
                                ch.unlink(missing_ok=True)
                        batches_done += 1
                    except Exception as exc:
                        _COMPACT_FAIL_UNTIL[fail_key] = time.monotonic() + 600.0
                        logger.warning("5m partition compaction failed for %s (cooling down 600s): %s", day_str, exc)
                        break
                    finally:
                        tables.clear()
                        merged = None
                        gc.collect()
            try:
                day_dir.rmdir()
            except OSError:
                pass
            if more_pending:
                break

    b1 = s.buffer_dir / "multi_oi" / "1m"
    if b1.exists() and not more_pending:
        for sym_dir in sorted(b1.glob("symbol=*")):
            sym = sym_dir.name.split("=", 1)[1]
            for day_dir in sorted(sym_dir.glob("date=*")):
                all_chunks = sorted(day_dir.glob("chunk_*.parquet"))
                if not all_chunks:
                    try:
                        day_dir.rmdir()
                    except OSError:
                        pass
                    continue
                day_str = day_dir.name.split("=", 1)[1]
                fail_key = f"1m:{sym}:{day_str}"
                if _COMPACT_FAIL_UNTIL.get(fail_key, 0.0) > time.monotonic():
                    continue
                for i in range(0, len(all_chunks), 24):
                    if max_batches_per_pass is not None and batches_done >= max_batches_per_pass:
                        more_pending = True
                        break
                    batch = all_chunks[i : i + 24]
                    tables = []
                    good_chunks = []
                    for ch in batch:
                        try:
                            tables.append(pq.read_table(ch).cast(MULTI_EXCHANGE_OI_SCHEMA))
                            good_chunks.append(ch)
                        except Exception as exc:
                            logger.warning("Quarantining corrupt 1m buffer chunk %s: %s", ch.name, exc)
                            try:
                                qdir = s.buffer_dir / "multi_oi" / "_corrupt"
                                qdir.mkdir(parents=True, exist_ok=True)
                                os.replace(ch, qdir / f"{sym}_{ch.name}")
                            except OSError:
                                pass
                    if tables:
                        try:
                            merged = pa.concat_tables(tables)
                            dst = s.clean_dir / "multi_oi" / "granularity=1m" / f"symbol={sym}" / f"date={day_str}.parquet"
                            with _PARQUET_WRITE_LOCK:
                                compacted_1m += upsert_parquet_partition(
                                    merged,
                                    dst,
                                    dedup_keys=["ts_utc_ms", "exchange", "symbol"],
                                    order_by=["symbol", "ts_utc_ms", "exchange"],
                                    schema=MULTI_EXCHANGE_OI_SCHEMA,
                                )
                                for ch in good_chunks:
                                    ch.unlink(missing_ok=True)
                            batches_done += 1
                        except Exception as exc:
                            _COMPACT_FAIL_UNTIL[fail_key] = time.monotonic() + 600.0
                            logger.warning("1m partition compaction failed for %s/%s (cooling down 600s): %s", sym, day_str, exc)
                            break
                        finally:
                            tables.clear()
                            merged = None
                            gc.collect()
                try:
                    day_dir.rmdir()
                except OSError:
                    pass
                if more_pending:
                    break
            if more_pending:
                break

    _LAST_COMPACT_TS = int(time.time() * 1000)
    return {"compacted_5m_rows": compacted_5m, "compacted_1m_rows": compacted_1m, "more_pending": more_pending}


def backfill_single_coin_8h_5m(sym: str, force: bool = False) -> int:
    """On-demand pull of recent 8h continuous 5m OI history for one coin across Binance/OKX/Bybit/Gate."""
    sym_u = _norm_sym(sym)
    if not sym_u:
        return 0
    now = time.time()
    if not force and (now - _ON_DEMAND_BACKFILLED.get(sym_u, 0.0)) < 900:
        return 0

    from quant_hub.api.live_radar import filter_consistent_perp_venues, get_full_live_state
    state = get_full_live_state(touch_viewer=False)
    raw_pmap = (state.get("perp") or {}).get(sym_u) or {}
    pmap, _ = filter_consistent_perp_venues(raw_pmap, OI_VENUES)
    if not pmap:
        return 0
    # Only record verified active perp symbol & prune stale entries > 900s (N3)
    for k_old in [k for k, ts_k in list(_ON_DEMAND_BACKFILLED.items()) if (now - ts_k) > 900.0]:
        _ON_DEMAND_BACKFILLED.pop(k_old, None)
    _ON_DEMAND_BACKFILLED[sym_u] = now

    s = get_settings()
    rows: list[dict[str, Any]] = []
    with _make_client(s.crypto_proxy_url, timeout=7.0) as client:
        tasks = []
        with ThreadPoolExecutor(max_workers=5) as pool:
            if "binance" in pmap:
                tasks.append(pool.submit(_fetch_binance_8h_5m, client, sym_u, str(pmap["binance"]["code"])))
            if "okx" in pmap:
                tasks.append(pool.submit(_fetch_okx_8h_5m, client, sym_u, str(pmap["okx"]["code"])))
            if "bybit" in pmap:
                tasks.append(pool.submit(_fetch_bybit_8h_5m, client, sym_u, str(pmap["bybit"]["code"]), _f(pmap["bybit"].get("last"))))
            if "gate" in pmap:
                tasks.append(pool.submit(_fetch_gate_8h_5m, client, sym_u, str(pmap["gate"]["code"])))
            if "htx" in pmap:
                tasks.append(pool.submit(_fetch_htx_8h_5m, client, sym_u, str(pmap["htx"]["code"])))
            for fut in as_completed(tasks):
                try:
                    rows.extend(fut.result() or [])
                except Exception:
                    pass
    if rows:
        _write_5m_buffer_rows(rows, tag="od")
    return len(rows)


def _fetch_multiday_hist_cached(
    sym_u: str,
    hours: int,
    pmap: dict[str, Any] | None,
    period_override: str | None = None,
) -> tuple[list[dict[str, Any]], int, str]:
    """Fetch native multi-day OI history across Binance/OKX/Bybit/Gate/HTX matching requested window or explicit period."""
    period_meta = {
        "5m": (300_000, 120.0),
        "15m": (900_000, 180.0),
        "1h": (3_600_000, 300.0),
        "4h": (14_400_000, 600.0),
    }
    if period_override in period_meta:
        period = period_override
        bucket_ms, ttl = period_meta[period]
        gran_lbl = period
    elif hours <= 12:
        period, bucket_ms, ttl, gran_lbl = "5m", 300_000, 120.0, "5m"
    elif hours <= 24:
        period, bucket_ms, ttl, gran_lbl = "15m", 900_000, 180.0, "15m"
    elif hours <= 168:
        period, bucket_ms, ttl, gran_lbl = "1h", 3_600_000, 300.0, "1h"
    else:
        period, bucket_ms, ttl, gran_lbl = "4h", 14_400_000, 600.0, "4h"

    ckey = (sym_u, period)
    now = time.time()
    with _HIST_CACHE_LOCK:
        cached = _DEEP_HIST_CACHE.get(ckey)
        if cached and (now - cached[0]) < cached[1]:
            _DEEP_HIST_CACHE.move_to_end(ckey)
            return cached[2], bucket_ms, gran_lbl

    if not pmap:
        try:
            from quant_hub.api.live_radar import filter_consistent_perp_venues, get_full_live_state
            st = get_full_live_state(touch_viewer=False)
            pmap, _ = filter_consistent_perp_venues((st.get("perp") or {}).get(sym_u) or {}, OI_VENUES)
        except Exception:
            pmap = {}
    if not pmap:
        return [], bucket_ms, gran_lbl

    s = get_settings()
    fetched: list[dict[str, Any]] = []
    with _make_client(s.crypto_proxy_url, timeout=8.0) as client:
        tasks = []
        with ThreadPoolExecutor(max_workers=5) as pool:
            if "binance" in pmap:
                lim = 500 if period in ("5m", "15m", "1h") else 180
                tasks.append(pool.submit(_fetch_binance_hist, client, sym_u, str(pmap["binance"]["code"]), period, lim))
            if "bybit" in pmap:
                pgs = 2 if period in ("5m", "15m") else 1
                tasks.append(pool.submit(_fetch_bybit_hist, client, sym_u, str(pmap["bybit"]["code"]), period, pgs, _f(pmap["bybit"].get("last"))))
            if "gate" in pmap:
                tasks.append(pool.submit(_fetch_gate_hist, client, sym_u, str(pmap["gate"]["code"]), period, 200))
            if "okx" in pmap:
                pgs = 2 if period in ("5m", "15m", "1h", "4h") else 1
                tasks.append(pool.submit(_fetch_okx_hist, client, sym_u, str(pmap["okx"]["code"]), period, pgs))
            if "htx" in pmap:
                tasks.append(pool.submit(_fetch_htx_hist, client, sym_u, str(pmap["htx"]["code"]), period, 200))
            for fut in as_completed(tasks):
                try:
                    fetched.extend(fut.result() or [])
                except Exception:
                    pass

    norm_rows: list[dict[str, Any]] = []
    for r in fetched:
        b_ts = (int(r["ts_utc_ms"]) // bucket_ms) * bucket_ms
        fr_raw = r.get("funding_rate")
        fr_pct = round(float(fr_raw) * 100.0, 4) if (fr_raw is not None and math.isfinite(float(fr_raw))) else None
        norm_rows.append(
            {
                "ts": b_ts,
                "exchange": str(r["exchange"]),
                "oi_coin": _f(r["oi_coin"]),
                "oi_usd": _f(r["oi_usd"]),
                "implied_price": _f(r["implied_price"]),
                "last_price": _f(r["last_price"]),
                "spot_price": 0.0,
                "basis_bps": None,
                "funding_pct": fr_pct,
            }
        )

    eff_ttl = ttl if norm_rows else 60.0
    with _HIST_CACHE_LOCK:
        _DEEP_HIST_CACHE[ckey] = (now, eff_ttl, norm_rows)
        _DEEP_HIST_CACHE.move_to_end(ckey)
        while len(_DEEP_HIST_CACHE) > 64:
            _DEEP_HIST_CACHE.popitem(last=False)
    if norm_rows and period == "5m" and fetched:
        try:
            _write_5m_buffer_rows(fetched, tag="hist")
        except Exception:
            pass
    return norm_rows, bucket_ms, gran_lbl


def _fetch_one_spot_kline(client: httpx.Client, venue: str, code: str, period: str, limit: int = 200) -> list[tuple[int, float]]:
    """Fetch historical spot close prices [(ts_ms, close_px)] from one exchange."""
    pts: list[tuple[int, float]] = []
    try:
        if venue == "gate":
            r = client.get(
                f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={code}&interval={period}&limit={min(limit, 200)}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in r.json() or []:
                    if isinstance(it, list) and len(it) >= 3:
                        ts = int(_f(it[0])) * 1000
                        px = _f(it[2])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
        elif venue == "kucoin":
            kc_iv = {"5m": "5min", "15m": "15min", "1h": "1hour", "4h": "4hour", "1d": "1day"}.get(period, "15min")
            step_s = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400}.get(period, 900)
            start_at = int(time.time()) - step_s * (limit + 10)
            r = client.get(
                f"https://api.kucoin.com/api/v1/market/candles?type={kc_iv}&symbol={code}&startAt={start_at}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in (r.json() or {}).get("data") or []:
                    if isinstance(it, list) and len(it) >= 3:
                        ts = int(_f(it[0])) * 1000
                        px = _f(it[2])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
        elif venue == "bitget":
            bg_iv = {"5m": "5min", "15m": "15min", "1h": "1h", "4h": "4h", "1d": "1day"}.get(period, "15min")
            r = client.get(
                f"https://api.bitget.com/api/v2/spot/market/candles?symbol={code}&granularity={bg_iv}&limit={min(limit, 200)}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in (r.json() or {}).get("data") or []:
                    if isinstance(it, list) and len(it) >= 5:
                        ts = int(_f(it[0]))
                        px = _f(it[4])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
        elif venue == "mexc":
            mx_iv = {"5m": "5m", "15m": "15m", "1h": "60m", "4h": "4h", "1d": "1d"}.get(period, "15m")
            for dom in ("https://api.mexc.com", "https://api.mexc.fm"):
                try:
                    r = client.get(f"{dom}/api/v3/klines?symbol={code}&interval={mx_iv}&limit={min(limit, 200)}", timeout=5.0)
                    if r.status_code == 200:
                        for it in r.json() or []:
                            if isinstance(it, list) and len(it) >= 5:
                                ts = int(_f(it[0]))
                                px = _f(it[4])
                                if ts > 0 and px > 0:
                                    pts.append((ts, px))
                        if pts:
                            break
                except Exception:
                    continue
        elif venue == "binance":
            r = client.get(
                f"https://data-api.binance.vision/api/v3/klines?symbol={code}&interval={period}&limit={min(limit, 300)}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in r.json() or []:
                    if isinstance(it, list) and len(it) >= 5:
                        ts = int(_f(it[0]))
                        px = _f(it[4])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
        elif venue == "okx":
            ok_iv = {"5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"}.get(period, "15m")
            r = client.get(
                f"https://www.okx.com/api/v5/market/candles?instId={code}&bar={ok_iv}&limit={min(limit, 200)}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in (r.json() or {}).get("data") or []:
                    if isinstance(it, list) and len(it) >= 5:
                        ts = int(_f(it[0]))
                        px = _f(it[4])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
        elif venue == "bybit":
            bb_iv = {"5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"}.get(period, "15")
            r = client.get(
                f"https://api.bybit.com/v5/market/kline?category=spot&symbol={code}&interval={bb_iv}&limit={min(limit, 200)}",
                timeout=5.5,
            )
            if r.status_code == 200:
                for it in ((r.json() or {}).get("result") or {}).get("list") or []:
                    if isinstance(it, list) and len(it) >= 5:
                        ts = int(_f(it[0]))
                        px = _f(it[4])
                        if ts > 0 and px > 0:
                            pts.append((ts, px))
    except Exception:
        pass
    return pts


def _fetch_spot_min_history_cached(
    sym_u: str,
    hours: int,
    smap: dict[str, Any] | None,
    period_override: str | None = None,
    dw_venues_map: dict[str, list[dict[str, Any]]] | None = None,
) -> tuple[dict[int, float], int]:
    """Fetch historical transferable spot consensus (median) price for M1 clean primary basis curves."""
    spot_meta = {
        "5m": (300_000, 120.0, 200),
        "15m": (900_000, 180.0, 160),
        "1h": (3_600_000, 300.0, 200),
        "4h": (14_400_000, 600.0, 200),
    }
    if period_override in spot_meta:
        period = period_override
        b_ms, ttl, lim = spot_meta[period]
    elif hours <= 12:
        period, b_ms, ttl, lim = "5m", 300_000, 120.0, 200
    elif hours <= 24:
        period, b_ms, ttl, lim = "15m", 900_000, 180.0, 150
    elif hours <= 168:
        period, b_ms, ttl, lim = "1h", 3_600_000, 300.0, 200
    else:
        period, b_ms, ttl, lim = "4h", 14_400_000, 600.0, 200

    dw_map = dw_venues_map or {}
    closed_tag = ",".join(
        sorted(
            vid for vid, rlist in dw_map.items()
            if rlist and not any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist)
        )
    )
    ckey = (sym_u, period, closed_tag)
    now = time.time()
    with _HIST_CACHE_LOCK:
        cached = _SPOT_HIST_CACHE.get(ckey)
        if cached and (now - cached[0]) < cached[1]:
            _SPOT_HIST_CACHE.move_to_end(ckey)
            return cached[3], cached[2]

    if not smap:
        return {}, b_ms

    supported = ("binance", "okx", "bybit", "gate", "bitget", "kucoin", "mexc")
    cands = []
    for vid, q in smap.items():
        if vid not in supported or not q.get("code") or _f(q.get("last")) <= 0:
            continue
        rlist = dw_map.get(vid) or []
        if rlist and not any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist):
            # M1: Exclude closed-D/W stranded spot venues (e.g. ACE Bitget / EVAA TON-stranded) from primary basis history
            continue
        cands.append((vid, str(q.get("code") or ""), _f(q.get("last")), _f(q.get("vol24hU"))))
    if not cands:
        return {}, b_ms

    # Top volume transferable spot venues (max 5) — never force lowest stranded venue!
    chosen = sorted(cands, key=lambda x: -x[3])[:5]

    s = get_settings()
    px_lists_by_ts: dict[int, list[float]] = {}
    with _make_client(s.crypto_proxy_url, timeout=7.0) as client:
        with ThreadPoolExecutor(max_workers=len(chosen)) as pool:
            futs = [pool.submit(_fetch_one_spot_kline, client, vid, code, period, lim) for vid, code, _, _ in chosen]
            for fut in as_completed(futs):
                try:
                    for ts, px in fut.result() or []:
                        if px > 0:
                            bts = (ts // b_ms) * b_ms
                            px_lists_by_ts.setdefault(bts, []).append(px)
                except Exception:
                    pass

    med_by_ts: dict[int, float] = {}
    for bts, pxs in px_lists_by_ts.items():
        sp_sorted = sorted(pxs)
        n = len(sp_sorted)
        med_by_ts[bts] = sp_sorted[n // 2] if (n % 2 == 1) else ((sp_sorted[n // 2 - 1] + sp_sorted[n // 2]) / 2.0)

    eff_ttl = ttl if med_by_ts else 60.0
    with _HIST_CACHE_LOCK:
        _SPOT_HIST_CACHE[ckey] = (now, eff_ttl, b_ms, med_by_ts)
        _SPOT_HIST_CACHE.move_to_end(ckey)
        while len(_SPOT_HIST_CACHE) > 64:
            _SPOT_HIST_CACHE.popitem(last=False)
    return med_by_ts, b_ms


def run_4h_backfill_cycle(max_coins: int = 180) -> dict[str, Any]:
    """Every 4 hours: pull last 8 hours of 5m continuous OI history across exchanges + compact buffers."""
    global _LAST_4H_BACKFILL_TS, _BACKFILL_RUNNING
    with _LOCK:
        if _BACKFILL_RUNNING:
            return {"status": "already_running"}
        _BACKFILL_RUNNING = True

    t0 = time.time()
    try:
        from quant_hub.api.live_radar import filter_consistent_perp_venues, get_full_live_state, get_watchlist
        state = get_full_live_state(touch_viewer=False)
        all_perp = state.get("perp") or {}

        # Select priority symbols: High-Freq + Watchlist + Top volume/OI/mover active perps
        scored: list[tuple[float, str]] = []
        hf_set = set(get_high_freq_syms())
        wl_set = set(get_watchlist())
        for sym, raw_pmap in all_perp.items():
            pmap, _ = filter_consistent_perp_venues(raw_pmap, OI_VENUES)
            tot_v = sum(_f(q.get("vol24hU")) for vid, q in pmap.items() if vid in OI_VENUES)
            tot_oi = sum(_f(q.get("oiU")) for vid, q in pmap.items() if vid in OI_VENUES)
            max_chg = max((abs(_f(q.get("chgPct"))) for vid, q in pmap.items() if vid in OI_VENUES), default=0.0)
            boost = 1e14 if sym in hf_set else (1e13 if sym in wl_set else 0.0)
            scored.append((boost + tot_oi * 2.0 + tot_v * 0.5 + max_chg * 1e6, sym))
        scored.sort(reverse=True)
        target_syms = [sym for _, sym in scored[:max_coins]]

        s = get_settings()
        fetched_total = 0
        written_total = 0

        def _worker(sym: str) -> list[dict[str, Any]]:
            pmap, _ = filter_consistent_perp_venues(all_perp.get(sym) or {}, OI_VENUES)
            out: list[dict[str, Any]] = []
            with _make_client(s.crypto_proxy_url, timeout=6.0) as c:
                if "binance" in pmap:
                    out.extend(_fetch_binance_8h_5m(c, sym, str(pmap["binance"]["code"])))
                if "okx" in pmap:
                    out.extend(_fetch_okx_8h_5m(c, sym, str(pmap["okx"]["code"])))
                if "bybit" in pmap:
                    out.extend(_fetch_bybit_8h_5m(c, sym, str(pmap["bybit"]["code"]), _f(pmap["bybit"].get("last"))))
                if "gate" in pmap:
                    out.extend(_fetch_gate_8h_5m(c, sym, str(pmap["gate"]["code"])))
                if "htx" in pmap:
                    out.extend(_fetch_htx_8h_5m(c, sym, str(pmap["htx"]["code"])))
            return out

        # Flush every 20 coins into buffer chunks to avoid holding 250k+ dicts in RAM (N9/N10)
        batch_rows: list[dict[str, Any]] = []
        done_cnt = 0
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker, sym) for sym in target_syms]
            for fut in as_completed(futs):
                done_cnt += 1
                try:
                    coin_rows = fut.result() or []
                    if coin_rows:
                        fetched_total += len(coin_rows)
                        batch_rows.extend(coin_rows)
                except Exception:
                    pass
                if done_cnt % 20 == 0 and batch_rows:
                    written_total += _write_5m_buffer_rows(batch_rows, tag="bf4h")
                    batch_rows.clear()
        if batch_rows:
            written_total += _write_5m_buffer_rows(batch_rows, tag="bf4h")
            batch_rows.clear()

        comp = compact_multi_oi_buffers(max_batches_per_pass=4)
        _LAST_4H_BACKFILL_TS = int(time.time() * 1000)
        elapsed = round(time.time() - t0, 2)
        res = {
            "status": "ok",
            "coins_scanned": len(target_syms),
            "hist_rows_fetched": fetched_total,
            "persisted_5m_rows": written_total,
            **comp,
            "elapsed_sec": elapsed,
            "ts_utc_ms": _LAST_4H_BACKFILL_TS,
        }
        _write_status_file(res)
        logger.info("4h OI backfill completed: %s", res)
        return res
    finally:
        with _LOCK:
            _BACKFILL_RUNNING = False


def _write_status_file(last_backfill: dict[str, Any] | None = None) -> None:
    global _STORAGE_STATUS_CACHE
    p = _status_file()
    prev = {}
    if p.exists():
        try:
            prev = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
    payload = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "last_1m_ts_ms": _LAST_1M_TS or prev.get("last_1m_ts_ms", 0),
        "last_5m_ts_ms": _LAST_5M_TS or prev.get("last_5m_ts_ms", 0),
        "last_4h_backfill_ts_ms": _LAST_4H_BACKFILL_TS or prev.get("last_4h_backfill_ts_ms", 0),
        "last_compact_ts_ms": _LAST_COMPACT_TS or prev.get("last_compact_ts_ms", 0),
        "high_freq_syms": get_high_freq_syms(),
        "backfill_running": _BACKFILL_RUNNING,
        "last_backfill_summary": last_backfill or prev.get("last_backfill_summary"),
    }
    _atomic_write_json_file(p, payload)
    with _STATUS_CACHE_LOCK:
        _STORAGE_STATUS_CACHE = (0.0, {})


def _cleanup_old_1m_parquet(retain_days: int = 35) -> int:
    """Remove clean 1m Parquet files older than retain_days to bound disk growth (N35)."""
    s = get_settings()
    clean_1m_dir = s.clean_dir / "multi_oi" / "granularity=1m"
    if not clean_1m_dir.exists():
        return 0
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retain_days)).date()
    removed = 0
    for f in list(clean_1m_dir.rglob("date=*.parquet")):
        try:
            ds = f.stem.split("=", 1)[1]
            f_date = datetime.strptime(ds, "%Y-%m-%d").date()
            if f_date < cutoff:
                f.unlink(missing_ok=True)
                removed += 1
        except Exception:
            continue
    return removed


def get_storage_status() -> dict[str, Any]:
    global _STORAGE_STATUS_CACHE
    now_m = time.monotonic()
    with _STATUS_CACHE_LOCK:
        if _STORAGE_STATUS_CACHE[1] and (now_m - _STORAGE_STATUS_CACHE[0]) < 60.0:
            cached = dict(_STORAGE_STATUS_CACHE[1])
            cached["backfill_running"] = _BACKFILL_RUNNING
            cached["high_freq_syms"] = get_high_freq_syms()
            return cached

    s = get_settings()
    p = _status_file()
    saved = {}
    if p.exists():
        try:
            saved = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            saved = {}

    clean_5m_dir = s.clean_dir / "multi_oi" / "granularity=5m"
    clean_1m_dir = s.clean_dir / "multi_oi" / "granularity=1m"
    buf_dir = s.buffer_dir / "multi_oi"

    files_5m = list(clean_5m_dir.glob("*.parquet")) if clean_5m_dir.exists() else []
    files_1m = list(clean_1m_dir.rglob("*.parquet")) if clean_1m_dir.exists() else []
    buf_files = list(buf_dir.rglob("*.parquet")) if buf_dir.exists() else []
    tot_bytes = 0
    for f in files_5m + files_1m + buf_files:
        try:
            tot_bytes += f.stat().st_size
        except FileNotFoundError:
            continue

    res = {
        "clean_5m_days": len(files_5m),
        "clean_1m_files": len(files_1m),
        "pending_buffer_chunks": len(buf_files),
        "total_size_mb": round(tot_bytes / (1024 * 1024), 2),
        "last_1m_ts_ms": _LAST_1M_TS or saved.get("last_1m_ts_ms", 0),
        "last_5m_ts_ms": _LAST_5M_TS or saved.get("last_5m_ts_ms", 0),
        "last_4h_backfill_ts_ms": _LAST_4H_BACKFILL_TS or saved.get("last_4h_backfill_ts_ms", 0),
        "backfill_running": _BACKFILL_RUNNING,
        "high_freq_syms": get_high_freq_syms(),
        "last_backfill_summary": saved.get("last_backfill_summary"),
    }
    with _STATUS_CACHE_LOCK:
        _STORAGE_STATUS_CACHE = (now_m, dict(res))
    return res


def _warm_load_recent_oi_ring(hours: int = 7) -> int:
    """Hydrate _MEM_5M_TOTALS from recent clean+buffer 5m Parquet (single-flight + low-RAM DuckDB)."""
    global _RING_WARMED
    if _RING_WARMED:
        return 0
    with _RING_WARM_LOCK:
        if _RING_WARMED:
            return 0
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - hours * 3_600_000
        s = get_settings()
        d0 = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).date()
        d1 = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).date()

        def _list_files() -> list[str]:
            flist: list[str] = []
            cur = d0
            while cur <= d1:
                ds = cur.strftime("%Y-%m-%d")
                cf = s.clean_dir / "multi_oi" / "granularity=5m" / f"date={ds}.parquet"
                if cf.exists():
                    flist.append(str(cf))
                bd = s.buffer_dir / "multi_oi" / "5m" / f"date={ds}"
                if bd.exists():
                    flist.extend(str(p) for p in sorted(bd.glob("chunk_*.parquet")))
                cur += timedelta(days=1)
            return flist

        grouped: dict[str, dict[int, dict[str, float]]] = defaultdict(lambda: defaultdict(dict))
        for attempt in range(2):
            files = _list_files()
            if not files:
                with _LOCK:
                    _RING_WARMED = True
                return 0
            con = None
            try:
                with _DUCKDB_READ_SEM:
                    os.makedirs("/tmp/duckdb_oimon", exist_ok=True)
                    con = duckdb.connect()
                    con.execute("SET memory_limit='96MB'; SET threads=1; SET preserve_insertion_order=false; SET temp_directory='/tmp/duckdb_oimon';")
                    cur_q = con.execute(
                        f"""
                        SELECT symbol, CAST(FLOOR(ts_utc_ms / 300000) * 300000 AS BIGINT) AS bts,
                               exchange, arg_max(oi_coin * ({_OI_SIDE_FACTOR_SQL}), ts_utc_ms) AS oi_coin
                        FROM read_parquet(?, union_by_name=true)
                        WHERE ts_utc_ms >= ? AND oi_coin > 0
                        GROUP BY symbol, bts, exchange
                        ORDER BY symbol, bts ASC
                        """,
                        [files, start_ms],
                    )
                    while True:
                        chunk = cur_q.fetchmany(4000)
                        if not chunk:
                            break
                        for sym, bts, venue, oi_c in chunk:
                            if sym and venue and oi_c and float(oi_c) > 0:
                                grouped[str(sym).upper()][int(bts)][str(venue).lower()] = float(oi_c)
                break
            except Exception as exc:
                msg = str(exc)
                if attempt == 0 and ("No files found" in msg or "Cannot open file" in msg or isinstance(exc, FileNotFoundError)):
                    grouped.clear()
                    continue
                logger.warning("Warm-load 5m OI ring failed: %s", exc)
                with _LOCK:
                    _RING_WARMED = True
                return 0
            finally:
                if con is not None:
                    con.close()

        loaded_syms = 0
        with _LOCK:
            for sym, ts_map in grouped.items():
                existing = list(_MEM_5M_TOTALS.get(sym) or [])
                merged: dict[int, dict[str, float]] = dict(ts_map)
                for ts_e, vmap_e in existing:
                    bts = (ts_e // 300_000) * 300_000
                    merged.setdefault(bts, {}).update(vmap_e)
                dq = deque(maxlen=84)
                for bts in sorted(merged.keys())[-84:]:
                    dq.append((bts, merged[bts]))
                _MEM_5M_TOTALS[sym] = dq
                loaded_syms += 1
            _RING_WARMED = True
        logger.info("Warm-loaded 5m OI ring buffer from Parquet: %d symbols (%dh window)", loaded_syms, hours)
        return loaded_syms


def get_recent_oi_changes() -> dict[str, dict[str, Any]]:
    """Compute apples-to-apples 15m / 1h / 4h OI % changes with actual elapsed span & venue coverage metadata (P2-7)."""
    global _RECENT_OI_CHG_CACHE
    if not _RING_WARMED:
        _warm_load_recent_oi_ring(hours=7)

    now_m = time.monotonic()
    if _RECENT_OI_CHG_CACHE[1] and (now_m - _RECENT_OI_CHG_CACHE[0]) < 15.0:
        return _RECENT_OI_CHG_CACHE[1]

    out: dict[str, dict[str, Any]] = {}
    now_ms = int(time.time() * 1000)

    def _calc(pts: list[tuple[int, dict[str, float]]]) -> dict[str, Any]:
        empty_res: dict[str, Any] = {
            "oi_chg_15m_pct": None, "oi_chg_1h_pct": None, "oi_chg_4h_pct": None,
            "oi_chg_15m_meta": None, "oi_chg_1h_meta": None, "oi_chg_4h_meta": None,
        }
        if len(pts) < 2:
            return empty_res
        cur_ts, cur_vmap = pts[-1]
        cur_valid = {vid: float(v) for vid, v in cur_vmap.items() if v is not None and float(v) >= 0.0}
        if not cur_valid:
            return empty_res
        cur_pos_venues = [vid for vid, v in cur_valid.items() if v > 0.0]
        cur_total = sum(cur_valid[vid] for vid in cur_pos_venues)

        def _ago(delta_ms: int) -> tuple[float | None, dict[str, Any] | None]:
            target = cur_ts - delta_ms
            min_elapsed = delta_ms * 0.55
            max_elapsed = delta_ms * 1.65
            best_pct: float | None = None
            best_meta: dict[str, Any] | None = None
            best_score = float("inf")
            n_prev = len(pts) - 1
            for idx in range(n_prev):
                t, prev_vmap = pts[idx]
                elapsed = cur_ts - t
                if elapsed < min_elapsed or elapsed > max_elapsed:
                    continue
                # M4: If a venue is missing in this exact 5m slot (e.g. rolling polling Binance/BingX/Aster),
                # rescue from an adjacent ±1 bucket (<=6 min) before deciding to exclude it.
                eff_prev: dict[str, float] = {
                    k: float(v) for k, v in prev_vmap.items() if v is not None and float(v) >= 0.0
                }
                for vid in cur_pos_venues:
                    if float(eff_prev.get(vid, 0.0) or 0.0) > 0.0:
                        continue
                    best_nb_dt = 360_001
                    best_nb_val = 0.0
                    for nb_i in (idx - 1, idx + 1, idx - 2, idx + 2):
                        if 0 <= nb_i < n_prev:
                            nb_t, nb_map = pts[nb_i]
                            dt_nb = abs(nb_t - t)
                            if dt_nb <= 360_000 and (cur_ts - nb_t) >= min_elapsed * 0.85:
                                nb_v = float(nb_map.get(vid, 0.0) or 0.0)
                                if nb_v > 0.0 and dt_nb < best_nb_dt:
                                    best_nb_dt = dt_nb
                                    best_nb_val = nb_v
                    if best_nb_val > 0.0:
                        eff_prev[vid] = best_nb_val

                prev_total = sum(v for v in eff_prev.values() if v > 0.0)
                if prev_total <= 0:
                    continue
                cur_common = 0.0
                prev_common = 0.0
                common_vids: list[str] = []
                for vid, cur_c in cur_valid.items():
                    prev_c = float(eff_prev.get(vid, 0.0) or 0.0)
                    if prev_c > 0.0 and cur_c >= 0.0:
                        cur_common += cur_c
                        prev_common += prev_c
                        common_vids.append(vid)
                # Require common valid venues to cover >=50% of baseline OI AND >=50% of current OI
                if prev_common <= 0 or prev_common < prev_total * 0.50:
                    continue
                if cur_total > 0 and cur_common < cur_total * 0.50:
                    continue
                diff = abs(t - target)
                if diff < best_score:
                    best_score = diff
                    best_pct = round((cur_common - prev_common) / prev_common * 100.0, 2)
                    actual_min = round(elapsed / 60_000.0, 1)
                    target_min = int(delta_ms // 60_000)
                    # M4: True coverage = min(baseline coverage, current coverage); NEVER report 100.0% if any venue excluded!
                    prev_cov = prev_common / prev_total * 100.0
                    cur_cov = (cur_common / cur_total * 100.0) if cur_total > 0 else 100.0
                    common_set = set(common_vids)
                    excluded_cur = sorted(
                        [v for v in cur_pos_venues if v not in common_set],
                        key=lambda v: -cur_valid[v],
                    )
                    excluded_prev_only = sorted(
                        v for v, pv in eff_prev.items() if pv > 0.0 and v not in common_set
                    )
                    all_excluded = sorted(
                        set(excluded_cur) | set(excluded_prev_only),
                        key=lambda v: -max(
                            (cur_valid.get(v, 0.0) / cur_total) if cur_total > 0 else 0.0,
                            (float(eff_prev.get(v, 0.0) or 0.0) / prev_total) if prev_total > 0 else 0.0,
                        ),
                    )
                    excluded_cur_share = (
                        round(sum(cur_valid[v] for v in excluded_cur) / cur_total * 100.0, 1)
                        if (cur_total > 0 and excluded_cur)
                        else 0.0
                    )
                    excluded_prev_share = (
                        round(sum(float(eff_prev.get(v, 0.0) or 0.0) for v in excluded_prev_only) / prev_total * 100.0, 1)
                        if (prev_total > 0 and excluded_prev_only)
                        else 0.0
                    )
                    excluded_share = max(excluded_cur_share, excluded_prev_share)
                    cov_pct = round(min(prev_cov, cur_cov), 1)
                    union_venue_cnt = len(set(cur_valid.keys()) | {v for v, pv in eff_prev.items() if pv > 0.0})
                    if all_excluded or len(common_vids) < union_venue_cnt:
                        cov_pct = min(cov_pct, 99.9)
                    excluded_major: list[str] = []
                    if excluded_share > 10.0:
                        excluded_major = [
                            v
                            for v in all_excluded
                            if (
                                (cur_total > 0 and (cur_valid.get(v, 0.0) / cur_total * 100.0) >= 10.0)
                                or (prev_total > 0 and (float(eff_prev.get(v, 0.0) or 0.0) / prev_total * 100.0) >= 10.0)
                            )
                        ]
                        if not excluded_major:
                            excluded_major = all_excluded[:3]
                    best_meta = {
                        "actual_minutes": actual_min,
                        "target_minutes": target_min,
                        "common_venues": sorted(common_vids),
                        "common_venue_count": len(common_vids),
                        "total_venue_count": union_venue_cnt,
                        "oi_coverage_pct": cov_pct,
                        "prev_coverage_pct": round(prev_cov, 1),
                        "cur_coverage_pct": round(cur_cov, 1),
                        "excluded_venues": all_excluded,
                        "excluded_cur_share_pct": excluded_share,
                        "excluded_major_venues": excluded_major,
                        "is_fallback_window": abs(elapsed - delta_ms) > (delta_ms * 0.20),
                        "from_ts_ms": int(t),
                        "to_ts_ms": int(cur_ts),
                    }
            return best_pct, best_meta

        p15, m15 = _ago(15 * 60_000)
        p1h, m1h = _ago(60 * 60_000)
        p4h, m4h = _ago(240 * 60_000)
        return {
            "oi_chg_15m_pct": p15,
            "oi_chg_1h_pct": p1h,
            "oi_chg_4h_pct": p4h,
            "oi_chg_15m_meta": m15,
            "oi_chg_1h_meta": m1h,
            "oi_chg_4h_meta": m4h,
        }

    # Snapshot ring buffers quickly under _LOCK, then compute deltas outside _LOCK (N35)
    snap5: dict[str, list[tuple[int, dict[str, float]]]] = {}
    snap1: dict[str, list[dict[str, Any]]] = {}
    with _LOCK:
        for sym, dq5 in _MEM_5M_TOTALS.items():
            if dq5:
                snap5[sym] = list(dq5)
        for sym, dq1 in _MEM_1M.items():
            if dq1:
                snap1[sym] = list(dq1)

    # Fuse pre-merge alias ring buffers into canonical symbols so newly unified stock/crypto venues keep seamless 1h/4h deltas
    canon_aliases: dict[str, list[str]] = {}
    try:
        from quant_hub.api.live_radar import get_full_live_state
        canon_aliases = (get_full_live_state(touch_viewer=False).get("canon_aliases") or {})
    except Exception:
        canon_aliases = {}

    all_ring_syms = set(snap5.keys()) | set(snap1.keys()) | set(canon_aliases.keys())
    for sym in all_ring_syms:
        aliases = [a for a in (canon_aliases.get(sym) or []) if a and a != sym]
        bucket_map: dict[int, dict[str, float]] = {}
        # Load alias venues first, then let canonical symbol override same (ts_bucket, venue)
        for src_sym in [*aliases, sym]:
            if src_sym in snap5:
                for ts_v, vmap in snap5[src_sym]:
                    bts = (int(ts_v) // 300_000) * 300_000
                    dest = bucket_map.setdefault(bts, {})
                    for vid, val in vmap.items():
                        if val is not None and val >= 0.0 and (src_sym == sym or vid not in dest):
                            dest[vid] = float(val)
            if src_sym in snap1:
                for x in snap1[src_sym]:
                    ts_v = int(x["ts_utc_ms"])
                    vmap = {
                        vid: float(q["oi_coin"])
                        for vid, q in (x.get("venues") or {}).items()
                        if q.get("oi_status") == "ok" and float(q.get("oi_coin") or 0.0) >= 0.0
                    }
                    if vmap:
                        dest = bucket_map.setdefault(ts_v, {})
                        for vid, val in vmap.items():
                            if src_sym == sym or vid not in dest:
                                dest[vid] = val
        if not bucket_map:
            continue
        pts = sorted(bucket_map.items(), key=lambda p: p[0])
        if (now_ms - pts[-1][0]) < 3_600_000:
            out[sym] = _calc(pts)

    _RECENT_OI_CHG_CACHE = (now_m, out)
    return out


def query_coin_oi_history(
    sym: str,
    hours: int = 24,
    granularity: str = "5m",
    allowed_venues: set[str] | None = None,
    pmap: dict[str, Any] | None = None,
    smap: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Query clean + buffer Parquet history fused with multi-day native exchange OI & spot price history."""
    sym_u = _norm_sym(sym)
    eff_gran = str(granularity or "auto").strip().lower()
    if eff_gran not in ("auto", "1m", "5m", "15m", "1h", "4h"):
        eff_gran = "auto"
    # Enforce per-granularity window cap to prevent 30d @ 1m DuckDB OOM / huge payloads (N7)
    max_hours_by_gran = {"1m": 24, "5m": 72, "15m": 336, "1h": 720, "4h": 720, "auto": 720}
    hours_clamped = max(1, min(int(hours), max_hours_by_gran.get(eff_gran, 720)))
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - hours_clamped * 3_600_000
    s = get_settings()

    d0 = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).date()
    d1 = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).date()
    days: list[str] = []
    cur = d0
    while cur <= d1:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)

    query_syms: list[str] = [sym_u]
    try:
        from quant_hub.api.live_radar import get_full_live_state
        for alias_s in (get_full_live_state(touch_viewer=False).get("canon_aliases") or {}).get(sym_u) or []:
            au = _norm_sym(alias_s)
            if au and au not in query_syms:
                query_syms.append(au)
    except Exception:
        pass

    def _discover_files(kind: str) -> list[Path]:
        flist: list[Path] = []
        for ds in days:
            if kind == "1m":
                for qsym in query_syms:
                    cf1 = s.clean_dir / "multi_oi" / "granularity=1m" / f"symbol={qsym}" / f"date={ds}.parquet"
                    if cf1.exists():
                        flist.append(cf1)
                    bd1 = s.buffer_dir / "multi_oi" / "1m" / f"symbol={qsym}" / f"date={ds}"
                    if bd1.exists():
                        flist.extend(sorted(bd1.glob("chunk_*.parquet")))
            else:
                cf5 = s.clean_dir / "multi_oi" / "granularity=5m" / f"date={ds}.parquet"
                if cf5.exists():
                    flist.append(cf5)
                bd5 = s.buffer_dir / "multi_oi" / "5m" / f"date={ds}"
                if bd5.exists():
                    flist.extend(sorted(bd5.glob("chunk_*.parquet")))
        return flist

    def _read_bucketed(kind: str, b_ms: int) -> list[dict[str, Any]]:
        eff_b_ms = max(int(b_ms), 60_000)
        sym_ph = ", ".join("?" for _ in query_syms)
        for attempt in range(2):
            file_list = _discover_files(kind)
            if not file_list:
                return []
            out_r: list[dict[str, Any]] = []
            con = None
            try:
                with _DUCKDB_READ_SEM:
                    os.makedirs("/tmp/duckdb_oimon", exist_ok=True)
                    con = duckdb.connect()
                    con.execute("SET memory_limit='96MB'; SET threads=1; SET preserve_insertion_order=false; SET temp_directory='/tmp/duckdb_oimon';")
                    f_sql = ", ".join(f"'{p.as_posix().replace(chr(39), chr(39)*2)}'" for p in file_list)
                    if len(query_syms) == 1:
                        sql = f"""
                            SELECT
                                CAST((ts_utc_ms // {eff_b_ms}) * {eff_b_ms} AS BIGINT) AS b_ts,
                                exchange,
                                AVG(NULLIF(oi_coin, 0) * ({_OI_SIDE_FACTOR_SQL})) AS oi_coin,
                                AVG(NULLIF(oi_usd, 0) * ({_OI_SIDE_FACTOR_SQL})) AS oi_usd,
                                AVG(NULLIF(implied_price, 0)) AS implied_price,
                                AVG(NULLIF(last_price, 0)) AS last_price,
                                AVG(NULLIF(spot_price, 0)) AS spot_price,
                                AVG(basis_bps) FILTER (WHERE basis_bps IS NOT NULL AND NOT isnan(basis_bps)) AS basis_bps,
                                AVG(funding_rate) FILTER (WHERE funding_rate IS NOT NULL AND NOT isnan(funding_rate)) AS funding_rate
                            FROM read_parquet([{f_sql}], hive_partitioning=false, union_by_name=true)
                            WHERE symbol = ? AND ts_utc_ms >= ?
                            GROUP BY b_ts, exchange
                            ORDER BY b_ts ASC, exchange ASC
                        """
                        params_q = [sym_u, start_ms]
                    else:
                        # Prefer canonical symbol rows per (bucket, exchange); seamlessly fill pre-merge alias venues (e.g. SKHYNIXSTOCK)
                        sql = f"""
                            SELECT
                                CAST((ts_utc_ms // {eff_b_ms}) * {eff_b_ms} AS BIGINT) AS b_ts,
                                exchange,
                                COALESCE(
                                    AVG(NULLIF(oi_coin, 0) * ({_OI_SIDE_FACTOR_SQL})) FILTER (WHERE symbol = ?),
                                    AVG(NULLIF(oi_coin, 0) * ({_OI_SIDE_FACTOR_SQL}))
                                ) AS oi_coin,
                                COALESCE(
                                    AVG(NULLIF(oi_usd, 0) * ({_OI_SIDE_FACTOR_SQL})) FILTER (WHERE symbol = ?),
                                    AVG(NULLIF(oi_usd, 0) * ({_OI_SIDE_FACTOR_SQL}))
                                ) AS oi_usd,
                                COALESCE(
                                    AVG(NULLIF(implied_price, 0)) FILTER (WHERE symbol = ?),
                                    AVG(NULLIF(implied_price, 0))
                                ) AS implied_price,
                                COALESCE(
                                    AVG(NULLIF(last_price, 0)) FILTER (WHERE symbol = ?),
                                    AVG(NULLIF(last_price, 0))
                                ) AS last_price,
                                COALESCE(
                                    AVG(NULLIF(spot_price, 0)) FILTER (WHERE symbol = ?),
                                    AVG(NULLIF(spot_price, 0))
                                ) AS spot_price,
                                COALESCE(
                                    AVG(basis_bps) FILTER (WHERE symbol = ? AND basis_bps IS NOT NULL AND NOT isnan(basis_bps)),
                                    AVG(basis_bps) FILTER (WHERE basis_bps IS NOT NULL AND NOT isnan(basis_bps))
                                ) AS basis_bps,
                                COALESCE(
                                    AVG(funding_rate) FILTER (WHERE symbol = ? AND funding_rate IS NOT NULL AND NOT isnan(funding_rate)),
                                    AVG(funding_rate) FILTER (WHERE funding_rate IS NOT NULL AND NOT isnan(funding_rate))
                                ) AS funding_rate
                            FROM read_parquet([{f_sql}], hive_partitioning=false, union_by_name=true)
                            WHERE symbol IN ({sym_ph}) AND ts_utc_ms >= ?
                            GROUP BY b_ts, exchange
                            ORDER BY b_ts ASC, exchange ASC
                        """
                        params_q = [sym_u] * 7 + list(query_syms) + [start_ms]
                    cur_q = con.execute(sql, params_q)
                    while True:
                        chunk = cur_q.fetchmany(2000)
                        if not chunk:
                            break
                        for r in chunk:
                            out_r.append(
                                {
                                    "ts": int(r[0]),
                                    "exchange": str(r[1]),
                                    "oi_coin": _f(r[2]),
                                    "oi_usd": _f(r[3]),
                                    "implied_price": _f(r[4]),
                                    "last_price": _f(r[5]),
                                    "spot_price": _f(r[6]),
                                    "basis_bps": _f(r[7]) if r[7] is not None and math.isfinite(float(r[7])) else None,
                                    "funding_pct": round(_f(r[8]) * 100.0, 4) if r[8] is not None and math.isfinite(float(r[8])) else None,
                                }
                            )
                return out_r
            except Exception as exc:
                msg = str(exc)
                # Retry once if compaction unlinked a chunk mid-read (N26)
                if attempt == 0 and ("No files found" in msg or "Cannot open file" in msg or isinstance(exc, FileNotFoundError)):
                    continue
                logger.warning("query_coin_oi_history failed for %s: %s", sym_u, exc)
                return []
            finally:
                if con is not None:
                    con.close()
        return []

    spot_period_override: str | None = None
    if eff_gran in ("15m", "1h", "4h") or (eff_gran == "auto" and hours_clamped > 12):
        # Explicit 15m/1h/4h OR auto multi-day (>12h): fuse native exchange OI history + local Parquet bucketed to same interval
        p_ovr = eff_gran if eff_gran in ("15m", "1h", "4h") else None
        api_rows, bucket_ms, gran_used = _fetch_multiday_hist_cached(sym_u, hours_clamped, pmap, period_override=p_ovr)
        spot_period_override = gran_used
        disk_rows = _read_bucketed("5m", bucket_ms)
        merged_map: dict[tuple[int, str], dict[str, Any]] = {}
        for r in api_rows:
            if r["ts"] >= start_ms:
                merged_map[(r["ts"], r["exchange"])] = r
        for r in disk_rows:
            if r["ts"] >= start_ms:
                merged_map[(r["ts"], r["exchange"])] = r
        raw_rows = list(merged_map.values())
    elif eff_gran == "1m" or (eff_gran == "auto" and hours_clamped <= 12):
        raw_1m = _read_bucketed("1m", 60_000)
        raw_5m = _read_bucketed("5m", 300_000)
        earliest_by_ex: dict[str, int] = {}
        for r in raw_5m:
            ex = r["exchange"]
            if ex not in earliest_by_ex or r["ts"] < earliest_by_ex[ex]:
                earliest_by_ex[ex] = r["ts"]
        hist_candidates = [v for v in HIST_OI_VENUES if (allowed_venues is None or v in allowed_venues) and (not pmap or v in pmap)]
        needs_api = any(earliest_by_ex.get(v, now_ms) > start_ms + 30 * 60_000 for v in hist_candidates)
        if needs_api:
            api_5m, _, _ = _fetch_multiday_hist_cached(sym_u, hours_clamped, pmap, period_override="5m")
            existing_5m = {(r["ts"], r["exchange"]) for r in raw_5m}
            for r in api_5m:
                if r["ts"] >= start_ms and (r["ts"], r["exchange"]) not in existing_5m:
                    raw_5m.append(r)
        spot_period_override = "5m"
        # Only drop a 5m point if a same-exchange 1m point exists within +-5 min (N28)
        ts_1m_by_ex: dict[str, list[int]] = defaultdict(list)
        for r in raw_1m:
            ts_1m_by_ex[r["exchange"]].append(int(r["ts"]))
        for ex_ts in ts_1m_by_ex.values():
            ex_ts.sort()

        def _has_near_1m(ex: str, ts_val: int) -> bool:
            arr = ts_1m_by_ex.get(ex)
            if not arr:
                return False
            idx = bisect.bisect_left(arr, ts_val)
            if idx < len(arr) and abs(arr[idx] - ts_val) <= 300_000:
                return True
            if idx > 0 and abs(arr[idx - 1] - ts_val) <= 300_000:
                return True
            return False

        stitched_5m = [r for r in raw_5m if not _has_near_1m(r["exchange"], int(r["ts"]))]
        if raw_1m and stitched_5m:
            raw_rows = stitched_5m + raw_1m
            gran_used = "5m+1m"
            bucket_ms = 60_000
        elif raw_1m:
            raw_rows = raw_1m
            gran_used = "1m"
            bucket_ms = 60_000
        else:
            raw_rows = raw_5m
            gran_used = "5m"
            bucket_ms = 300_000
    else:
        # Explicit 5m across any window
        spot_period_override = "5m"
        raw_5m = _read_bucketed("5m", 300_000)
        api_5m, _, _ = _fetch_multiday_hist_cached(sym_u, hours_clamped, pmap, period_override="5m")
        merged_5m: dict[tuple[int, str], dict[str, Any]] = {}
        for r in api_5m:
            if r["ts"] >= start_ms:
                merged_5m[(r["ts"], r["exchange"])] = r
        for r in raw_5m:
            if r["ts"] >= start_ms:
                merged_5m[(r["ts"], r["exchange"])] = r
        raw_rows = list(merged_5m.values())
        gran_used = "5m"
        bucket_ms = 300_000

    # Overlay recent in-memory 1m ring points
    with _LOCK:
        mem_pts = list(_MEM_1M.get(sym_u) or [])
    if mem_pts and (hours_clamped <= 12 or not raw_rows):
        existing_keys = {(r["ts"], r["exchange"]) for r in raw_rows}
        for mp in mem_pts:
            b_ts = (int(mp["ts_utc_ms"]) // bucket_ms) * bucket_ms
            if b_ts < start_ms:
                continue
            for vid, vdata in (mp.get("venues") or {}).items():
                if (b_ts, vid) in existing_keys:
                    continue
                oi_c = _f(vdata.get("oi_coin"))
                oi_u = _f(vdata.get("oi_usd"))
                if oi_c <= 0:
                    continue
                fp_raw = vdata.get("funding_pct")
                raw_rows.append(
                    {
                        "ts": b_ts,
                        "exchange": vid,
                        "oi_coin": oi_c,
                        "oi_usd": oi_u,
                        "implied_price": (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else _f(vdata.get("last")),
                        "last_price": _f(vdata.get("last")),
                        "spot_price": _f(vdata.get("spot")),
                        "basis_bps": _f(vdata.get("basis_bps")) if vdata.get("spot", 0) > 0 else None,
                        "funding_pct": _f(fp_raw) if fp_raw is not None else None,
                    }
                )

    # Also overlay current live snapshot as the latest anchor point so every live exchange (incl. BingX/HTX/Aster) is visible immediately
    if pmap:
        live_b_ts = (now_ms // bucket_ms) * bucket_ms
        existing_live = {(r["ts"], r["exchange"]) for r in raw_rows}
        for vid, q in pmap.items():
            if allowed_venues is not None and vid not in allowed_venues:
                continue
            if str(q.get("oiStatus") or "ok") in ("stale", "missing"):
                continue
            oi_c = _f(q.get("oiCoin"))
            oi_u = _f(q.get("oiU"))
            if oi_c <= 0 or (live_b_ts, vid) in existing_live:
                continue
            px = _f(q.get("last"))
            raw_rows.append(
                {
                    "ts": live_b_ts,
                    "exchange": vid,
                    "oi_coin": oi_c,
                    "oi_usd": oi_u,
                    "implied_price": (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else px,
                    "last_price": px,
                    "spot_price": 0.0,
                    "basis_bps": None,
                    "funding_pct": _f(q.get("fundingPct")),
                }
            )

    # Aggregate into aligned timeline buckets
    by_ts: dict[int, dict[str, Any]] = {}
    venues_seen: set[str] = set()
    for r in raw_rows:
        t = r["ts"]
        ex = r["exchange"]
        if allowed_venues is not None and ex not in allowed_venues:
            continue
        if r["oi_coin"] <= 0:
            continue
        venues_seen.add(ex)
        slot = by_ts.setdefault(t, {"ts": t, "venues": {}})
        slot["venues"][ex] = {
            "oi_coin": round(r["oi_coin"], 4),
            "oi_usd": round(r["oi_usd"], 2),
            "price": round(r["last_price"] or r["implied_price"], 8),
            "spot": round(r["spot_price"], 8),
            "basis_bps": round(r["basis_bps"], 1) if r["basis_bps"] is not None else None,
            "funding_pct": r["funding_pct"],
        }

    # M1: Fetch continuous historical transferable spot consensus prices (excludes closed-D/W stranded island spots!)
    from quant_hub.api.oi_monitor import get_dw_bulk_snapshot, is_gate_synthetic_spot, is_non_crypto_rwa
    dw_sym_map = get_dw_bulk_snapshot().get(sym_u) or {}
    closed_dw_venues = {
        vid for vid, rlist in dw_sym_map.items()
        if rlist and not any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist)
    }
    open_spot_venues = [
        sv for sv, sq in (smap or {}).items()
        if _f(sq.get("last")) > 0 and sv not in closed_dw_venues
    ]
    open_spot_set = set(open_spot_venues)
    all_spots_stranded = bool(smap) and bool(closed_dw_venues) and not open_spot_venues
    no_real_spot_rwa = (not smap) and (is_non_crypto_rwa(sym_u) or is_gate_synthetic_spot(sym_u))
    spot_hist_map, spot_b_ms = ({}, 300_000) if (no_real_spot_rwa or all_spots_stranded) else _fetch_spot_min_history_cached(
        sym_u, hours_clamped, smap, period_override=spot_period_override, dw_venues_map=dw_sym_map
    )
    last_spot_hist: tuple[int, float] | None = None

    timeline: list[dict[str, Any]] = []
    ffill_limit_ms = max(bucket_ms * 3, 360_000) if gran_used == "5m+1m" else (bucket_ms * 2)
    last_known: dict[str, dict[str, Any]] = {}
    for t in sorted(by_ts.keys()):
        vmap = by_ts[t]["venues"]
        for ex, vd in vmap.items():
            last_known[ex] = {**vd, "_ts": t}
        tot_coin = 0.0
        tot_usd = 0.0
        pxs = []
        spots = []
        bases = []
        fundings = []
        merged_v: dict[str, Any] = {}
        for ex in sorted(venues_seen):
            cur_v = vmap.get(ex)
            is_ffilled = False
            if cur_v is None:
                lk = last_known.get(ex)
                if lk and (t - lk["_ts"]) <= ffill_limit_ms:
                    cur_v = {k: v for k, v in lk.items() if k != "_ts"}
                    cur_v["ffilled"] = True
                    is_ffilled = True
            if cur_v:
                if not is_ffilled:
                    cur_v = dict(cur_v)
                    cur_v["ffilled"] = False
                merged_v[ex] = cur_v
                tot_coin += cur_v["oi_coin"]
                tot_usd += cur_v["oi_usd"]
                if cur_v["price"] > 0:
                    pxs.append(cur_v["price"])
                if (not no_real_spot_rwa and not all_spots_stranded) and (
                    (ex in open_spot_set) if open_spot_set else (ex not in closed_dw_venues)
                ):
                    if cur_v["spot"] > 0:
                        spots.append(cur_v["spot"])
                    if cur_v["basis_bps"] is not None:
                        bases.append(cur_v["basis_bps"])
                if cur_v["funding_pct"] is not None:
                    fundings.append(cur_v["funding_pct"])
        avg_px = (tot_usd / tot_coin) if (tot_coin > 0 and tot_usd > 0) else (sum(pxs) / len(pxs) if pxs else 0.0)
        pxs_sorted = sorted(pxs)
        med_px = pxs_sorted[len(pxs_sorted) // 2] if pxs_sorted else avg_px
        max_px = pxs_sorted[-1] if pxs_sorted else avg_px
        min_px = pxs_sorted[0] if pxs_sorted else avg_px

        # M1: Prefer transferable spot consensus history so EVAA/ACE charts are never stretched by old 20,000bp island-spot spikes
        sh_px: float | None = None
        if spot_hist_map and not no_real_spot_rwa and not all_spots_stranded:
            sb_ts = (t // spot_b_ms) * spot_b_ms
            sh_px = spot_hist_map.get(sb_ts)
            if sh_px and sh_px > 0:
                last_spot_hist = (sb_ts, sh_px)
            elif last_spot_hist and (sb_ts - last_spot_hist[0]) <= spot_b_ms * 2:
                sh_px = last_spot_hist[1]

        ref_sp = 0.0
        if sh_px and sh_px > 0 and (med_px <= 0 or 0.04 <= (sh_px / med_px) <= 25.0):
            ref_sp = sh_px
        elif not all_spots_stranded and not no_real_spot_rwa:
            # Sanity-filter Parquet spots against perp consensus (0.04x..25x) and take median (not min!)
            if med_px > 0:
                spots = [sp for sp in spots if 0.04 <= (sp / med_px) <= 25.0]
            if spots:
                sp_s = sorted(spots)
                n_sp = len(sp_s)
                ref_sp = sp_s[n_sp // 2] if (n_sp % 2 == 1) else ((sp_s[n_sp // 2 - 1] + sp_s[n_sp // 2]) / 2.0)

        if ref_sp > 0 and med_px > 0:
            max_basis_val = (med_px - ref_sp) / ref_sp * 10000.0
        elif all_spots_stranded and len(pxs_sorted) >= 2 and min_px > 0:
            # All spot venues have closed D/W (e.g. ACE migration): show honest cross-perp spread instead of stranded spot
            max_basis_val = (max_px - min_px) / min_px * 10000.0
        elif not all_spots_stranded and bases:
            b_s = sorted(bases)
            max_basis_val = b_s[len(b_s) // 2]
        elif no_real_spot_rwa and len(pxs_sorted) >= 2 and min_px > 0:
            max_basis_val = (max_px - min_px) / min_px * 10000.0
        else:
            max_basis_val = None
        timeline.append(
            {
                "ts": t,
                "total_oi_coin": round(tot_coin, 2),
                "total_oi_usd": round(tot_usd, 2),
                "implied_price": round(avg_px, 8),
                "max_perp_price": round(max_px, 8),
                "min_spot_price": round(ref_sp, 8),
                "ref_spot_price": round(ref_sp, 8),
                "max_basis_bps": round(max_basis_val, 1) if max_basis_val is not None else None,
                "max_funding_pct": round(max(fundings), 4) if fundings else None,
                "min_funding_pct": round(min(fundings), 4) if fundings else None,
                "venues": merged_v,
            }
        )

    # Identify venues covering the full window continuously vs live-recorded-only venues (prevents fake cliff jumps!)
    consistent_venues: list[str] = []
    live_only_venues: list[str] = []
    live_only_since_ms: int | None = None
    if timeline:
        t_first, t_last = timeline[0]["ts"], timeline[-1]["ts"]
        span_ms = max(t_last - t_first, 1)
        n_pts = len(timeline)
        for ex in sorted(venues_seen):
            ex_ts = [p["ts"] for p in timeline if ex in p["venues"]]
            if not ex_ts:
                continue
            cov_ratio = len(ex_ts) / n_pts
            starts_early = (ex_ts[0] - t_first) <= span_ms * 0.18
            if cov_ratio >= 0.72 and starts_early:
                consistent_venues.append(ex)
            else:
                live_only_venues.append(ex)
                if live_only_since_ms is None or ex_ts[0] < live_only_since_ms:
                    live_only_since_ms = ex_ts[0]
        if not consistent_venues:
            consistent_venues = sorted(venues_seen)
            live_only_venues = []
            live_only_since_ms = None

        c_set = set(consistent_venues)
        all_set = set(venues_seen)
        for p in timeline:
            vm = p["venues"]
            if c_set.issubset(vm.keys()):
                p["consistent_oi_coin"] = round(sum(vm[v]["oi_coin"] for v in consistent_venues), 2)
                p["consistent_oi_usd"] = round(sum(vm[v]["oi_usd"] for v in consistent_venues), 2)
            else:
                p["consistent_oi_coin"] = None
                p["consistent_oi_usd"] = None
            if live_only_venues and all_set.issubset(vm.keys()):
                p["full_oi_coin"] = round(sum(vm[v]["oi_coin"] for v in all_set), 2)
                p["full_oi_usd"] = round(sum(vm[v]["oi_usd"] for v in all_set), 2)
            else:
                p["full_oi_coin"] = None
                p["full_oi_usd"] = None

    if len(timeline) > 500:
        step = max(1, len(timeline) // 450)
        timeline = timeline[::step] + ([timeline[-1]] if timeline[-1] != timeline[::step][-1] else [])

    # P2-7: Transparent per-venue observed vs forward-filled coverage & consistent-line gap counts
    n_final = len(timeline)
    venue_coverage: dict[str, dict[str, Any]] = {}
    for ex in sorted(venues_seen):
        obs_ts = [p["ts"] for p in timeline if ex in p["venues"] and not p["venues"][ex].get("ffilled")]
        ff_ts = [p["ts"] for p in timeline if ex in p["venues"] and p["venues"][ex].get("ffilled")]
        all_ex_ts = [p["ts"] for p in timeline if ex in p["venues"]]
        venue_coverage[ex] = {
            "observed_points": len(obs_ts),
            "ffilled_points": len(ff_ts),
            "valid_points": len(all_ex_ts),
            "total_points": n_final,
            "missing_points": max(0, n_final - len(all_ex_ts)),
            "coverage_pct": round(len(all_ex_ts) / n_final * 100.0, 1) if n_final > 0 else 0.0,
            "observed_pct": round(len(obs_ts) / n_final * 100.0, 1) if n_final > 0 else 0.0,
            "first_ts_ms": all_ex_ts[0] if all_ex_ts else None,
            "last_ts_ms": all_ex_ts[-1] if all_ex_ts else None,
        }
    consistent_valid_pts = sum(1 for p in timeline if p.get("consistent_oi_coin") is not None)
    consistent_missing_pts = max(0, n_final - consistent_valid_pts)

    gran_downgraded = bool(eff_gran == "1m" and gran_used not in ("1m", "5m+1m"))
    gran_note = (
        "请求 1m，但该标的未加入 1m 高频录制池或暂无 1m 落盘，当前自动降级返回 5m 粒度"
        if gran_downgraded
        else ""
    )

    return {
        "sym": sym_u,
        "requested_granularity": eff_gran,
        "granularity": gran_used,
        "granularity_downgraded": gran_downgraded,
        "granularity_note": gran_note,
        "hours": hours_clamped,
        "venues": sorted(venues_seen),
        "consistent_venues": consistent_venues,
        "live_only_venues": live_only_venues,
        "live_only_since_ms": live_only_since_ms,
        "hist_api_venues": list(HIST_OI_VENUES),
        "oi_basis_mode": "single_sided",
        "oi_cutover_ms": get_single_sided_cutover_ms(),
        "venue_coverage": venue_coverage,
        "consistent_valid_points": consistent_valid_pts,
        "consistent_missing_points": consistent_missing_pts,
        "count": n_final,
        "points": timeline,
    }


# ---------------------------------------------------------------------------
# Background Daemon Thread (started automatically inside quant-api or standalone)
# ---------------------------------------------------------------------------

def _collector_loop() -> None:
    logger.info("OI Anomaly Persistent Collector loop started (1m HF / 5m Full / 4h Backfill)")
    # Sync initial high-freq list into live_radar
    try:
        from quant_hub.api.live_radar import set_high_freq_oi_syms
        set_high_freq_oi_syms(set(get_high_freq_syms()))
    except Exception:
        pass

    _warm_load_recent_oi_ring(hours=7)
    time.sleep(6.0)  # Let live_radar complete initial warm snapshot

    # Restore last_compact & last_4h from status file and delay heavy boot jobs (N10)
    boot_m = time.monotonic()
    now_wall_ms = int(time.time() * 1000)
    saved_st: dict[str, Any] = {}
    try:
        sp = _status_file()
        if sp.exists():
            saved_st = json.loads(sp.read_text(encoding="utf-8")) or {}
    except Exception:
        saved_st = {}
    prev_compact_ms = int(saved_st.get("last_compact_ts_ms") or 0)
    prev_4h_ms = int(saved_st.get("last_4h_backfill_ts_ms") or 0)
    if prev_compact_ms > 0 and (now_wall_ms - prev_compact_ms) < 1_800_000:
        last_compact = boot_m - max(0.0, (now_wall_ms - prev_compact_ms) / 1000.0)
    else:
        last_compact = boot_m - 1800.0 + 120.0  # Wait >=120s after boot
    if prev_4h_ms > 0 and (now_wall_ms - prev_4h_ms) < 14_400_000:
        last_4h = boot_m - max(0.0, (now_wall_ms - prev_4h_ms) / 1000.0)
    else:
        last_4h = boot_m - 14400.0 + 300.0  # Wait >=300s after boot

    last_1m = 0.0
    last_5m = 0.0
    last_alert_eval = 0.0
    last_cleanup = boot_m

    while True:
        now = time.monotonic()
        try:
            # 1. Every 60s: 1m High-Freq capture
            if now - last_1m >= 60.0:
                last_1m = now
                n1 = capture_live_1m_once()
                if n1 > 0:
                    _write_status_file()

            # 2. Every 300s (5m): Full-Market OI snapshot
            if now - last_5m >= 300.0:
                last_5m = now
                n5 = capture_live_5m_once()
                logger.debug("Captured 5m full-market OI snapshot: %d rows", n5)
                _write_status_file()

            # 3. Every 60s: Evaluate OI anomaly Feishu alerts
            if now - last_alert_eval >= 60.0:
                last_alert_eval = now
                try:
                    from quant_hub.api.oi_monitor import run_oi_anomaly_alert_check
                    run_oi_anomaly_alert_check()
                except Exception as exc:
                    logger.debug("OI alert check err: %s", exc)

            # 4. Every 30m (or every 120s while draining a backlog): Compact up to 4 batches gently
            if now - last_compact >= 1800.0:
                comp_res = compact_multi_oi_buffers(max_batches_per_pass=4)
                last_compact = (now - 1680.0) if comp_res.get("more_pending") else now
                _write_status_file()

            # 5. Every 4h (14400s): Pull last 8 hours of native 5m OI history across exchanges
            if (now - last_4h) >= 14400.0:
                last_4h = now
                threading.Thread(
                    target=run_4h_backfill_cycle,
                    kwargs={"max_coins": 160},
                    daemon=True,
                    name="oi-4h-backfill",
                ).start()

            # 6. Every 24h: Prune clean 1m Parquet files older than 35 days (N35)
            if (now - last_cleanup) >= 86400.0:
                last_cleanup = now
                try:
                    removed = _cleanup_old_1m_parquet(retain_days=35)
                    if removed > 0:
                        logger.info("Cleaned %d old 1m Parquet files (>35d)", removed)
                except Exception:
                    pass
        except Exception as exc:
            logger.warning("OI collector cycle error: %s", exc)

        time.sleep(10.0)


def ensure_oi_collector_started() -> None:
    global _DAEMON_STARTED
    with _LOCK:
        if _DAEMON_STARTED:
            return
        _DAEMON_STARTED = True
    t = threading.Thread(target=_collector_loop, daemon=True, name="oi-anomaly-collector")
    t.start()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [oi_collector] %(message)s")
    parser = argparse.ArgumentParser(description="Multi-exchange OI persistent collector")
    parser.add_argument("--daemon", action="store_true", help="Run continuous 1m/5m/4h collector loop")
    parser.add_argument("--backfill-now", action="store_true", help="Run one immediate 4h/8h history backfill")
    parser.add_argument("--max-coins", type=int, default=160)
    args = parser.parse_args()

    if args.backfill_now:
        res = run_4h_backfill_cycle(max_coins=args.max_coins)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return

    if args.daemon:
        _collector_loop()
    else:
        n1 = capture_live_1m_once()
        n5 = capture_live_5m_once()
        comp = compact_multi_oi_buffers()
        print(json.dumps({"captured_1m": n1, "captured_5m": n5, **comp}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
