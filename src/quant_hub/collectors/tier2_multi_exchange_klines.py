"""Tier-2 Multi-Exchange & On-Chain DEX 1d + 1m K-line Backfill Engine.

Covers all finalized Tier-2 venues across our ~600+ coin target universe
(CoinGecko Top 300 + All Binance Futures coins + venue-flagship tokens),
ordered strictly by Market Cap & 24h Volume priority (BTC -> ETH -> SOL -> ...):

1. CEXs:
   - OKX (`exchange=okx`, `perp` + `spot`): REST 1Dutc + Bulk Monthly CDN `.zip` (`static.okx.com`) for 1m
   - Bybit (`exchange=bybit`, `perp` + `spot`): V5 `/v5/market/kline` (1,000 bars/call)
   - Gate.io (`exchange=gate`, `perp` + `spot`): V4 REST 1d + Direct CDN `.csv.gz` (`download.gatedata.org`) for perp 1m & REST 1,000 bars/call for spot 1m
   - Bitget (`exchange=bitget`, `perp` + `spot`): V2 `candles` + `history-candles`
   - MEXC (`exchange=mexc`, `perp` + `spot`): Futures V1 (2,000 bars/call) + Spot V3 (1,000 bars/call)
   - Coinbase (`exchange=coinbase`, `perp` + `spot`): Exchange Spot + Brokerage INTX Perpetuals
   - Deribit (`exchange=deribit`, `perp`): TradingView Chart Data (5,000+ bars/call, all linear & inverse perps)
2. On-Chain CLOB & Pool DEXs:
   - Hyperliquid (`exchange=hyperliquid`, `perp`): `candleSnapshot` (5,000 bars/call)
   - dYdX v4 (`exchange=dydx`, `perp`): Indexer v4 `candles/perpetualMarkets` (1,000 bars/call)
   - GMX v2 (`exchange=gmx`, `perp`): Official `arbitrum-api.gmxinfra.io/prices/candles`
   - Uniswap, PancakeSwap, Curve, Aerodrome, Raydium/Orca/Meteora, Jupiter (`exchange=uniswap|pancakeswap|curve|aerodrome|raydium|jupiter`):
     GeckoTerminal v2 Pool OHLCV (`day` + `minute`, rate-limit paced at 2.4s/req)

Execution Strategy:
- Phase 2A (`t2_all_1d`): Finishes ALL venues' `1d` Daily K-lines FIRST in parallel across venues,
  recording exact `[min_ts_ms, max_ts_ms]` per instrument so Phase 2B never wastes pre-listing calls.
- Phase 2B (`t2_*_1m`): Runs independent per-venue `1m` pipelines concurrently (bounded by semaphore=5
  to keep peak RAM < 380 MB on the 8GB NAS), flushing atomic `year={YYYY}.parquet` files.
"""

from __future__ import annotations

import gc
import gzip
import io
import json
import logging
import os
import re
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [tier2_klines] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("tier2_klines")

MANIFEST_PATH = Path(__file__).with_name("crypto_universe_manifest.json")
CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
MIN_HISTORY_MS = int(datetime(2017, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)


class _RateLimiter:
    """Lock-free-sleep token pacer keeping multi-thread workers strictly below official exchange RPS limits."""

    def __init__(self, max_rps: float) -> None:
        self.min_interval = 1.0 / max(0.1, max_rps)
        self._lock = threading.Lock()
        self._next_t = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next_t:
                wait = self._next_t - now
                self._next_t += self.min_interval
            else:
                wait = 0.0
                self._next_t = now + self.min_interval
        if wait > 0:
            time.sleep(wait)


_LIMITERS: dict[str, _RateLimiter] = {
    "bybit": _RateLimiter(24.0),       # Official public limit: 120 req/s (80% safety margin)
    "bitget": _RateLimiter(4.3),       # Per-IP per-market history-candles limit: 5 req/s
    "coinbase": _RateLimiter(7.8),     # Official public limit: 10 req/s  (22% safety margin)
    "deribit": _RateLimiter(12.0),     # Official public limit: 20 req/s  (40% safety margin)
    "dydx": _RateLimiter(7.5),         # Official public limit: 10 req/s  (25% safety margin)
    "hyperliquid": _RateLimiter(6.0),  # Polite 6 req/s
    "gecko": _RateLimiter(0.42),       # Official public limit: 30 req/min (~2.38s/req)
}


class _BitgetLane:
    def __init__(self, proxy_url: str | None) -> None:
        self.proxy_url = proxy_url
        self._tls = threading.local()
        self._clients: list[httpx.Client] = []
        self._c_lock = threading.Lock()
        # Bitget enforces independent buckets per exit IP: 5 req/s mix hist, 5 req/s spot hist, 20 req/s candles
        self.perp_hist_lim = _RateLimiter(4.3)
        self.spot_hist_lim = _RateLimiter(4.3)
        self.perp_fast_lim = _RateLimiter(12.0)
        self.spot_fast_lim = _RateLimiter(12.0)

    @property
    def client(self) -> httpx.Client:
        c = getattr(self._tls, "client", None)
        if c is None:
            c = httpx.Client(
                proxy=self.proxy_url,
                timeout=httpx.Timeout(connect=6.0, read=12.0, write=6.0, pool=6.0),
                follow_redirects=True,
                limits=httpx.Limits(max_connections=4, max_keepalive_connections=2, keepalive_expiry=15.0),
                headers={"User-Agent": CHROME_UA, "Accept": "application/json, text/plain, */*"},
            )
            self._tls.client = c
            with self._c_lock:
                self._clients.append(c)
        return c

    def limiter(self, market: str, is_fast: bool) -> _RateLimiter:
        if is_fast:
            return self.perp_fast_lim if market == "perp" else self.spot_fast_lim
        return self.perp_hist_lim if market == "perp" else self.spot_hist_lim

    def close(self) -> None:
        with self._c_lock:
            for c in self._clients:
                try:
                    c.close()
                except Exception:
                    pass
            self._clients.clear()


class _BitgetLanePool:
    """Multi-exit-IP round-robin pool across Mihomo dedicated Asian lanes (ports 7892..7900)."""

    def __init__(self, default_proxy: str | None) -> None:
        self.lanes: list[_BitgetLane] = []
        self._rr_perp = 0
        self._rr_spot = 0
        self._lock = threading.Lock()

        if default_proxy and "quant-proxy:" in default_proxy:
            base_host = default_proxy.rsplit(":", 1)[0]
            test_url = "https://api.bitget.com/api/v2/public/time"

            def _probe(port: int) -> str | None:
                px = f"{base_host}:{port}"
                try:
                    with httpx.Client(proxy=px, timeout=4.5) as c:
                        r = c.get(test_url)
                        if r.status_code == 200:
                            return px
                except Exception:
                    pass
                return None

            with ThreadPoolExecutor(max_workers=9) as ex:
                for px in ex.map(_probe, range(7892, 7901)):
                    if px:
                        self.lanes.append(_BitgetLane(px))

        self._fallback_lane = _BitgetLane(default_proxy)
        if not self.lanes:
            self.lanes.append(self._fallback_lane)
        logger.info("Bitget multi-lane pool initialized with %d independent proxy lanes (thread-local HTTP)", len(self.lanes))

    def get_json(self, fallback_client: httpx.Client, market: str, is_fast: bool, url: str) -> Any:
        n = len(self.lanes)
        with self._lock:
            if market == "perp":
                idx = self._rr_perp % n
                self._rr_perp += 1
            else:
                idx = self._rr_spot % n
                self._rr_spot += 1
        lane = self.lanes[idx]
        lane.limiter(market, is_fast).acquire()
        res = _req_json(lane.client, "GET", url, retries=2, sleep_base=0.6)
        if res is not None:
            return res
        # Fallback onto adjacent lane or thread-local primary proxy so transient node blips never drop history or share sockets
        alt = self.lanes[(idx + 1) % n]
        alt.limiter(market, is_fast).acquire()
        res = _req_json(alt.client, "GET", url, retries=2, sleep_base=0.8)
        if res is not None:
            return res
        self._fallback_lane.limiter(market, is_fast).acquire()
        return _req_json(self._fallback_lane.client, "GET", url, retries=2, sleep_base=0.9)

    def close(self) -> None:
        for ln in self.lanes:
            ln.close()
        self._fallback_lane.close()


@dataclass(frozen=True)
class InstrumentTask:
    exchange: str          # okx, bybit, gate, bitget, mexc, coinbase, deribit, hyperliquid, dydx, gmx, uniswap...
    market: str            # perp | spot
    canon_sym: str         # e.g. BTCUSDT, BTCUSD, BTCUSDC, WETHUSDC_ETH
    native_sym: str        # e.g. BTC-USDT-SWAP, BTC_USDT, BTC-PERP-INTX, 0x88e6...
    base: str              # e.g. BTC
    quote: str             # e.g. USDT, USD, USDC
    rank: int              # Priority rank (smaller = higher priority)
    qvol_24h: float        # Reference 24h USD volume for tie-breaking
    mult: float = 1.0      # Contract multiplier (e.g. Gate quanto_multiplier, MEXC contractSize)
    extra: str = ""        # Optional network/dex tag (e.g. eth, bsc, base, arbitrum, solana)

    @property
    def sid(self) -> str:
        return f"CRYPTO:{self.exchange.upper()}:{self.canon_sym}-{self.market.upper()}"

    @property
    def source_tag(self) -> str:
        return f"{self.exchange}:{self.native_sym}"


class Tier2Tracker:
    def __init__(self, status_file: Path) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "discovering_catalogs",
            "scope": {},
            "stages": {},
        }
        if status_file.exists():
            try:
                prev = json.loads(status_file.read_text())
                if isinstance(prev.get("stages"), dict):
                    self.state["stages"] = prev["stages"]
            except Exception:
                pass
        self._flush()

    def set_scope(self, scope: dict[str, Any]) -> None:
        with self._lock:
            self.state["scope"] = scope
            self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
            self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "", mark_current: bool = False) -> None:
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
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2))
        os.replace(tmp, self.status_file)


# ---------------------------------------------------------------------------
# Arrow & Parquet helpers (strict schema, atomic write, deduplication)
# ---------------------------------------------------------------------------

def _atomic_write_table(table: pa.Table, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        pq.write_table(
            table,
            tmp,
            compression="zstd",
            compression_level=3,
            use_dictionary=True,
            write_statistics=True,
            row_group_size=262_144,
        )
        os.replace(tmp, dst)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _rows_to_1d_table(rows: list[tuple[int, float, float, float, float, float, float]], task: InstrumentTask) -> pa.Table | None:
    """Convert [(ts_ms, open, high, low, close, vol, turnover), ...] -> sorted deduped BARS_1D_SCHEMA."""
    if not rows:
        return None
    by_day: dict[int, tuple[float, float, float, float, float, float]] = {}
    for ts_ms, o, h, l, c, v, qv in rows:
        if ts_ms < MIN_HISTORY_MS or c <= 0:
            continue
        day_int = int(ts_ms // 86_400_000)
        hi = max(h, o, c)
        lo = min(l, o, c) if l > 0 else min(o, c)
        by_day[day_int] = (o, hi, lo, c, max(0.0, v), max(0.0, qv))
    if not by_day:
        return None
    days_sorted = sorted(by_day.keys())
    n = len(days_sorted)
    o_l, h_l, l_l, c_l, v_l, q_l = [], [], [], [], [], []
    for d in days_sorted:
        o, hi, lo, c, v, qv = by_day[d]
        o_l.append(o)
        h_l.append(hi)
        l_l.append(lo)
        c_l.append(c)
        v_l.append(v)
        q_l.append(qv)
    trade_dates = pc.cast(pa.array(days_sorted, type=pa.int32()), pa.date32())
    return pa.Table.from_arrays(
        [
            trade_dates,
            pa.repeat(pa.scalar(task.sid, type=pa.string()), n),
            pa.array(o_l, type=pa.float64()),
            pa.array(h_l, type=pa.float64()),
            pa.array(l_l, type=pa.float64()),
            pa.array(c_l, type=pa.float64()),
            pa.array(v_l, type=pa.float64()),
            pa.array(q_l, type=pa.float64()),
            pa.repeat(pa.scalar(task.quote, type=pa.string()), n),
            pa.repeat(pa.scalar("bfq", type=pa.string()), n),
            pa.repeat(pa.scalar(task.source_tag, type=pa.string()), n),
        ],
        schema=BARS_1D_SCHEMA,
    )


def _rows_to_1m_table(
    rows: list[tuple[int, float, float, float, float, float, float, int]],
    task: InstrumentTask,
) -> pa.Table | None:
    """Convert [(ts_ms, o, h, l, c, vol, turnover, count), ...] -> sorted deduped BARS_1M_SCHEMA."""
    if not rows:
        return None
    by_min: dict[int, tuple[float, float, float, float, float, float, int]] = {}
    for ts_ms, o, h, l, c, v, qv, cnt in rows:
        if ts_ms < MIN_HISTORY_MS or c <= 0:
            continue
        m_ts = (int(ts_ms) // 60_000) * 60_000
        hi = max(h, o, c)
        lo = min(l, o, c) if l > 0 else min(o, c)
        by_min[m_ts] = (o, hi, lo, c, max(0.0, v), max(0.0, qv), max(0, int(cnt)))
    if not by_min:
        return None
    ts_sorted = sorted(by_min.keys())
    n = len(ts_sorted)
    o_l, h_l, l_l, c_l, v_l, q_l, n_l = [], [], [], [], [], [], []
    for t in ts_sorted:
        o, hi, lo, c, v, qv, cnt = by_min[t]
        o_l.append(o)
        h_l.append(hi)
        l_l.append(lo)
        c_l.append(c)
        v_l.append(v)
        q_l.append(qv)
        n_l.append(cnt)
    return pa.Table.from_arrays(
        [
            pa.array(ts_sorted, type=pa.int64()),
            pa.repeat(pa.scalar(task.sid, type=pa.string()), n),
            pa.array(o_l, type=pa.float64()),
            pa.array(h_l, type=pa.float64()),
            pa.array(l_l, type=pa.float64()),
            pa.array(c_l, type=pa.float64()),
            pa.array(v_l, type=pa.float64()),
            pa.array(q_l, type=pa.float64()),
            pa.array(n_l, type=pa.int64()),
            pa.repeat(pa.scalar("24x7", type=pa.string()), n),
            pa.repeat(pa.scalar(task.source_tag, type=pa.string()), n),
        ],
        schema=BARS_1M_SCHEMA,
    )


def _dedup_sort_1m_arrow(tbl: pa.Table) -> pa.Table:
    if tbl.num_rows <= 1:
        return tbl
    idx = pc.sort_indices(tbl, sort_keys=[("ts_utc_ms", "ascending")])
    s_tbl = tbl.take(idx)
    ts_col = s_tbl.column("ts_utc_ms")
    s1 = ts_col.slice(0, len(ts_col) - 1)
    s2 = ts_col.slice(1, len(ts_col) - 1)
    diff = pc.not_equal(s1, s2)
    mask = pa.chunked_array([pa.array([True], type=pa.bool_())] + diff.chunks)
    return s_tbl.filter(mask)


def _1d_path(clean_dir: Path, task: InstrumentTask) -> Path:
    return clean_dir / "bars_1d" / "asset=crypto" / f"exchange={task.exchange}" / f"market={task.market}" / f"{task.canon_sym}.parquet"


def _1m_year_path(clean_dir: Path, task: InstrumentTask, year: int) -> Path:
    return (
        clean_dir
        / "bars_1m"
        / "asset=crypto"
        / f"exchange={task.exchange}"
        / f"market={task.market}"
        / f"symbol={task.canon_sym}"
        / f"year={year}.parquet"
    )


def _get_1d_bounds_ms(clean_dir: Path, task: InstrumentTask) -> tuple[int, int]:
    """Read exact listing [min_ms, max_ms] from already-ingested 1d Parquet to avoid pre-listing scans."""
    now_ms = int(time.time() * 1000)
    p = _1d_path(clean_dir, task)
    if not p.exists() or p.stat().st_size == 0:
        return int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp() * 1000), now_ms
    try:
        tbl = pq.read_table(p, columns=["trade_date"])
        if tbl.num_rows == 0:
            return int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp() * 1000), now_ms
        d_min: date = pc.min(tbl.column("trade_date")).as_py()
        start_ms = int(datetime(d_min.year, d_min.month, d_min.day, tzinfo=timezone.utc).timestamp() * 1000)
        return max(MIN_HISTORY_MS, start_ms - 86_400_000), now_ms
    except Exception:
        return int(datetime(2023, 1, 1, tzinfo=timezone.utc).timestamp() * 1000), now_ms


def _months_between_ms(start_ms: int, end_ms: int) -> list[tuple[int, int]]:
    d0 = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc)
    d1 = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc)
    y, m = d0.year, d0.month
    out: list[tuple[int, int]] = []
    while (y, m) <= (d1.year, d1.month):
        out.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    return out


def _make_client(proxy_url: str | None, timeout: float = 20.0) -> httpx.Client:
    kw: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": True,
        "headers": {"User-Agent": CHROME_UA, "Accept": "application/json, text/plain, */*"},
    }
    if proxy_url:
        kw["proxy"] = proxy_url
    return httpx.Client(**kw)


def _req_json(client: httpx.Client, method: str, url: str, retries: int = 4, sleep_base: float = 1.2, **kwargs: Any) -> Any:
    for attempt in range(retries):
        try:
            resp = client.request(method, url, **kwargs)
            if resp.status_code == 404:
                return None
            if resp.status_code == 429:
                time.sleep(sleep_base * (attempt + 2) * 1.8)
                continue
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            if attempt + 1 >= retries:
                msg = re.sub(r"token=[^&\s'\"]+", "token=REDACTED", str(exc))
                logger.debug("HTTP %s failed %s: %s", method, url[:100], msg)
                return None
            time.sleep(sleep_base * (attempt + 1))
    return None


def _req_bytes(client: httpx.Client, url: str, retries: int = 3) -> bytes | None:
    for attempt in range(retries):
        try:
            resp = client.get(url)
            if resp.status_code in (404, 403):
                return None
            if resp.status_code == 429:
                time.sleep(2.0 * (attempt + 1))
                continue
            resp.raise_for_status()
            return resp.content
        except Exception:
            if attempt + 1 >= retries:
                return None
            time.sleep(1.2 * (attempt + 1))
    return None


# ---------------------------------------------------------------------------
# Universe & Multi-Venue Catalog Discovery
# ---------------------------------------------------------------------------

def _normalize_base(raw_base: str) -> str:
    b = raw_base.upper().strip()
    for prefix in ("1000000", "10000", "1000", "1M"):
        if b.startswith(prefix) and len(b) > len(prefix) + 1:
            return b[len(prefix):]
    if b.startswith("K") and b in ("KPEPE", "KSHIB", "KBONK", "KFLOKI", "KLUNC"):
        return b[1:]
    return b


def _load_universe_priority() -> dict[str, tuple[int, float]]:
    """Return {BASE_COIN: (rank, max_qvol_24h)} across Top 300 + all Binance Futures/Spot + venue tokens."""
    prio: dict[str, tuple[int, float]] = {}
    if MANIFEST_PATH.exists():
        manifest = json.loads(MANIFEST_PATH.read_text())
        for sec in ("binance_um_perp", "binance_spot_usdt"):
            for it in manifest.get(sec, []):
                b = str(it.get("base") or "").upper()
                b_clean = _normalize_base(b)
                if not b_clean or b_clean in ("USDT", "FDUSD", "BUSD", "TUSD", "USDP", "DAI"):
                    continue
                rk = int(it.get("rank") or 9999)
                qv = float(it.get("qvol_24h") or 0.0)
                for key in {b, b_clean}:
                    old = prio.get(key)
                    if old is None or (rk, -qv) < (old[0], -old[1]):
                        prio[key] = (rk, qv)

    # Ensure venue-flagship & DEX tokens are always included with top priority
    flagships = [
        ("BTC", 1), ("WBTC", 1), ("CBBTC", 1), ("ETH", 2), ("WETH", 2), ("STETH", 3), ("WSTETH", 3),
        ("BNB", 4), ("WBNB", 4), ("XRP", 6), ("SOL", 7), ("WSOL", 7), ("TRX", 8), ("HYPE", 10),
        ("DOGE", 13), ("LINK", 15), ("ADA", 18), ("BCH", 22), ("NEAR", 23), ("LTC", 24),
        ("AVAX", 26), ("UNI", 28), ("SUI", 32), ("TAO", 38), ("SHIB", 40), ("OKB", 42),
        ("BGB", 43), ("MNT", 45), ("GT", 65), ("CRO", 67), ("AAVE", 51), ("PEPE", 52),
        ("ONDO", 53), ("ENA", 54), ("ARB", 77), ("JUP", 79), ("JLP", 80), ("KAS", 81),
        ("RENDER", 82), ("ATOM", 84), ("INJ", 89), ("CAKE", 98), ("CRV", 110), ("AERO", 112),
        ("RAY", 115), ("ORCA", 135), ("GMX", 140), ("DYDX", 145), ("PENDLE", 120), ("WIF", 95),
        ("BONK", 96), ("VIRTUAL", 118), ("FARTCOIN", 125), ("TRUMP", 92), ("OP", 93), ("APT", 60),
        ("TIA", 99), ("SEI", 102), ("TON", 16), ("XMR", 12), ("ZEC", 11), ("MX", 160),
    ]
    for sym, rk in flagships:
        if sym not in prio:
            prio[sym] = (rk, 50_000_000.0)
    return prio


def _sort_tasks(tasks: list[InstrumentTask]) -> list[InstrumentTask]:
    # Sort strictly by Market Cap rank first, Perp before Spot on ties, then 24h volume
    return sorted(tasks, key=lambda t: (t.rank, 0 if t.market == "perp" else 1, -t.qvol_24h, t.canon_sym))


def discover_all_catalogs(proxy_url: str | None, prio: dict[str, tuple[int, float]]) -> dict[str, list[InstrumentTask]]:
    cache_file = get_settings().meta_dir / "tier2_catalogs_cache.json"
    if cache_file.exists() and (time.time() - cache_file.stat().st_mtime) < 86_400:
        try:
            raw_c = json.loads(cache_file.read_text())
            if isinstance(raw_c, dict) and raw_c.get("bitget"):
                loaded = {
                    k: [InstrumentTask(**item) for item in items]
                    for k, items in raw_c.items()
                }
                for k, v in loaded.items():
                    logger.info("Catalog [%s] (cached): %d instruments queued", k, len(v))
                return loaded
        except Exception as exc:
            logger.warning("Catalog cache read skipped: %s", exc)

    catalogs: dict[str, list[InstrumentTask]] = {
        "okx": [],
        "bybit": [],
        "gate": [],
        "bitget": [],
        "mexc": [],
        "coinbase": [],
        "deribit": [],
        "hyperliquid": [],
        "dydx": [],
        "gmx": [],
        "dex_pools": [],
    }
    with _make_client(proxy_url, timeout=20.0) as cp:
        # 1. OKX (all USDT-SWAP in universe + USDT Spot in universe)
        r_sw = _req_json(cp, "GET", "https://www.okx.com/api/v5/public/instruments?instType=SWAP")
        for it in (r_sw or {}).get("data", []):
            iid = str(it.get("instId") or "")
            if not iid.endswith("-USDT-SWAP"):
                continue
            base = iid[:-10].upper()
            b_norm = _normalize_base(base)
            rk, qv = prio.get(base) or prio.get(b_norm) or (800, 0.0)
            catalogs["okx"].append(InstrumentTask("okx", "perp", f"{base}USDT", iid, base, "USDT", rk, qv))
        r_sp = _req_json(cp, "GET", "https://www.okx.com/api/v5/public/instruments?instType=SPOT")
        for it in (r_sp or {}).get("data", []):
            iid = str(it.get("instId") or "")
            if not iid.endswith("-USDT"):
                continue
            base = iid[:-5].upper()
            b_norm = _normalize_base(base)
            if base not in prio and b_norm not in prio:
                continue
            rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
            catalogs["okx"].append(InstrumentTask("okx", "spot", f"{base}USDT", iid, base, "USDT", rk, qv))

        # 2. Bybit (USDT Linear Perps + USDT Spot in universe)
        for cat, mkt in (("linear", "perp"), ("spot", "spot")):
            cursor = ""
            for _ in range(5):
                u = f"https://api.bybit.com/v5/market/instruments-info?category={cat}&limit=1000"
                if cursor:
                    u += f"&cursor={cursor}"
                r_by = _req_json(cp, "GET", u)
                if not r_by:
                    break
                for it in r_by.get("result", {}).get("list", []):
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT"):
                        continue
                    base = sym[:-4].upper()
                    b_norm = _normalize_base(base)
                    if base not in prio and b_norm not in prio:
                        continue
                    rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
                    catalogs["bybit"].append(InstrumentTask("bybit", mkt, sym, sym, base, "USDT", rk, qv))
                cursor = str(r_by.get("result", {}).get("nextPageCursor") or "")
                if not cursor:
                    break

        # 3. Gate.io (USDT Futures with quanto_multiplier + USDT Spot in universe)
        r_gf = _req_json(cp, "GET", "https://api.gateio.ws/api/v4/futures/usdt/contracts")
        if isinstance(r_gf, list):
            for it in r_gf:
                name = str(it.get("name") or "")
                if not name.endswith("_USDT"):
                    continue
                base = name[:-5].upper()
                b_norm = _normalize_base(base)
                if base not in prio and b_norm not in prio:
                    continue
                qmul = float(it.get("quanto_multiplier") or 0.0)
                if qmul <= 0:
                    qmul = 1.0
                rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
                catalogs["gate"].append(InstrumentTask("gate", "perp", f"{base}USDT", name, base, "USDT", rk, qv, mult=qmul))
        r_gs = _req_json(cp, "GET", "https://api.gateio.ws/api/v4/spot/currency_pairs")
        if isinstance(r_gs, list):
            for it in r_gs:
                pid = str(it.get("id") or "")
                if not pid.endswith("_USDT") or str(it.get("trade_status", "")) == "untradable":
                    continue
                base = pid[:-5].upper()
                b_norm = _normalize_base(base)
                if base not in prio and b_norm not in prio:
                    continue
                rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
                catalogs["gate"].append(InstrumentTask("gate", "spot", f"{base}USDT", pid, base, "USDT", rk, qv))

        # 4. Bitget (USDT-FUTURES + USDT Spot in universe)
        r_bgp = _req_json(cp, "GET", "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES")
        for it in (r_bgp or {}).get("data", []) or []:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            base = str(it.get("baseCoin") or sym[:-4]).upper()
            b_norm = _normalize_base(base)
            if base not in prio and b_norm not in prio:
                continue
            rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
            catalogs["bitget"].append(InstrumentTask("bitget", "perp", sym, sym, base, "USDT", rk, qv))
        r_bgs = _req_json(cp, "GET", "https://api.bitget.com/api/v2/spot/public/symbols")
        for it in (r_bgs or {}).get("data", []) or []:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT") or str(it.get("status", "online")) != "online":
                continue
            base = str(it.get("baseCoin") or sym[:-4]).upper()
            b_norm = _normalize_base(base)
            if base not in prio and b_norm not in prio:
                continue
            rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
            catalogs["bitget"].append(InstrumentTask("bitget", "spot", sym, sym, base, "USDT", rk, qv))

        # 5. MEXC (Futures + Spot in universe)
        for dom in ("https://contract.mexc.co", "https://contract.mexc.com"):
            r_mp = _req_json(cp, "GET", f"{dom}/api/v1/contract/detail")
            if r_mp and isinstance(r_mp.get("data"), list):
                for it in r_mp["data"]:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("_USDT"):
                        continue
                    base = str(it.get("baseCoin") or sym[:-5]).upper()
                    b_norm = _normalize_base(base)
                    if base not in prio and b_norm not in prio:
                        continue
                    csize = float(it.get("contractSize") or 1.0)
                    rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
                    catalogs["mexc"].append(
                        InstrumentTask("mexc", "perp", f"{base}USDT", sym, base, "USDT", rk, qv, mult=csize, extra=dom)
                    )
                break
        r_ms = _req_json(cp, "GET", "https://api.mexc.com/api/v3/exchangeInfo")
        for it in (r_ms or {}).get("symbols", []) or []:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            base = str(it.get("baseAsset") or sym[:-4]).upper()
            b_norm = _normalize_base(base)
            if base not in prio and b_norm not in prio:
                continue
            rk, qv = prio.get(base) or prio.get(b_norm) or (900, 0.0)
            catalogs["mexc"].append(InstrumentTask("mexc", "spot", sym, sym, base, "USDT", rk, qv))

        # 6. Coinbase (INTX Perps + Exchange USD Spot)
        r_cbp = _req_json(
            cp,
            "GET",
            "https://api.coinbase.com/api/v3/brokerage/market/products?product_type=FUTURE&contract_expiry_type=PERPETUAL",
        )
        for it in (r_cbp or {}).get("products", []) or []:
            pid = str(it.get("product_id") or "")
            if not pid.endswith("-PERP-INTX"):
                continue
            base = pid.split("-", 1)[0].upper()
            b_norm = _normalize_base(base)
            rk, qv = prio.get(base) or prio.get(b_norm) or (500, 0.0)
            catalogs["coinbase"].append(InstrumentTask("coinbase", "perp", f"{base}USD", pid, base, "USD", rk, qv))
        r_cbs = _req_json(cp, "GET", "https://api.exchange.coinbase.com/products")
        if isinstance(r_cbs, list):
            for it in r_cbs:
                pid = str(it.get("id") or "")
                q_ccy = str(it.get("quote_currency") or "").upper()
                b_ccy = str(it.get("base_currency") or "").upper()
                if q_ccy != "USD" or it.get("trading_disabled"):
                    continue
                b_norm = _normalize_base(b_ccy)
                if b_ccy not in prio and b_norm not in prio:
                    continue
                rk, qv = prio.get(b_ccy) or prio.get(b_norm) or (900, 0.0)
                catalogs["coinbase"].append(InstrumentTask("coinbase", "spot", f"{b_ccy}USD", pid, b_ccy, "USD", rk, qv))

        # 7. Deribit (All Perpetuals: inverse USD + linear USDC/USDT)
        r_db = _req_json(
            cp,
            "GET",
            "https://www.deribit.com/api/v2/public/get_instruments?currency=any&kind=future&expired=false",
        )
        for it in (r_db or {}).get("result", []) or []:
            iname = str(it.get("instrument_name") or "")
            if "PERPETUAL" not in iname:
                continue
            raw_left = iname.replace("-PERPETUAL", "")
            if "_" in raw_left:
                base, q_ccy = raw_left.split("_", 1)
            else:
                base, q_ccy = raw_left, "USD"
            base, q_ccy = base.upper(), q_ccy.upper()
            b_norm = _normalize_base(base)
            rk, qv = prio.get(base) or prio.get(b_norm) or (300, 0.0)
            catalogs["deribit"].append(
                InstrumentTask("deribit", "perp", f"{base}{q_ccy}", iname, base, q_ccy, rk, qv)
            )

        # 8. Hyperliquid (All Perpetuals in universe)
        r_hl = _req_json(cp, "POST", "https://api.hyperliquid.xyz/info", json={"type": "meta"})
        for it in (r_hl or {}).get("universe", []) or []:
            if it.get("isDelisted"):
                continue
            coin = str(it.get("name") or "")
            if not coin:
                continue
            b_norm = _normalize_base(coin)
            rk, qv = prio.get(coin.upper()) or prio.get(b_norm) or (500, 0.0)
            canon = f"{coin.upper()}USDC"
            catalogs["hyperliquid"].append(
                InstrumentTask("hyperliquid", "perp", canon, coin, coin.upper(), "USDC", rk, qv)
            )

        # 9. dYdX v4 (All Active Perpetual Markets)
        r_dy = _req_json(cp, "GET", "https://indexer.dydx.trade/v4/perpetualMarkets")
        for ticker, it in ((r_dy or {}).get("markets") or {}).items():
            if str(it.get("status") or "") not in ("ACTIVE", "FINAL_SETTLEMENT"):
                continue
            parts = ticker.split("-", 1)
            base = parts[0].upper()
            q_ccy = parts[1].upper() if len(parts) > 1 else "USD"
            b_norm = _normalize_base(base)
            rk, qv = prio.get(base) or prio.get(b_norm) or (600, float(it.get("volume24H") or 0.0))
            canon = re.sub(r"[^A-Z0-9]", "", ticker.upper())
            catalogs["dydx"].append(InstrumentTask("dydx", "perp", canon, ticker, base, q_ccy, rk, qv))

        # 10. GMX v2 (Official Arbitrum Oracle Candles across all active tokens)
        r_gmx = _req_json(cp, "GET", "https://arbitrum-api.gmxinfra.io/prices/tickers")
        seen_gmx: set[str] = set()
        if isinstance(r_gmx, list):
            for it in r_gmx:
                tsym = str(it.get("tokenSymbol") or "").strip()
                if not tsym or "deprecated" in tsym.lower() or "." in tsym:
                    continue
                bu = tsym.upper()
                if bu in ("USDC", "USDT", "DAI", "USDE") or bu in seen_gmx:
                    continue
                seen_gmx.add(bu)
                b_norm = _normalize_base(bu)
                rk, qv = prio.get(bu) or prio.get(b_norm) or (550, 0.0)
                catalogs["gmx"].append(InstrumentTask("gmx", "perp", f"{bu}USD", tsym, bu, "USD", rk, qv))

        # 11. Spot & Pool DEXs via GeckoTerminal (Uniswap, PancakeSwap, Curve, Aerodrome, Raydium/Orca/Meteora, Jupiter)
        dex_specs = [
            ("uniswap", "spot", "eth", "uniswap_v3", 2),
            ("uniswap", "spot", "arbitrum", "uniswap_v3_arbitrum", 1),
            ("uniswap", "spot", "base", "uniswap-v3-base", 1),
            ("pancakeswap", "spot", "bsc", "pancakeswap-v3-bsc", 2),
            ("pancakeswap", "spot", "bsc", "pancakeswap_v2", 1),
            ("pancakeswap", "spot", "base", "pancakeswap-v3-base", 1),
            ("curve", "spot", "eth", "curve", 2),
            ("aerodrome", "spot", "base", "aerodrome-slipstream", 2),
            ("raydium", "spot", "solana", "raydium-clmm", 2),
            ("raydium", "spot", "solana", "orca", 1),
            ("raydium", "spot", "solana", "meteora", 1),
        ]
        seen_pools: set[str] = set()
        for exch_name, mkt_type, net, dex_slug, pages in dex_specs:
            for pg in range(1, pages + 1):
                time.sleep(2.3)
                u = f"https://api.geckoterminal.com/api/v2/networks/{net}/dexes/{dex_slug}/pools?page={pg}"
                r_gt = _req_json(cp, "GET", u, retries=3, sleep_base=2.5)
                for p_obj in (r_gt or {}).get("data", []) or []:
                    attr = p_obj.get("attributes") or {}
                    addr = str(attr.get("address") or "")
                    pname = str(attr.get("name") or "")
                    if not addr or addr in seen_pools:
                        continue
                    seen_pools.add(addr)
                    # Parse pair e.g. "WETH / USDC 0.05%" -> WETHUSDC_ETH
                    raw_pair = pname.split("0.")[0].split("1%")[0].strip()
                    toks = [re.sub(r"[^A-Z0-9]", "", x.upper()) for x in raw_pair.split("/") if x.strip()]
                    if len(toks) < 2 or not toks[0] or not toks[1]:
                        continue
                    b_tok, q_tok = toks[0][:10], toks[1][:10]
                    canon = f"{b_tok}{q_tok}_{net.upper()}"
                    vol_h24 = float((attr.get("volume_usd") or {}).get("h24") or 0.0)
                    rk = prio.get(b_tok, (250, vol_h24))[0]
                    catalogs["dex_pools"].append(
                        InstrumentTask(
                            exch_name, mkt_type, canon, addr, b_tok, q_tok, rk, vol_h24, extra=net
                        )
                    )

        # Curated Jupiter Perps flagship Solana pools (SOL, WBTC, WETH, JLP) so `exchange=jupiter` is always populated
        jup_curated = [
            # Raydium/Orca canonical deep-liquidity Solana pools for Jupiter Perp underlying & JLP index
            ("SOLUSDC", "3ucNos4NbumPLZNWztqGHNFFgkHeRMBQAVemeeomsUxv", "SOL", "USDC", 7),
            ("JLPUSDC", "27G8MtK7VtTcCHkpASjSDdkWWYfoqT6ggEuKidVJidD4", "JLP", "USDC", 80),
        ]
        # Verify JLP/SOL pool addresses via GeckoTerminal search
        time.sleep(2.3)
        r_jlp = _req_json(cp, "GET", "https://api.geckoterminal.com/api/v2/search/pools?query=JLP%20USDC&network=solana")
        jlp_pools = (r_jlp or {}).get("data", []) or []
        if jlp_pools:
            p0_addr = str((jlp_pools[0].get("attributes") or {}).get("address") or "")
            if p0_addr:
                jup_curated[1] = ("JLPUSDC", p0_addr, "JLP", "USDC", 80)
        for canon, addr, b_tok, q_tok, rk in jup_curated:
            catalogs["dex_pools"].append(
                InstrumentTask("jupiter", "perp", canon, addr, b_tok, q_tok, rk, 100_000_000.0, extra="solana")
            )

    for k in catalogs:
        # Deduplicate by (exchange, market, canon_sym) keeping first/highest volume
        dedup: dict[tuple[str, str, str], InstrumentTask] = {}
        for t in _sort_tasks(catalogs[k]):
            key = (t.exchange, t.market, t.canon_sym)
            if key not in dedup:
                dedup[key] = t
        catalogs[k] = _sort_tasks(list(dedup.values()))
        logger.info("Catalog [%s]: %d instruments queued", k, len(catalogs[k]))
    try:
        from dataclasses import asdict
        cache_tmp = cache_file.with_suffix(".tmp")
        cache_tmp.write_text(json.dumps({k: [asdict(t) for t in v] for k, v in catalogs.items()}, ensure_ascii=False))
        os.replace(cache_tmp, cache_file)
    except Exception:
        pass
    return catalogs


# ---------------------------------------------------------------------------
# Phase 2A: Per-Venue 1D Daily K-line Backfill Workers
# ---------------------------------------------------------------------------

def _fetch_okx_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    # Latest 100 candles first
    r_now = _req_json(client, "GET", f"https://www.okx.com/api/v5/market/candles?instId={task.native_sym}&bar=1Dutc&limit=100")
    batches = [(r_now or {}).get("data") or []]
    cursor = ""
    if batches[0]:
        cursor = str(batches[0][-1][0])
    for _ in range(35):
        u = f"https://www.okx.com/api/v5/market/history-candles?instId={task.native_sym}&bar=1Dutc&limit=100"
        if cursor:
            u += f"&after={cursor}"
        r = _req_json(client, "GET", u)
        data = (r or {}).get("data") or []
        if not data:
            break
        batches.append(data)
        next_c = str(data[-1][0])
        if next_c == cursor or len(data) < 5:
            break
        cursor = next_c
        time.sleep(0.08)
    for b in batches:
        for it in b:
            ts = int(it[0])
            o, h, l, c = float(it[1]), float(it[2]), float(it[3]), float(it[4])
            vol = float(it[6]) if task.market == "perp" else float(it[5])
            qv = float(it[7])
            rows.append((ts, o, h, l, c, vol, qv))
    return rows


def _fetch_bybit_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    cat = "linear" if task.market == "perp" else "spot"
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    end_ms = int(time.time() * 1000) + 86_400_000
    for _ in range(6):
        u = f"https://api.bybit.com/v5/market/kline?category={cat}&symbol={task.native_sym}&interval=D&end={end_ms}&limit=1000"
        r = _req_json(client, "GET", u)
        lst = ((r or {}).get("result") or {}).get("list") or []
        if not lst:
            break
        for it in lst:
            rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])))
        oldest = min(int(x[0]) for x in lst)
        if len(lst) < 50 or oldest <= MIN_HISTORY_MS:
            break
        end_ms = oldest - 1
    return rows


def _fetch_gate_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    to_sec = int(time.time())
    for _ in range(5):
        if task.market == "perp":
            u = f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={task.native_sym}&interval=1d&to={to_sec}&limit=1000"
            r = _req_json(client, "GET", u)
            if not isinstance(r, list) or not r:
                break
            for it in r:
                ts = int(it["t"]) * 1000
                vol = abs(float(it.get("v") or 0.0)) * task.mult
                qv = float(it.get("sum") or (vol * float(it["c"])))
                rows.append((ts, float(it["o"]), float(it["h"]), float(it["l"]), float(it["c"]), vol, qv))
            oldest = min(int(it["t"]) for it in r)
        else:
            u = f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={task.native_sym}&interval=1d&to={to_sec}&limit=1000"
            r = _req_json(client, "GET", u)
            if not isinstance(r, list) or not r:
                break
            for it in r:
                # Gate spot: [t_sec, quote_vol, close, high, low, open, base_vol, closed]
                ts = int(it[0]) * 1000
                qv, c, h, l, o, vol = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])
                rows.append((ts, o, h, l, c, vol, qv))
            oldest = min(int(it[0]) for it in r)
        if len(r) < 50 or oldest * 1000 <= MIN_HISTORY_MS or oldest >= to_sec:
            break
        to_sec = oldest - 86400
    return rows


def _fetch_bitget_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    end_ms = int(time.time() * 1000) + 86_400_000
    if task.market == "perp":
        r0 = _req_json(
            client,
            "GET",
            f"https://api.bitget.com/api/v2/mix/market/candles?symbol={task.native_sym}&productType=USDT-FUTURES&granularity=1Dutc&limit=1000",
        )
        d0 = (r0 or {}).get("data") or []
        for it in d0:
            rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])))
        if d0:
            end_ms = min(int(x[0]) for x in d0)
        for _ in range(15):
            u = f"https://api.bitget.com/api/v2/mix/market/history-candles?symbol={task.native_sym}&productType=USDT-FUTURES&granularity=1Dutc&endTime={end_ms}&limit=200"
            r = _req_json(client, "GET", u)
            data = (r or {}).get("data") or []
            if not data:
                break
            for it in data:
                rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])))
            oldest = min(int(x[0]) for x in data)
            if len(data) < 10 or oldest >= end_ms:
                break
            end_ms = oldest
            time.sleep(0.06)
    else:
        r0 = _req_json(
            client,
            "GET",
            f"https://api.bitget.com/api/v2/spot/market/candles?symbol={task.native_sym}&granularity=1day&limit=1000",
        )
        d0 = (r0 or {}).get("data") or []
        for it in d0:
            rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])))
        if d0:
            end_ms = min(int(x[0]) for x in d0)
        for _ in range(15):
            u = f"https://api.bitget.com/api/v2/spot/market/history-candles?symbol={task.native_sym}&granularity=1day&endTime={end_ms}&limit=200"
            r = _req_json(client, "GET", u)
            data = (r or {}).get("data") or []
            if not data:
                break
            for it in data:
                rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6])))
            oldest = min(int(x[0]) for x in data)
            if len(data) < 10 or oldest >= end_ms:
                break
            end_ms = oldest
            time.sleep(0.06)
    return rows


def _fetch_mexc_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    if task.market == "perp":
        dom = task.extra or "https://contract.mexc.co"
        end_s = int(time.time())
        for _ in range(3):
            start_s = end_s - 2000 * 86400
            r = _req_json(client, "GET", f"{dom}/api/v1/contract/kline/{task.native_sym}?interval=Day1&start={start_s}&end={end_s}")
            d = (r or {}).get("data") or {}
            t_arr = d.get("time") or []
            if not t_arr:
                break
            o_a, h_a, l_a, c_a, v_a, q_a = d["open"], d["high"], d["low"], d["close"], d["vol"], d["amount"]
            for i in range(len(t_arr)):
                vol = float(v_a[i]) * task.mult
                rows.append((int(t_arr[i]) * 1000, float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i]), vol, float(q_a[i])))
            if len(t_arr) < 100 or min(t_arr) * 1000 <= MIN_HISTORY_MS:
                break
            end_s = min(t_arr) - 86400
    else:
        end_ms = int(time.time() * 1000)
        for _ in range(5):
            u = f"https://api.mexc.com/api/v3/klines?symbol={task.native_sym}&interval=1d&endTime={end_ms}&limit=1000"
            r = _req_json(client, "GET", u)
            if not isinstance(r, list) or not r:
                break
            for it in r:
                rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[7])))
            oldest = min(int(x[0]) for x in r)
            if len(r) < 50 or oldest >= end_ms:
                break
            end_ms = oldest - 1
    return rows


def _fetch_coinbase_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    end_s = int(time.time())
    step = 295 * 86400
    for _ in range(12):
        start_s = max(int(MIN_HISTORY_MS // 1000), end_s - step)
        if task.market == "perp":
            u = f"https://api.coinbase.com/api/v3/brokerage/market/products/{task.native_sym}/candles?start={start_s}&end={end_s}&granularity=ONE_DAY"
            r = _req_json(client, "GET", u)
            cands = (r or {}).get("candles") or []
            if not cands:
                break
            for c_it in cands:
                ts = int(c_it["start"]) * 1000
                o, h, l, c, v = float(c_it["open"]), float(c_it["high"]), float(c_it["low"]), float(c_it["close"]), float(c_it["volume"])
                rows.append((ts, o, h, l, c, v, v * c))
        else:
            iso_s = datetime.fromtimestamp(start_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            iso_e = datetime.fromtimestamp(end_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            u = f"https://api.exchange.coinbase.com/products/{task.native_sym}/candles?granularity=86400&start={iso_s}&end={iso_e}"
            r = _req_json(client, "GET", u)
            if not isinstance(r, list) or not r:
                break
            for it in r:
                # Coinbase spot: [time_sec, low, high, open, close, volume]
                ts = int(it[0]) * 1000
                l, h, o, c, v = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                rows.append((ts, o, h, l, c, v, v * c))
        if start_s <= int(MIN_HISTORY_MS // 1000):
            break
        end_s = start_s - 86400
        time.sleep(0.12)
    return rows


def _fetch_deribit_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    now_ms = int(time.time() * 1000)
    u = (
        f"https://www.deribit.com/api/v2/public/get_tradingview_chart_data"
        f"?instrument_name={task.native_sym}&start_timestamp={MIN_HISTORY_MS}&end_timestamp={now_ms}&resolution=1D"
    )
    r = _req_json(client, "GET", u)
    res = (r or {}).get("result") or {}
    ticks = res.get("ticks") or []
    if not ticks:
        return []
    o_a, h_a, l_a, c_a, v_a = res["open"], res["high"], res["low"], res["close"], res["volume"]
    cost_a = res.get("cost") or [0.0] * len(ticks)
    return [
        (int(ticks[i]), float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i]), float(v_a[i]), float(cost_a[i]))
        for i in range(len(ticks))
    ]


def _fetch_hyperliquid_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    now_ms = int(time.time() * 1000)
    r = _req_json(
        client,
        "POST",
        "https://api.hyperliquid.xyz/info",
        json={"type": "candleSnapshot", "req": {"coin": task.native_sym, "interval": "1d", "startTime": 1672531200000, "endTime": now_ms}},
    )
    if not isinstance(r, list):
        return []
    out = []
    for it in r:
        c, v = float(it["c"]), float(it["v"])
        out.append((int(it["t"]), float(it["o"]), float(it["h"]), float(it["l"]), c, v, v * c))
    return out


def _fetch_dydx_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    to_iso = ""
    for _ in range(4):
        u = f"https://indexer.dydx.trade/v4/candles/perpetualMarkets/{task.native_sym}?resolution=1DAY&limit=1000"
        if to_iso:
            u += f"&toISO={to_iso}"
        r = _req_json(client, "GET", u)
        cands = (r or {}).get("candles") or []
        if not cands:
            break
        oldest_ms = int(time.time() * 1000)
        for it in cands:
            s_iso = str(it["startedAt"]).replace("Z", "+00:00")
            ts = int(datetime.fromisoformat(s_iso).timestamp() * 1000)
            oldest_ms = min(oldest_ms, ts)
            rows.append(
                (
                    ts,
                    float(it["open"]),
                    float(it["high"]),
                    float(it["low"]),
                    float(it["close"]),
                    float(it.get("baseTokenVolume") or 0.0),
                    float(it.get("usdVolume") or 0.0),
                )
            )
        if len(cands) < 100:
            break
        to_iso = datetime.fromtimestamp((oldest_ms - 86_400_000) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    return rows


def _fetch_gmx_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    r = _req_json(client, "GET", f"https://arbitrum-api.gmxinfra.io/prices/candles?tokenSymbol={task.native_sym}&period=1d")
    cands = (r or {}).get("candles") or []
    return [(int(it[0]) * 1000, float(it[1]), float(it[2]), float(it[3]), float(it[4]), 0.0, 0.0) for it in cands]


def _fetch_geckoterminal_1d(client: httpx.Client, task: InstrumentTask) -> list[tuple[int, float, float, float, float, float, float]]:
    rows: list[tuple[int, float, float, float, float, float, float]] = []
    before_ts = 0
    for _ in range(3):
        time.sleep(2.35)
        u = f"https://api.geckoterminal.com/api/v2/networks/{task.extra}/pools/{task.native_sym}/ohlcv/day?limit=1000"
        if before_ts > 0:
            u += f"&before_timestamp={before_ts}"
        r = _req_json(client, "GET", u, retries=4, sleep_base=2.5)
        lst = (((r or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list") or []
        if not lst:
            break
        for it in lst:
            # GeckoTerminal: [ts_sec, open, high, low, close, volume_usd]
            ts = int(it[0]) * 1000
            o, h, l, c, qv = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
            vol = (qv / c) if c > 0 else 0.0
            rows.append((ts, o, h, l, c, vol, qv))
        oldest = min(int(x[0]) for x in lst)
        if len(lst) < 200 or (before_ts > 0 and oldest >= before_ts):
            break
        before_ts = oldest
    return rows


FETCH_1D_MAP = {
    "okx": _fetch_okx_1d,
    "bybit": _fetch_bybit_1d,
    "gate": _fetch_gate_1d,
    "bitget": _fetch_bitget_1d,
    "mexc": _fetch_mexc_1d,
    "coinbase": _fetch_coinbase_1d,
    "deribit": _fetch_deribit_1d,
    "hyperliquid": _fetch_hyperliquid_1d,
    "dydx": _fetch_dydx_1d,
    "gmx": _fetch_gmx_1d,
}


def run_phase2a_all_1d(
    clean_dir: Path,
    proxy_url: str | None,
    catalogs: dict[str, list[InstrumentTask]],
    tracker: Tier2Tracker,
) -> None:
    """Run all Tier-2 venues' 1d daily K-lines concurrently across venues (1 polite thread per venue)."""
    all_groups = list(catalogs.items())
    total_tasks = sum(len(v) for _, v in all_groups)
    done_lock = threading.Lock()
    done_cnt = 0

    def _one_1d(client: httpx.Client, t: InstrumentTask) -> None:
        nonlocal done_cnt
        dst = _1d_path(clean_dir, t)
        if not (dst.exists() and dst.stat().st_size > 200):
            fn = FETCH_1D_MAP.get(t.exchange, _fetch_geckoterminal_1d)
            raw_rows = fn(client, t)
            tbl = _rows_to_1d_table(raw_rows, t)
            if tbl is not None and tbl.num_rows > 0:
                _atomic_write_table(tbl, dst)
            if t.exchange in ("okx", "bitget", "coinbase", "hyperliquid"):
                time.sleep(0.06)
        with done_lock:
            done_cnt += 1
            if done_cnt == 1 or done_cnt % 15 == 0 or done_cnt == total_tasks:
                tracker.update(
                    "t2_all_1d",
                    done_cnt,
                    total_tasks,
                    detail=f"{t.exchange.upper()} {t.canon_sym} ({t.market})",
                    mark_current=True,
                )

    def _venue_1d_worker(group_name: str, tasks: list[InstrumentTask]) -> None:
        sub_workers = 1 if group_name == "dex_pools" else 3
        with _make_client(proxy_url, timeout=20.0) as client:
            if sub_workers == 1:
                for t in tasks:
                    _one_1d(client, t)
            else:
                with ThreadPoolExecutor(max_workers=sub_workers) as sub_pool:
                    sub_futs = [sub_pool.submit(_one_1d, client, t) for t in tasks]
                    for sf in as_completed(sub_futs):
                        sf.result()

    tracker.update("t2_all_1d", 0, total_tasks, detail="启动10路平台并发拉取全市场日K...", mark_current=True)
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(_venue_1d_worker, gname, tlist) for gname, tlist in all_groups if tlist]
        for f in as_completed(futs):
            f.result()
    tracker.update("t2_all_1d", total_tasks, total_tasks, detail="第二梯队全平台日K (1d) 已全部就绪", mark_current=True)
    gc.collect()


# ---------------------------------------------------------------------------
# Phase 2B: Per-Venue 1M 1-Minute K-line Backfill Engines (Year-Sharded, Low RAM)
# ---------------------------------------------------------------------------

def _backfill_okx_symbol_1m(
    client_proxy: httpx.Client,
    clean_dir: Path,
    task: InstrumentTask,
    cur_year: int,
    cur_ym: tuple[int, int],
) -> None:
    start_ms, end_ms = _get_1d_bounds_ms(clean_dir, task)
    months = _months_between_ms(start_ms, end_ms)
    by_year: dict[int, list[tuple[int, int]]] = {}
    for y, m in months:
        by_year.setdefault(y, []).append((y, m))

    for yr, ym_list in sorted(by_year.items()):
        dst = _1m_year_path(clean_dir, task, yr)
        if yr < cur_year and dst.exists() and dst.stat().st_size > 200:
            continue
        yr_tables: list[pa.Table] = []
        for y, m in ym_list:
            if (y, m) < cur_ym:
                ym_nodash = f"{y:04d}{m:02d}"
                ym_dash = f"{y:04d}-{m:02d}"
                url = f"https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/{ym_nodash}/{task.native_sym}-candlesticks-{ym_dash}.zip"
                zbytes = _req_bytes(client_proxy, url)
                if zbytes:
                    try:
                        with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
                            cnames = [n for n in zf.namelist() if n.endswith(".csv")]
                            if cnames:
                                csv_tbl = pacsv.read_csv(
                                    zf.open(cnames[0]),
                                    convert_options=pacsv.ConvertOptions(
                                        column_types={
                                            "open": pa.float64(),
                                            "high": pa.float64(),
                                            "low": pa.float64(),
                                            "close": pa.float64(),
                                            "vol": pa.float64(),
                                            "vol_ccy": pa.float64(),
                                            "vol_quote": pa.float64(),
                                            "open_time": pa.int64(),
                                        }
                                    ),
                                )
                                n = csv_tbl.num_rows
                                if n > 0:
                                    vol_col = csv_tbl.column("vol_ccy") if task.market == "perp" else csv_tbl.column("vol")
                                    yr_tables.append(
                                        pa.Table.from_arrays(
                                            [
                                                csv_tbl.column("open_time"),
                                                pa.repeat(pa.scalar(task.sid, type=pa.string()), n),
                                                csv_tbl.column("open"),
                                                csv_tbl.column("high"),
                                                csv_tbl.column("low"),
                                                csv_tbl.column("close"),
                                                vol_col,
                                                csv_tbl.column("vol_quote"),
                                                pa.repeat(pa.scalar(0, type=pa.int64()), n),
                                                pa.repeat(pa.scalar("24x7", type=pa.string()), n),
                                                pa.repeat(pa.scalar(task.source_tag, type=pa.string()), n),
                                            ],
                                            schema=BARS_1M_SCHEMA,
                                        )
                                    )
                    except Exception as exc:
                        logger.debug("OKX zip parse err %s %s: %s", task.native_sym, ym_dash, exc)
            else:
                # Current incomplete month via REST 300-bar pagination
                m_start_ms = int(datetime(y, m, 1, tzinfo=timezone.utc).timestamp() * 1000)
                tail_rows: list[tuple[int, float, float, float, float, float, float, int]] = []
                r0 = _req_json(client_proxy, "GET", f"https://www.okx.com/api/v5/market/candles?instId={task.native_sym}&bar=1m&limit=300")
                d0 = (r0 or {}).get("data") or []
                cursor = ""
                for it in d0:
                    vol = float(it[6]) if task.market == "perp" else float(it[5])
                    tail_rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), vol, float(it[7]), 0))
                if d0:
                    cursor = str(d0[-1][0])
                for _ in range(160):
                    if not cursor or int(cursor) <= m_start_ms:
                        break
                    r = _req_json(
                        client_proxy,
                        "GET",
                        f"https://www.okx.com/api/v5/market/history-candles?instId={task.native_sym}&bar=1m&after={cursor}&limit=100",
                    )
                    data = (r or {}).get("data") or []
                    if not data:
                        break
                    for it in data:
                        if int(it[0]) >= m_start_ms:
                            vol = float(it[6]) if task.market == "perp" else float(it[5])
                            tail_rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), vol, float(it[7]), 0))
                    cursor = str(data[-1][0])
                    time.sleep(0.06)
                t_tbl = _rows_to_1m_table(tail_rows, task)
                if t_tbl is not None:
                    yr_tables.append(t_tbl)

        if yr_tables:
            merged = _dedup_sort_1m_arrow(pa.concat_tables(yr_tables))
            _atomic_write_table(merged, dst)


def _backfill_gate_symbol_1m(
    client_direct: httpx.Client,
    client_proxy: httpx.Client,
    clean_dir: Path,
    task: InstrumentTask,
    cur_year: int,
    cur_ym: tuple[int, int],
) -> None:
    start_ms, end_ms = _get_1d_bounds_ms(clean_dir, task)
    y0 = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).year
    y1 = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc).year

    if task.market == "perp":
        # Direct CDN monthly .csv.gz: [ts_sec, vol_contracts, close, high, low, open]
        months = _months_between_ms(start_ms, end_ms)
        by_year: dict[int, list[tuple[int, int]]] = {}
        for y, m in months:
            by_year.setdefault(y, []).append((y, m))
        for yr, ym_list in sorted(by_year.items()):
            dst = _1m_year_path(clean_dir, task, yr)
            if yr < cur_year and dst.exists() and dst.stat().st_size > 200:
                continue
            yr_tables: list[pa.Table] = []
            for y, m in ym_list:
                if (y, m) < cur_ym:
                    ym_str = f"{y:04d}{m:02d}"
                    url = f"https://download.gatedata.org/futures_usdt/candlesticks_1m/{ym_str}/{task.native_sym}-{ym_str}.csv.gz"
                    gz_bytes = _req_bytes(client_direct, url)
                    if gz_bytes:
                        try:
                            raw_csv = gzip.decompress(gz_bytes)
                            csv_tbl = pacsv.read_csv(
                                io.BytesIO(raw_csv),
                                read_options=pacsv.ReadOptions(
                                    column_names=["ts_s", "raw_v", "close", "high", "low", "open"]
                                ),
                                convert_options=pacsv.ConvertOptions(
                                    column_types={
                                        "ts_s": pa.int64(),
                                        "raw_v": pa.float64(),
                                        "close": pa.float64(),
                                        "high": pa.float64(),
                                        "low": pa.float64(),
                                        "open": pa.float64(),
                                    }
                                ),
                            )
                            n = csv_tbl.num_rows
                            if n > 0:
                                ts_col = pc.multiply(csv_tbl.column("ts_s"), pa.scalar(1000, type=pa.int64()))
                                vol_col = pc.multiply(pc.abs(csv_tbl.column("raw_v")), pa.scalar(task.mult, type=pa.float64()))
                                qv_col = pc.multiply(vol_col, csv_tbl.column("close"))
                                yr_tables.append(
                                    pa.Table.from_arrays(
                                        [
                                            ts_col,
                                            pa.repeat(pa.scalar(task.sid, type=pa.string()), n),
                                            csv_tbl.column("open"),
                                            csv_tbl.column("high"),
                                            csv_tbl.column("low"),
                                            csv_tbl.column("close"),
                                            vol_col,
                                            qv_col,
                                            pa.repeat(pa.scalar(0, type=pa.int64()), n),
                                            pa.repeat(pa.scalar("24x7", type=pa.string()), n),
                                            pa.repeat(pa.scalar(task.source_tag, type=pa.string()), n),
                                        ],
                                        schema=BARS_1M_SCHEMA,
                                    )
                                )
                        except Exception as exc:
                            logger.debug("Gate gz parse err %s %s: %s", task.native_sym, ym_str, exc)
                else:
                    # Current incomplete month via V4 REST (1,000 bars/call)
                    m_start_s = int(datetime(y, m, 1, tzinfo=timezone.utc).timestamp())
                    to_s = int(time.time())
                    tail_rows: list[tuple[int, float, float, float, float, float, float, int]] = []
                    for _ in range(55):
                        if to_s <= m_start_s:
                            break
                        r = _req_json(
                            client_proxy,
                            "GET",
                            f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={task.native_sym}&interval=1m&to={to_s}&limit=1000",
                        )
                        if not isinstance(r, list) or not r:
                            break
                        for it in r:
                            t_s = int(it["t"])
                            if t_s >= m_start_s:
                                vol = abs(float(it.get("v") or 0.0)) * task.mult
                                qv = float(it.get("sum") or (vol * float(it["c"])))
                                tail_rows.append((t_s * 1000, float(it["o"]), float(it["h"]), float(it["l"]), float(it["c"]), vol, qv, 0))
                        oldest = min(int(it["t"]) for it in r)
                        if oldest >= to_s or len(r) < 10:
                            break
                        to_s = oldest - 60
                    t_tbl = _rows_to_1m_table(tail_rows, task)
                    if t_tbl is not None:
                        yr_tables.append(t_tbl)
            if yr_tables:
                _atomic_write_table(_dedup_sort_1m_arrow(pa.concat_tables(yr_tables)), dst)
    else:
        # Gate Spot: V4 REST 1,000 bars/call (note Gate spot retains ~10,000 recent 1m bars on public REST; paginate until empty)
        for yr in range(y1, y0 - 1, -1):
            dst = _1m_year_path(clean_dir, task, yr)
            if yr < cur_year and dst.exists() and dst.stat().st_size > 200:
                continue
            yr_s = max(int(start_ms // 1000), int(datetime(yr, 1, 1, tzinfo=timezone.utc).timestamp()))
            yr_e = min(int(end_ms // 1000), int(datetime(yr + 1, 1, 1, tzinfo=timezone.utc).timestamp()) - 60)
            to_s = yr_e
            rows: list[tuple[int, float, float, float, float, float, float, int]] = []
            hit_end = False
            for _ in range(530):
                if to_s < yr_s:
                    break
                r = _req_json(
                    client_proxy,
                    "GET",
                    f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={task.native_sym}&interval=1m&to={to_s}&limit=1000",
                )
                if not isinstance(r, list) or not r:
                    hit_end = True
                    break
                for it in r:
                    t_s = int(it[0])
                    if yr_s <= t_s <= yr_e:
                        rows.append((t_s * 1000, float(it[5]), float(it[3]), float(it[4]), float(it[2]), float(it[6]), float(it[1]), 0))
                oldest = min(int(it[0]) for it in r)
                if oldest >= to_s or len(r) < 10:
                    hit_end = True
                    break
                to_s = oldest - 60
            tbl = _rows_to_1m_table(rows, task)
            if tbl is not None:
                _atomic_write_table(tbl, dst)
            if hit_end and not rows:
                break


def _backfill_paginated_symbol_1m(
    client: httpx.Client,
    clean_dir: Path,
    task: InstrumentTask,
    cur_year: int,
    bg_pool: _BitgetLanePool | None = None,
) -> None:
    """Year-sharded backwards 1m pagination for Bybit, MEXC, Bitget, Coinbase, Deribit, HL, dYdX, GMX, DEXs."""
    start_ms, end_ms = _get_1d_bounds_ms(clean_dir, task)
    y0 = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).year
    y1 = datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc).year

    # GMX v2 returns its entire rolling 1m history in a single call
    if task.exchange == "gmx":
        dst = _1m_year_path(clean_dir, task, cur_year)
        if dst.exists() and dst.stat().st_size > 200 and (time.time() - dst.stat().st_mtime) < 172_800:
            return
        r = _req_json(client, "GET", f"https://arbitrum-api.gmxinfra.io/prices/candles?tokenSymbol={task.native_sym}&period=1m")
        cands = (r or {}).get("candles") or []
        rows = [(int(it[0]) * 1000, float(it[1]), float(it[2]), float(it[3]), float(it[4]), 0.0, 0.0, 0) for it in cands]
        tbl = _rows_to_1m_table(rows, task)
        if tbl is not None:
            _atomic_write_table(tbl, dst)
        return

    # GeckoTerminal DEX pools: fetch rolling 1m depth (paced strictly via _LIMITERS['gecko'])
    if task.exchange not in ("bybit", "mexc", "bitget", "coinbase", "deribit", "hyperliquid", "dydx"):
        dst = _1m_year_path(clean_dir, task, cur_year)
        if dst.exists() and dst.stat().st_size > 200:
            return
        before_ts = 0
        rows = []
        for _ in range(30):
            _LIMITERS["gecko"].acquire()
            u = f"https://api.geckoterminal.com/api/v2/networks/{task.extra}/pools/{task.native_sym}/ohlcv/minute?aggregate=1&limit=1000"
            if before_ts > 0:
                u += f"&before_timestamp={before_ts}"
            r = _req_json(client, "GET", u, retries=4, sleep_base=2.5)
            lst = (((r or {}).get("data") or {}).get("attributes") or {}).get("ohlcv_list") or []
            if not lst:
                break
            for it in lst:
                ts = int(it[0]) * 1000
                o, h, l, c, qv = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                rows.append((ts, o, h, l, c, (qv / c) if c > 0 else 0.0, qv, 0))
            oldest = min(int(x[0]) for x in lst)
            if len(lst) < 100 or (before_ts > 0 and oldest >= before_ts):
                break
            before_ts = oldest
        tbl = _rows_to_1m_table(rows, task)
        if tbl is not None:
            _atomic_write_table(tbl, dst)
        return

    # Skip sunset zero-volume Coinbase INTX perps
    if task.exchange == "coinbase" and task.market == "perp":
        return

    lim = _LIMITERS.get(task.exchange)

    # Newest-year-first backwards pagination; skip any year file already completed (including cur_year <14d old!)
    for yr in range(y1, y0 - 1, -1):
        dst = _1m_year_path(clean_dir, task, yr)
        if dst.exists() and dst.stat().st_size > 200 and (yr < cur_year or (time.time() - dst.stat().st_mtime) < 1_209_600):
            continue
        yr_s_ms = max(start_ms, int(datetime(yr, 1, 1, tzinfo=timezone.utc).timestamp() * 1000))
        yr_e_ms = min(end_ms, int(datetime(yr + 1, 1, 1, tzinfo=timezone.utc).timestamp() * 1000) - 60_000)
        if yr_e_ms < yr_s_ms:
            continue

        rows = []
        exhausted_history = False

        if task.exchange == "bybit":
            cat = "linear" if task.market == "perp" else "spot"
            cur_e = yr_e_ms
            for _ in range(540):
                if cur_e < yr_s_ms:
                    break
                if lim:
                    lim.acquire()
                u = f"https://api.bybit.com/v5/market/kline?category={cat}&symbol={task.native_sym}&interval=1&start={yr_s_ms}&end={cur_e}&limit=1000"
                r = _req_json(client, "GET", u)
                lst = ((r or {}).get("result") or {}).get("list") or []
                if not lst:
                    break
                for it in lst:
                    rows.append((int(it[0]), float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6]), 0))
                oldest = min(int(x[0]) for x in lst)
                if oldest >= cur_e or len(lst) < 5:
                    break
                cur_e = oldest - 60_000

        elif task.exchange == "mexc":
            if task.market == "perp":
                dom = task.extra or "https://contract.mexc.co"
                cur_e_s = yr_e_ms // 1000
                yr_s_s = yr_s_ms // 1000
                for _ in range(280):
                    if cur_e_s < yr_s_s:
                        break
                    s_s = max(yr_s_s, cur_e_s - 1999 * 60)
                    r = _req_json(client, "GET", f"{dom}/api/v1/contract/kline/{task.native_sym}?interval=Min1&start={s_s}&end={cur_e_s}")
                    d = (r or {}).get("data") or {}
                    t_arr = d.get("time") or []
                    if not t_arr:
                        exhausted_history = True
                        break
                    o_a, h_a, l_a, c_a, v_a, q_a = d["open"], d["high"], d["low"], d["close"], d["vol"], d["amount"]
                    for i in range(len(t_arr)):
                        rows.append((int(t_arr[i]) * 1000, float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i]), float(v_a[i]) * task.mult, float(q_a[i]), 0))
                    cur_e_s = s_s - 60
            else:
                cur_e = yr_e_ms
                for _ in range(540):
                    if cur_e < yr_s_ms:
                        break
                    r = _req_json(client, "GET", f"https://api.mexc.com/api/v3/klines?symbol={task.native_sym}&interval=1m&endTime={cur_e}&limit=1000")
                    if not isinstance(r, list) or not r:
                        exhausted_history = True
                        break
                    for it in r:
                        ts = int(it[0])
                        if yr_s_ms <= ts <= yr_e_ms:
                            rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[7]), 0))
                    oldest = min(int(x[0]) for x in r)
                    if oldest >= cur_e or len(r) < 10:
                        exhausted_history = True
                        break
                    cur_e = oldest - 1

        elif task.exchange == "bitget":
            cur_e = yr_e_ms + 60_000
            # Fast phase 1: recent ~32 days via /market/candles (1,000 bars/call, 5x faster, independent 20 rps bucket)
            recent_floor_ms = int(time.time() * 1000) - 32 * 86_400_000
            if cur_e > recent_floor_ms:
                ep_fast = (
                    f"https://api.bitget.com/api/v2/mix/market/candles?symbol={task.native_sym}&productType=USDT-FUTURES&granularity=1m&limit=1000"
                    if task.market == "perp"
                    else f"https://api.bitget.com/api/v2/spot/market/candles?symbol={task.native_sym}&granularity=1min&limit=1000"
                )
                for _ in range(60):
                    if cur_e <= max(yr_s_ms, recent_floor_ms):
                        break
                    if bg_pool is not None:
                        r = bg_pool.get_json(client, task.market, True, f"{ep_fast}&endTime={cur_e}")
                    else:
                        if lim:
                            lim.acquire()
                        r = _req_json(client, "GET", f"{ep_fast}&endTime={cur_e}")
                    data = (r or {}).get("data") or []
                    if not data:
                        break
                    for it in data:
                        ts = int(it[0])
                        if yr_s_ms <= ts <= yr_e_ms:
                            rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6]), 0))
                    oldest = min(int(x[0]) for x in data)
                    if oldest >= cur_e or len(data) < 5:
                        break
                    cur_e = oldest

            # Phase 2: older history via /market/history-candles (200 bars/call, multi-lane per-IP 4.3 rps)
            ep = (
                f"https://api.bitget.com/api/v2/mix/market/history-candles?symbol={task.native_sym}&productType=USDT-FUTURES&granularity=1m&limit=200"
                if task.market == "perp"
                else f"https://api.bitget.com/api/v2/spot/market/history-candles?symbol={task.native_sym}&granularity=1min&limit=200"
            )
            for _ in range(2700):
                if cur_e <= yr_s_ms:
                    break
                if bg_pool is not None:
                    r = bg_pool.get_json(client, task.market, False, f"{ep}&endTime={cur_e}")
                else:
                    if lim:
                        lim.acquire()
                    r = _req_json(client, "GET", f"{ep}&endTime={cur_e}")
                if r is None:
                    break
                data = r.get("data") or []
                if not data:
                    exhausted_history = True
                    break
                for it in data:
                    ts = int(it[0])
                    if yr_s_ms <= ts <= yr_e_ms:
                        rows.append((ts, float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5]), float(it[6]), 0))
                oldest = min(int(x[0]) for x in data)
                if oldest >= cur_e or len(data) < 5:
                    exhausted_history = True
                    break
                cur_e = oldest

        elif task.exchange == "coinbase":
            cur_e_s = yr_e_ms // 1000
            yr_s_s = yr_s_ms // 1000
            step = 295 * 60
            empty_streak = 0
            for _ in range(1800):
                if cur_e_s < yr_s_s:
                    break
                if lim:
                    lim.acquire()
                s_s = max(yr_s_s, cur_e_s - step)
                got_any = False
                iso_s = datetime.fromtimestamp(s_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                iso_e = datetime.fromtimestamp(cur_e_s, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                u = f"https://api.exchange.coinbase.com/products/{task.native_sym}/candles?granularity=60&start={iso_s}&end={iso_e}"
                r = _req_json(client, "GET", u)
                if isinstance(r, list) and r:
                    got_any = True
                    for it in r:
                        ts = int(it[0]) * 1000
                        l, h, o, c, v = float(it[1]), float(it[2]), float(it[3]), float(it[4]), float(it[5])
                        rows.append((ts, o, h, l, c, v, v * c, 0))
                empty_streak = 0 if got_any else (empty_streak + 1)
                if empty_streak >= 4:
                    break
                cur_e_s = s_s - 60

        elif task.exchange == "deribit":
            cur_e = yr_e_ms
            step_ms = 4900 * 60_000
            empty_streak = 0
            for _ in range(115):
                if cur_e < yr_s_ms:
                    break
                if lim:
                    lim.acquire()
                s_ms = max(yr_s_ms, cur_e - step_ms)
                u = (
                    f"https://www.deribit.com/api/v2/public/get_tradingview_chart_data"
                    f"?instrument_name={task.native_sym}&start_timestamp={s_ms}&end_timestamp={cur_e}&resolution=1"
                )
                r = _req_json(client, "GET", u)
                res = (r or {}).get("result") or {}
                ticks = res.get("ticks") or []
                if ticks:
                    empty_streak = 0
                    o_a, h_a, l_a, c_a, v_a = res["open"], res["high"], res["low"], res["close"], res["volume"]
                    cost_a = res.get("cost") or [0.0] * len(ticks)
                    for i in range(len(ticks)):
                        rows.append((int(ticks[i]), float(o_a[i]), float(h_a[i]), float(l_a[i]), float(c_a[i]), float(v_a[i]), float(cost_a[i]), 0))
                else:
                    empty_streak += 1
                    if empty_streak >= 3:
                        break
                cur_e = s_ms - 60_000

        elif task.exchange == "hyperliquid":
            cur_e = yr_e_ms
            step_ms = 4950 * 60_000
            for _ in range(115):
                if cur_e < yr_s_ms:
                    break
                if lim:
                    lim.acquire()
                s_ms = max(yr_s_ms, cur_e - step_ms)
                r = _req_json(
                    client,
                    "POST",
                    "https://api.hyperliquid.xyz/info",
                    json={"type": "candleSnapshot", "req": {"coin": task.native_sym, "interval": "1m", "startTime": s_ms, "endTime": cur_e}},
                )
                if not isinstance(r, list) or not r:
                    exhausted_history = True
                    break
                for it in r:
                    c, v = float(it["c"]), float(it["v"])
                    rows.append((int(it["t"]), float(it["o"]), float(it["h"]), float(it["l"]), c, v, v * c, int(it.get("n") or 0)))
                cur_e = s_ms - 60_000

        elif task.exchange == "dydx":
            to_iso = datetime.fromtimestamp(yr_e_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            for _ in range(540):
                if lim:
                    lim.acquire()
                u = f"https://indexer.dydx.trade/v4/candles/perpetualMarkets/{task.native_sym}?resolution=1MIN&toISO={to_iso}&limit=1000"
                r = _req_json(client, "GET", u)
                cands = (r or {}).get("candles") or []
                if not cands:
                    exhausted_history = True
                    break
                oldest = yr_e_ms
                for it in cands:
                    ts = int(datetime.fromisoformat(str(it["startedAt"]).replace("Z", "+00:00")).timestamp() * 1000)
                    oldest = min(oldest, ts)
                    if yr_s_ms <= ts <= yr_e_ms:
                        rows.append(
                            (
                                ts,
                                float(it["open"]),
                                float(it["high"]),
                                float(it["low"]),
                                float(it["close"]),
                                float(it.get("baseTokenVolume") or 0.0),
                                float(it.get("usdVolume") or 0.0),
                                int(it.get("trades") or 0),
                            )
                        )
                if oldest < yr_s_ms or len(cands) < 20:
                    if len(cands) < 20:
                        exhausted_history = True
                    break
                to_iso = datetime.fromtimestamp((oldest - 60_000) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")

        tbl = _rows_to_1m_table(rows, task)
        if tbl is not None:
            _atomic_write_table(tbl, dst)
            del tbl
        del rows
        if exhausted_history:
            break


def run_tier2_klines_backfill() -> None:
    s = get_settings()
    s.ensure_dirs()
    status_file = s.meta_dir / "tier2_klines_status.json"
    tracker = Tier2Tracker(status_file)

    prio = _load_universe_priority()
    catalogs = discover_all_catalogs(s.crypto_proxy_url, prio)

    onchain_1m_tasks = _sort_tasks(
        catalogs["hyperliquid"] + catalogs["dydx"] + catalogs["gmx"] + catalogs["dex_pools"]
    )
    cb_db_1m_tasks = _sort_tasks(catalogs["coinbase"] + catalogs["deribit"])

    scope = {
        "total_1d_pairs": sum(len(v) for v in catalogs.values()),
        "okx_pairs": len(catalogs["okx"]),
        "bybit_pairs": len(catalogs["bybit"]),
        "gate_pairs": len(catalogs["gate"]),
        "bitget_pairs": len(catalogs["bitget"]),
        "mexc_pairs": len(catalogs["mexc"]),
        "cb_deribit_pairs": len(cb_db_1m_tasks),
        "onchain_pairs": len(onchain_1m_tasks),
    }
    tracker.set_scope(scope)

    # Initialize stage rows so dashboard displays exact totals from second 1
    init_stages = [
        ("t2_all_1d", scope["total_1d_pairs"], "准备拉取全平台 1d 日K..."),
        ("t2_okx_1m", scope["okx_pairs"], "等待日K边界完成后启动 OKX 月度归档包拉取"),
        ("t2_bybit_1m", scope["bybit_pairs"], "等待日K边界完成后启动 Bybit 千根并发拉取"),
        ("t2_gate_1m", scope["gate_pairs"], "等待日K边界完成后启动 Gate 直连归档包拉取"),
        ("t2_mexc_1m", scope["mexc_pairs"], "等待日K边界完成后启动 MEXC 千根翻页拉取"),
        ("t2_cb_deribit_1m", scope["cb_deribit_pairs"], "等待日K边界完成后启动 Coinbase + Deribit 1m"),
        ("t2_onchain_1m", scope["onchain_pairs"], "等待日K边界完成后启动 Hyperliquid/dYdX/DEX 1m"),
        ("t2_bitget_1m", scope["bitget_pairs"], "等待日K边界完成后启动 Bitget 1m"),
    ]
    for st_key, tot, msg in init_stages:
        if st_key not in tracker.state.get("stages", {}):
            tracker.update(st_key, 0, tot, detail=msg, mark_current=False)

    # Phase 2A: Skip immediately if already 100% completed on previous run
    prev_1d = tracker.state.get("stages", {}).get("t2_all_1d", {})
    if prev_1d.get("pct", 0) >= 100.0 and prev_1d.get("done", 0) >= 6000:
        logger.info("=== Phase 2A: All-Venues 1d already 100%% completed (%s), skipping directly to Phase 2B ===", prev_1d.get("done"))
    else:
        logger.info("=== Phase 2A: Starting All-Venues 1d Daily K-line Backfill (%d pairs) ===", scope["total_1d_pairs"])
        run_phase2a_all_1d(s.clean_dir, s.crypto_proxy_url, catalogs, tracker)

    # Phase 2B: Concurrent Multi-Venue + Safe Intra-Venue Multi-Thread 1m Pipelines
    now_dt = datetime.now(timezone.utc)
    cur_year = now_dt.year
    cur_ym = (now_dt.year, now_dt.month)

    venue_workers_map = {
        "t2_bybit_1m": 6,        # 6 workers <= 24 req/s (official limit 120 req/s)
        "t2_bitget_1m": 18,      # 9 perp + 9 spot workers across 9 independent exit-IP proxy lanes
        "t2_cb_deribit_1m": 3,   # 3 workers <= 7.8 req/s CB / 12 req/s Deribit
        "t2_onchain_1m": 4,      # 3 workers for dYdX/HL/GMX + 1 paced GeckoTerminal
        "t2_okx_1m": 2,
        "t2_gate_1m": 2,
        "t2_mexc_1m": 2,
    }

    def _run_1m_pipeline(stage_key: str, tasks: list[InstrumentTask]) -> None:
        tot = len(tasks)
        prev_st = tracker.state.get("stages", {}).get(stage_key, {})
        if prev_st.get("pct", 0) >= 100.0 and prev_st.get("done", 0) >= tot and tot > 0:
            logger.info("Stage [%s] already 100%% completed (%d/%d), skipping", stage_key, tot, tot)
            return

        bg_pool = _BitgetLanePool(s.crypto_proxy_url) if stage_key == "t2_bitget_1m" else None
        w_cnt = max(6, len(bg_pool.lanes) * 4) if bg_pool is not None else venue_workers_map.get(stage_key, 2)
        lane_tag = f"[{w_cnt}线程·{len(bg_pool.lanes)}专线加速]" if bg_pool is not None else f"[{w_cnt}线程加速]"
        logger.info("Stage [%s] starting safe concurrent backfill (%d tasks, %d workers)", stage_key, tot, w_cnt)
        done_lock = threading.Lock()
        done_cnt = 0

        try:
            with _make_client(s.crypto_proxy_url, timeout=25.0) as cp, _make_client(None, timeout=25.0) as cd:
                def _one_symbol(task: InstrumentTask) -> None:
                    nonlocal done_cnt
                    try:
                        if task.exchange == "okx":
                            _backfill_okx_symbol_1m(cp, s.clean_dir, task, cur_year, cur_ym)
                        elif task.exchange == "gate":
                            _backfill_gate_symbol_1m(cd, cp, s.clean_dir, task, cur_year, cur_ym)
                        else:
                            _backfill_paginated_symbol_1m(cp, s.clean_dir, task, cur_year, bg_pool=bg_pool)
                    except Exception as exc:
                        logger.warning("1m symbol failed %s: %s", task.sid, exc)
                    with done_lock:
                        done_cnt += 1
                        cur_d = done_cnt
                        if cur_d == 1 or cur_d % 2 == 0 or cur_d == tot:
                            tracker.update(
                                stage_key,
                                cur_d,
                                tot,
                                detail=f"{lane_tag} {task.exchange.upper()} {task.canon_sym}",
                                mark_current=True,
                            )
                        if cur_d % 6 == 0:
                            gc.collect()
                            pa.default_memory_pool().release_unused()

                if stage_key == "t2_onchain_1m":
                    fast_tasks = [t for t in tasks if t.exchange in ("dydx", "hyperliquid", "gmx")]
                    gecko_tasks = [t for t in tasks if t.exchange not in ("dydx", "hyperliquid", "gmx")]
                    with ThreadPoolExecutor(max_workers=3) as p_fast, ThreadPoolExecutor(max_workers=1) as p_gecko:
                        futs = [p_fast.submit(_one_symbol, t) for t in fast_tasks] + [p_gecko.submit(_one_symbol, t) for t in gecko_tasks]
                        for sf in as_completed(futs):
                            sf.result()
                elif stage_key == "t2_bitget_1m":
                    perp_tasks = [t for t in tasks if t.market == "perp"]
                    spot_tasks = [t for t in tasks if t.market != "perp"]
                    half_w = max(2, w_cnt // 2)
                    with ThreadPoolExecutor(max_workers=half_w) as p_perp, ThreadPoolExecutor(max_workers=half_w) as p_spot:
                        futs = [p_perp.submit(_one_symbol, t) for t in perp_tasks] + [p_spot.submit(_one_symbol, t) for t in spot_tasks]
                        for sf in as_completed(futs):
                            sf.result()
                else:
                    with ThreadPoolExecutor(max_workers=w_cnt) as sub_pool:
                        futs = [sub_pool.submit(_one_symbol, t) for t in tasks]
                        for sf in as_completed(futs):
                            sf.result()
        finally:
            if bg_pool is not None:
                bg_pool.close()

        tracker.update(stage_key, tot, tot, detail=f"已完成 ({tot}/{tot})", mark_current=True)

    pipelines = [
        ("t2_okx_1m", catalogs["okx"]),
        ("t2_gate_1m", catalogs["gate"]),
        ("t2_mexc_1m", catalogs["mexc"]),
        ("t2_onchain_1m", onchain_1m_tasks),
        ("t2_bybit_1m", catalogs["bybit"]),
        ("t2_cb_deribit_1m", cb_db_1m_tasks),
        ("t2_bitget_1m", catalogs["bitget"]),
    ]

    logger.info("=== Phase 2B: Starting Safe Concurrent Multi-Venue 1m Pipelines ===")
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = [pool.submit(_run_1m_pipeline, sk, tl) for sk, tl in pipelines if tl]
        for f in as_completed(futs):
            f.result()

    tracker.finish()
    logger.info("Tier-2 Multi-Exchange & On-Chain 1d + 1m K-line backfill completed!")


if __name__ == "__main__":
    run_tier2_klines_backfill()
