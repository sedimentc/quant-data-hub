"""Altcoin / Squeeze OI Anomaly Monitor Engine:
- Circulating Supply & Market Cap Universe (CoinMarketCap bulk + Binance products + CoinGecko cross-check)
- Multi-Chain Token Deployment & On-Chain Supply Probe (EVM BSC/ETH/ARB/BASE/OP/MATIC + TON + Solana)
- User Chain-Exclusion & Effective Circulating Supply Overrides (e.g. exclude TON to see BSC-only float)
- Per-Exchange Perpetual Index Price Constituents (Binance, OKX, Gate, KuCoin + live funding intervals)
- Mother Overview Table (`get_oi_overview`) & Single-Coin Real-Time Deep Page (`get_oi_coin_detail`)
"""

from __future__ import annotations

import json
import logging
import math
import os
import queue
import re
import threading
import time
import urllib.parse
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import httpx

from quant_hub.api.alert_engine import (
    ALL_STABLES,
    VENUE_NAMES,
    evaluate_oi_anomaly_alerts,
    get_active_oi_alerts,
    get_alert_delivery_status,
    load_alert_config,
    public_alert_config,
)
from quant_hub.api.live_radar import (
    ASSET_IDENTITY_SPECS,
    TRADFI_FRIENDLY_NAMES,
    VENUE_META,
    VENUE_OI_META,
    filter_consistent_perp_venues,
    get_full_live_state,
    get_oi_warmup_status,
    get_tradfi_syms,
    is_valid_sym,
    normalize_sym,
    resolve_canonical_sym,
    resolve_dw_asset_key,
    resolve_venue_dw_query_ticker,
    update_cached_funding_interval,
)
from quant_hub.collectors.oi_anomaly_collector import (
    HIST_OI_VENUES,
    OI_VENUES,
    backfill_single_coin_8h_5m,
    get_high_freq_syms,
    get_recent_oi_changes,
    get_storage_status,
    query_coin_oi_history,
)
from quant_hub.config import get_settings

logger = logging.getLogger("oi_monitor")

CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

_SUPPLY_LOCK = threading.Lock()
_SUPPLY_READY_EVT = threading.Event()
_SUPPLY_UNIVERSE: dict[str, list[dict[str, Any]]] = {}   # {SYM: [candidates sorted by rank]}
_SUPPLY_LAST_TS: float = 0.0
_SUPPLY_REFRESHING: bool = False

NON_CRYPTO_EQUITY_SYMS = {
    "OPENAI", "SPCX", "SPACEX", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "GOOGL", "GOOG",
    "META", "COIN", "HOOD", "MSTR", "PLTR", "NFLX", "AMD", "INTC", "BABA", "SPY", "QQQ",
    "XAU", "XAG", "XPT", "XPD", "PAXG", "XAUT", "WTI", "BRENT", "EUR", "GBP", "JPY",
    "EURUSD", "GBPUSD", "USDJPY", "USDBRL", "DXY", "CRCL", "ANTHROPIC",
    "EWT", "CATSTK", "NDX100", "NAS100", "NASDAQ100", "UK100", "US100",
    "OURA", "POLYMARKET", "ANDURIL", "KALSHI", "MOONSHOT", "NEURALINK",
    "DELL", "CRWV", "MU", "SNDK", "SQQQ", "IBIT", "MUU", "SKHY", "SKHYNIX", "SKHYSTOCK", "SKHYNIXSTOCK",
    "XOM", "AAOI", "RKLB", "EWY", "NBIS", "CL", "BZ", "COST", "ASTS", "QCOM", "ASML", "TTWO",
    "BRL", "NOK", "CHF", "AUD", "CAD", "USOIL", "BRENTOIL", "NATGAS", "NGAS", "COPPER", "XCU",
    "ALUMINUM", "LEAD", "ZINC",
    "SPX500", "SP500", "US500", "US30", "US2000", "HK50", "HSI", "JP225", "JPN225", "KR200", "GER40",
    "H100", "B200", "VGT", "VT", "VUG", "VXX", "FXI", "INDA", "EWH", "DFEN",
    "TWTSM", "TWDELTA", "TWUMC", "ASE", "KBFG", "NANYA", "FASTRETAILING",
    "LGELECTRONICS", "SOFTBANK", "KIA", "KAKAO", "LGENERGY", "DOOSBOT", "DOOSENER",
    "SSBIOLOGICS", "NETEASE", "ICICIBANK", "BHARTIARTL", "HINDUNILVR", "TCS",
}

_GATE_NON_CRYPTO_CATEGORIES = {
    "stocks", "gstocks", "xstocks", "ondo-stocks",
    "commodities", "forex", "indices", "metals",
}

# Tokenized real-world assets that are genuine transferable on-chain ERC-20 tokens (keep DW routes visible in overview!)
TRANSFERABLE_RWA_TOKENS = frozenset({"PAXG", "XAUT"})

# ERC-7528 / zero native asset sentinels — never real ERC-20 contracts and must never be summed across chains
_NATIVE_PLACEHOLDER_ADDRS = frozenset({
    "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
    "0x0000000000000000000000000000000000000000",
})

# Officially deprecated / migrated contracts: kept inspectable for auditability, excluded from supply sums & denominators
_DEPRECATED_CONTRACTS: dict[tuple[str, str, str], dict[str, str]] = {
    ("ACE", "bsc", "0xc27a719105a987b4c34116223cae8bd8f4b5def4"): {
        "replacement": "0xaa1487fad055c96ba211182e451eec0648e79910",
        "reason": "Fusionist 官方已于 2026-12-01 迁移至新 BSC 合约 (0xaa14…9910)，旧合约已退役，不计入有效发行量与占比",
    },
}

class _TTLLRUCache:
    """Thread-safe bounded LRU + TTL cache to prevent unbounded memory growth inside 550MB cgroup (N6/N40)."""

    def __init__(self, maxsize: int = 128) -> None:
        self._maxsize = max(8, int(maxsize))
        self._lock = threading.Lock()
        self._data: OrderedDict[Any, tuple[float, float, Any]] = OrderedDict()

    def get_entry(self, key: Any) -> tuple[float, Any] | None:
        now = time.time()
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            ts, ttl, val = item
            if ttl > 0 and (now - ts) >= ttl:
                self._data.pop(key, None)
                return None
            self._data.move_to_end(key)
            return ts, val

    def peek(self, key: Any) -> Any | None:
        ent = self.get_entry(key)
        return ent[1] if ent is not None else None

    def set(self, key: Any, val: Any, ttl: float = 0.0, ts: float | None = None) -> None:
        now = ts if ts is not None else time.time()
        with self._lock:
            self._data[key] = (now, float(ttl), val)
            self._data.move_to_end(key)
            if len(self._data) > self._maxsize:
                # Purge expired items first, then evict oldest LRU entries
                expired = [k for k, (t0, tl, _) in self._data.items() if tl > 0 and (now - t0) >= tl]
                for ek in expired:
                    self._data.pop(ek, None)
                while len(self._data) > self._maxsize:
                    self._data.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._data.clear()


_DETAIL_META_CACHE = _TTLLRUCache(maxsize=256)
_INDEX_CONST_CACHE = _TTLLRUCache(maxsize=128)
_FUNDING_ENRICH_CACHE = _TTLLRUCache(maxsize=128)
_KLINE_CACHE = _TTLLRUCache(maxsize=64)
_ALPHA_QUOTES_LOCK = threading.Lock()
_ALPHA_QUOTES_BY_SYM: dict[str, list[dict[str, Any]]] = {}
_ALPHA_QUOTES_TS: float = 0.0
_ONCHAIN_QUOTES_CACHE = _TTLLRUCache(maxsize=128)
_WEB3_AUDIT_CACHE = _TTLLRUCache(maxsize=256)
_OVERVIEW_RESP_CACHE = _TTLLRUCache(maxsize=32)

# Bounded single-worker on-demand 8h backfill queue (replaces raw thread-per-request, N9)
_BACKFILL_QUEUE: queue.Queue[str] = queue.Queue(maxsize=16)
_BACKFILL_ENQUEUED: set[str] = set()
_BACKFILL_Q_LOCK = threading.Lock()
_BACKFILL_WORKER_STARTED = False


def _backfill_worker_loop() -> None:
    while True:
        sym_u = _BACKFILL_QUEUE.get()
        try:
            backfill_single_coin_8h_5m(sym_u, False)
        except Exception as exc:
            logger.debug("On-demand backfill err for %s: %s", sym_u, exc)
        finally:
            with _BACKFILL_Q_LOCK:
                _BACKFILL_ENQUEUED.discard(sym_u)
            _BACKFILL_QUEUE.task_done()


def _enqueue_backfill_8h(sym_u: str) -> None:
    global _BACKFILL_WORKER_STARTED
    with _BACKFILL_Q_LOCK:
        if not _BACKFILL_WORKER_STARTED:
            _BACKFILL_WORKER_STARTED = True
            threading.Thread(target=_backfill_worker_loop, daemon=True, name="oi-on-demand-bf").start()
        if sym_u in _BACKFILL_ENQUEUED:
            return
        try:
            _BACKFILL_QUEUE.put_nowait(sym_u)
            _BACKFILL_ENQUEUED.add(sym_u)
        except queue.Full:
            pass


def invalidate_overview_cache() -> None:
    _OVERVIEW_RESP_CACHE.clear()

_CANONICAL_WRAPPED_ADDRS: dict[str, list[tuple[str, str]]] = {
    "BTC": [("ethereum", "0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599")],
    "ETH": [("ethereum", "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2")],
    "SOL": [("solana", "So11111111111111111111111111111111111111112")],
    "BNB": [("bsc", "0xbb4CdB9CBd36B01bD1cBaEBF2De08d9173bc095c")],
}

_DEX_PRETTY_NAMES: dict[str, str] = {
    "pancakeswap": "PancakeSwap",
    "uniswap": "Uniswap",
    "stonfi": "STON.fi",
    "dedust": "DeDust",
    "raydium": "Raydium",
    "orca": "Orca",
    "meteora": "Meteora",
    "aerodrome": "Aerodrome",
    "velodrome": "Velodrome",
    "sushiswap": "SushiSwap",
    "curve": "Curve",
    "balancer": "Balancer",
    "camelot": "Camelot",
    "quickswap": "QuickSwap",
    "jupiter": "Jupiter",
    "thena": "THENA",
    "biswap": "BiSwap",
    "cetus": "Cetus",
    "turbos": "Turbos",
    "hyperliquid": "Hyperliquid",
}

_CHAIN_PRETTY_NAMES: dict[str, str] = {
    "bsc": "BSC",
    "ethereum": "Ethereum",
    "eth": "Ethereum",
    "ton": "TON",
    "solana": "Solana",
    "arbitrum": "Arbitrum",
    "base": "Base",
    "optimism": "Optimism",
    "polygon": "Polygon",
    "avalanche": "Avalanche",
    "sui": "Sui",
    "tron": "Tron",
}

# Bulk Deposit/Withdraw Status Cache (Gate + Bitget + MEXC, refreshed every 5m) + single-coin live cache (45s)
_DW_LOCK = threading.Lock()
_DW_BULK: dict[str, dict[str, list[dict[str, Any]]]] = {}  # {SYM: {venue: [chain_rows]}}
_GATE_SYNTHETIC_SPOTS: dict[str, str] = {}                 # {SYM: explanation} for Gate closed-loop/invalid-* vouchers
_GATE_NON_CRYPTO_SYMS: dict[str, set[str]] = {}            # {SYM: set(categories)} from Gate /spot/currencies
_DW_BULK_LAST_TS: float = 0.0
_DW_BULK_REFRESHING: bool = False
_DW_WATCHER_STARTED: bool = False
_DW_WATCHER_INTERVAL_SEC: int = 180
_DW_WATCHER_BASELINE_MS: int = 0
_DW_BINANCE_CHECKED_AT = 0.0
_DW_OKX_CHECKED_AT = 0.0
_DW_OKX_LAST_ERR: str = ""
_DW_BYBIT_CHECKED_AT = 0.0
_DW_BYBIT_LAST_ERR: str = ""
_DW_VENUE_CHECKED_AT: dict[str, float] = {}
_DW_SINGLE_CACHE = _TTLLRUCache(maxsize=256)
_DW_STATE_LOG: dict[str, dict[str, Any]] = {}  # {"SYM|venue|net|dep|wd": {s, t, e, lc?, lce?, lo?, loe?, ev?}}
_DW_STATE_LOADED: bool = False

BINANCE_WEB3_CHAIN_ID: dict[str, str] = {
    "bsc": "56",
    "ethereum": "1",
    "ton": "CT_607",
    "solana": "CT_501",
    "arbitrum": "42161",
    "base": "8453",
    "optimism": "10",
    "polygon": "137",
    "avalanche": "43114",
}

GECKOTERMINAL_NET_ID: dict[str, str] = {
    "bsc": "bsc",
    "ethereum": "eth",
    "ton": "ton",
    "solana": "solana",
    "arbitrum": "arbitrum",
    "base": "base",
    "optimism": "optimism",
    "polygon": "polygon_pos",
    "avalanche": "avax",
}

# Public read-only RPCs for on-chain ERC20 totalSupply() cross-check
EVM_PUBLIC_RPCS: dict[str, tuple[str, str]] = {
    "binance-smart-chain": ("BNB Smart Chain (BSC)", "https://bsc-dataseed.binance.org/"),
    "bnb smart chain (bep20)": ("BNB Smart Chain (BSC)", "https://bsc-dataseed.binance.org/"),
    "ethereum": ("Ethereum (ERC20)", "https://cloudflare-eth.com"),
    "arbitrum-one": ("Arbitrum One", "https://arb1.arbitrum.io/rpc"),
    "arbitrum": ("Arbitrum One", "https://arb1.arbitrum.io/rpc"),
    "base": ("Base", "https://mainnet.base.org"),
    "optimistic-ethereum": ("Optimism", "https://mainnet.optimism.io"),
    "optimism": ("Optimism", "https://mainnet.optimism.io"),
    "polygon-pos": ("Polygon", "https://polygon-rpc.com"),
    "polygon": ("Polygon", "https://polygon-rpc.com"),
    "avalanche": ("Avalanche C-Chain", "https://api.avax.network/ext/bc/C/rpc"),
}


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def _make_client(proxy_url: str | None = None, timeout: float = 10.0) -> httpx.Client:
    eff_proxy = proxy_url if proxy_url is not None else get_settings().crypto_proxy_url
    kwargs: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": True,
        "headers": {"User-Agent": CHROME_UA, "Accept": "application/json"},
    }
    if eff_proxy:
        kwargs["proxy"] = eff_proxy
    return httpx.Client(**kwargs)


def _supply_cache_path() -> Path:
    return get_settings().meta_dir / "oi_supply_universe_cache.json"


def _overrides_path() -> Path:
    return get_settings().meta_dir / "oi_supply_overrides.json"


def _dw_notes_path() -> Path:
    return get_settings().meta_dir / "oi_dw_notes.json"


# ---------------------------------------------------------------------------
# User Custom Deposit/Withdraw Venue Notes (Editable & Persisted)
# ---------------------------------------------------------------------------

_NOTES_FILE_LOCK = threading.Lock()
_OVERRIDES_FILE_LOCK = threading.Lock()


def _atomic_write_json(path: Path, data: Any) -> None:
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


def get_dw_notes(sym: str | None = None) -> dict[str, Any]:
    p = _dw_notes_path()
    data: dict[str, dict[str, str]] = {}
    with _NOTES_FILE_LOCK:
        if p.exists():
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    data = raw
            except Exception:
                pass
    if sym is not None:
        sym_u = normalize_sym(sym)
        row = data.get(sym_u)
        return dict(row) if isinstance(row, dict) else {}
    return data


def save_dw_note(sym: str, venue: str, note: str) -> dict[str, str]:
    sym_u = normalize_sym(sym)
    ven_l = re.sub(r"[^a-z0-9_]", "", venue.lower())[:24]
    if not sym_u or not ven_l:
        return {}
    with _NOTES_FILE_LOCK:
        p = _dw_notes_path()
        all_notes: dict[str, dict[str, str]] = {}
        if p.exists():
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    all_notes = raw
            except Exception:
                pass
        if sym_u not in all_notes and len(all_notes) >= 500:
            all_notes.pop(next(iter(all_notes)), None)
        sym_map = dict(all_notes.get(sym_u) or {})
        clean_note = str(note or "").strip()[:240]
        if clean_note:
            sym_map[ven_l] = clean_note
        else:
            sym_map.pop(ven_l, None)
        if sym_map:
            all_notes[sym_u] = sym_map
        else:
            all_notes.pop(sym_u, None)
        _atomic_write_json(p, all_notes)
        invalidate_overview_cache()
        return sym_map


# ---------------------------------------------------------------------------
# User Chain-Exclusion & Effective Circulating Supply Overrides
# ---------------------------------------------------------------------------

def get_supply_overrides() -> dict[str, dict[str, Any]]:
    p = _overrides_path()
    with _OVERRIDES_FILE_LOCK:
        if p.exists():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
    return {}


def save_supply_override(
    sym: str,
    custom_circ_supply: float | None = None,
    excluded_chains: list[str] | None = None,
    prefer_source: str | None = None,
    adopted_circ_supply: float | None = None,
    note: str | None = None,
    reset: bool = False,
) -> dict[str, Any]:
    sym_u = normalize_sym(sym)
    if not sym_u:
        raise ValueError("invalid sym")
    with _OVERRIDES_FILE_LOCK:
        p = _overrides_path()
        ov: dict[str, dict[str, Any]] = {}
        if p.exists():
            try:
                raw = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    ov = raw
            except Exception:
                pass
        if reset:
            ov.pop(sym_u, None)
        else:
            if sym_u not in ov and len(ov) >= 500:
                ov.pop(next(iter(ov)), None)
            entry = dict(ov.get(sym_u) or {})
            if custom_circ_supply is not None:
                cval = _f(custom_circ_supply, -1.0)
                if cval < 0 or not math.isfinite(cval) or cval > 1e16:
                    raise ValueError("custom_circ_supply 超出合理范围")
                if cval > 0:
                    entry["custom_circ_supply"] = float(cval)
                else:
                    entry.pop("custom_circ_supply", None)
            if excluded_chains is not None:
                if not isinstance(excluded_chains, list) or len(excluded_chains) > 20:
                    raise ValueError("excluded_chains 格式无效")
                entry["excluded_chains"] = [str(c).strip()[:32] for c in excluded_chains if str(c).strip()]
            if prefer_source in ("issuer", "cmc", "coingecko", "binance", "total", "auto"):
                entry["prefer_source"] = prefer_source
                if prefer_source == "auto":
                    entry.pop("adopted_circ_supply", None)
            if adopted_circ_supply is not None:
                aval = _f(adopted_circ_supply, -1.0)
                if aval < 0 or not math.isfinite(aval) or aval > 1e16:
                    raise ValueError("adopted_circ_supply 超出合理范围")
                if aval > 0:
                    entry["adopted_circ_supply"] = float(aval)
                else:
                    entry.pop("adopted_circ_supply", None)
            if note is not None:
                entry["note"] = str(note).strip()[:160]
            entry["updated_at_ms"] = int(time.time() * 1000)
            ov[sym_u] = entry

        _atomic_write_json(p, ov)
        invalidate_overview_cache()
        return ov.get(sym_u, {})


# ---------------------------------------------------------------------------
# Full-Market Circulating Supply Universe (CoinMarketCap Bulk + Binance Backup)
# ---------------------------------------------------------------------------

def _is_tokenized_stock(item: dict[str, Any]) -> bool:
    sym = str(item.get("sym") or "").upper()
    if sym in NON_CRYPTO_EQUITY_SYMS or sym.endswith(("STOCK", "STOCT", "STOCKT", "XSTOCK", "HKD")):
        return True
    nm = str(item.get("name") or "").lower()
    sl = str(item.get("slug") or "").lower()
    tags = [str(t).lower() for t in (item.get("tags") or [])]
    if any(
        k in nm or k in sl
        for k in (
            "tokenized", "prestocks", "xstock", "ishares", "ondo tokenized",
            "stock (", "etf (", "(robinhood)", "(backpack)", "tokenized stock", "tokenized etf",
        )
    ):
        return True
    if any(k in t for t in tags for k in ("tokenized-stock", "tokenized-etf", "pre-ipo", "tokenized-assets", "real-world-assets-stocks")):
        return True
    return False


def is_gate_synthetic_spot(sym: str) -> bool:
    """True if Gate's spot ticker for `sym` is a closed-loop internal stock/synthetic voucher (addr=invalid-*, non-withdrawable)."""
    sym_u = normalize_sym(sym)
    if not sym_u:
        return False
    with _DW_LOCK:
        return sym_u in _GATE_SYNTHETIC_SPOTS


def get_gate_synthetic_note(sym: str) -> str:
    sym_u = normalize_sym(sym)
    with _DW_LOCK:
        return _GATE_SYNTHETIC_SPOTS.get(sym_u, "")


def is_non_crypto_rwa(sym: str, sup_row: dict[str, Any] | None = None) -> bool:
    """Identify tokenized stocks, Pre-IPO, ETF, forex, index, or commodity synthetic assets without misclassifying top crypto tokens."""
    sym_u = normalize_sym(sym)
    if not sym_u:
        return False
    # Explicitly isolated crypto identities (e.g. AIGENSYN, AI, PURRHL) are never RWA
    if sym_u in ASSET_IDENTITY_SPECS and not ASSET_IDENTITY_SPECS[sym_u].get("is_rwa"):
        return False
    if (
        sym_u in NON_CRYPTO_EQUITY_SYMS
        or sym_u.endswith(("STOCK", "STOCT", "STOCKT", "XSTOCK", "STK", "HKD"))
        or sym_u.startswith(("NCSK", "NCSI", "NCCO", "NCFX"))
        or bool(re.match(r"^HK\d{4}$", sym_u))
    ):
        return True
    if sym_u in get_tradfi_syms():
        # Guard against rare Top-2000 crypto tokens sharing a stock ticker (e.g. ON, CAT, AI)
        if not sup_row or _f(sup_row.get("rank"), 99999) > 2000:
            return True
    if sup_row and _is_tokenized_stock(sup_row):
        return True
    with _DW_LOCK:
        gate_cats = _GATE_NON_CRYPTO_SYMS.get(sym_u)
    if gate_cats:
        # Guard against real Top-3000 crypto tokens sharing a stock ticker (e.g. SPX6900, CAT)
        if not sup_row or _f(sup_row.get("rank"), 99999) > 3000:
            return True
    return False


def _dw_venue_components(
    dw_venues_map: dict[str, list[dict[str, Any]]] | None,
) -> dict[str, int]:
    """Partition DW venues into connected components via shared normalized chain OR shared contract address.

    Fixes multi-chain false positives (e.g. ACE where OKX lists Endurance, Gate lists BSC, and Binance/Bitget
    list BOTH Endurance + BSC, bridging all 7 venues into a single connected asset component).
    """
    if not dw_venues_map:
        return {}
    vids = [v for v, rlist in dw_venues_map.items() if rlist]
    if not vids:
        return {}
    parent: dict[str, str] = {v: v for v in vids}

    def _find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def _union(a: str, b: str) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            parent[ra] = rb

    token_owner: dict[str, str] = {}
    for vid in vids:
        tokens: set[str] = set()
        for r in dw_venues_map.get(vid) or []:
            ch = _dw_chain(r).upper()
            if ch and ch not in ("UNKNOWN", "OTHER", "INTERNAL"):
                tokens.add(f"ch:{ch}")
            ct = _norm_contract_addr(str(r.get("contract") or "")).lower()
            if ct and len(ct) >= 12:
                tokens.add(f"ct:{ct}")
        for tok in tokens:
            prev = token_owner.get(tok)
            if prev is None:
                token_owner[tok] = vid
            else:
                _union(prev, vid)

    roots: dict[str, int] = {}
    out: dict[str, int] = {}
    for vid in vids:
        rt = _find(vid)
        if rt not in roots:
            roots[rt] = len(roots)
        out[vid] = roots[rt]
    return out


def _detect_dw_identity_conflict(
    dw_venues_map: dict[str, list[dict[str, Any]]] | None,
    smap: dict[str, dict[str, Any]] | None,
) -> bool:
    """Detect cross-exchange ticker collisions when disconnected DW chain/contract components diverge >=25% in spot price."""
    if not dw_venues_map or not smap:
        return False
    comps = _dw_venue_components(dw_venues_map)
    comp_prices: dict[int, list[float]] = {}
    for vid, cid in comps.items():
        sq = smap.get(vid) or {}
        sp = _f(sq.get("last"))
        sv = _f(sq.get("vol24hU"))
        if sp > 0 and sv >= 5_000:
            comp_prices.setdefault(cid, []).append(sp)
    if len(comp_prices) < 2:
        return False
    meds = [sorted(ps)[len(ps) // 2] for ps in comp_prices.values() if ps]
    if len(meds) < 2:
        return False
    return (max(meds) / min(meds)) >= 1.25


def _quarantine_mismatched_spots(
    fair_px: float,
    spot_legs: list[dict[str, Any]],
    dw_venues_map: dict[str, list[dict[str, Any]]] | None,
) -> None:
    """Flag cross-asset colliding spot venues (e.g. Coinbase Definitive EDGE vs edgeX EDGE) in-place.

    Never quarantines legitimate stranded-spot discounts where DW is closed on the same chain/component (e.g. ACE/ESPORTS/DRIFT/CC).
    """
    if fair_px <= 0 or not spot_legs:
        return
    comps = _dw_venue_components(dw_venues_map)

    def _venue_dw_all_closed(vid: str) -> bool:
        rlist = (dw_venues_map or {}).get(vid) or []
        return bool(rlist) and all(r.get("deposit_open") is False and r.get("withdraw_open") is False for r in rlist)

    def _venue_dw_has_open(vid: str) -> bool:
        rlist = (dw_venues_map or {}).get(vid) or []
        return any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist)

    aligned_comps: set[int] = set()
    aligned_open_dw_count = 0
    for s in spot_legs:
        if s.get("price_mismatch") or s.get("synthetic_closed_spot"):
            continue
        sp = float(s.get("last") or 0)
        sv = float(s.get("vol_24h_usd") or 0)
        if sp > 0 and sv >= 5_000 and 0.85 <= (sp / fair_px) <= 1.18:
            vid = str(s.get("venue") or "")
            if vid in comps:
                aligned_comps.add(comps[vid])
            if _venue_dw_has_open(vid):
                aligned_open_dw_count += 1

    for s in spot_legs:
        if s.get("price_mismatch") or s.get("synthetic_closed_spot"):
            continue
        sp = float(s.get("last") or 0)
        if sp <= 0:
            continue
        ratio = max(sp, fair_px) / min(sp, fair_px)
        vid = str(s.get("venue") or "")
        if aligned_comps and vid in comps and comps[vid] not in aligned_comps and ratio >= 1.25 and not _venue_dw_all_closed(vid):
            s["price_mismatch"] = True
            s["spot_note"] = "充提链/合约与合约主标的不一致（疑似同名异币，未计入价差）"
        elif vid not in comps and aligned_open_dw_count >= 2 and ratio >= 1.40:
            s["price_mismatch"] = True
            s["spot_note"] = "无充提源且与主流行情偏离≥40%（疑似同名异币，未计入价差）"


def _match_supply_candidate(
    sym: str,
    fair_px: float,
    sup_map: dict[str, list[dict[str, Any]]],
    dw_venues_map: dict[str, list[dict[str, Any]]] | None = None,
    active_venues: set[str] | None = None,
) -> tuple[dict[str, Any], bool]:
    """Identity- & price-validated supply lookup to prevent cross-coin ticker collisions (e.g. AI Gensyn vs Sleepless AI vs Artificial Inu, P0-2)."""
    spec = ASSET_IDENTITY_SPECS.get(sym)
    lookup_sym = str(spec.get("display_ticker") or sym) if spec else sym
    cands = sup_map.get(lookup_sym) or []
    if isinstance(cands, dict):
        cands = [cands]

    if spec:
        tokens = tuple(str(t).lower() for t in (spec.get("expected_name_tokens") or ()))
        filtered = [
            c for c in cands
            if any(tok in str(c.get("name") or "").lower() or tok in str(c.get("slug") or "").lower() for tok in tokens)
        ]
        if not filtered:
            # Known distinct asset (e.g. Gensyn AI) has no matching CMC/Binance entry yet -> never attach a wrong namesake!
            return {}, True
        cands = filtered

    if not cands:
        return {}, False
    if fair_px <= 0:
        return cands[0], False

    has_binance_market = active_venues is None or ("binance" in active_venues)

    # Filter price-consistent candidates first; among valid matches prefer verified / highest-ranked project
    tight_matches: list[tuple[int, float, dict[str, Any]]] = []
    loose_matches: list[tuple[int, float, dict[str, Any]]] = []
    for c in cands:
        c_px = _f(c.get("price_usd"))
        if c_px <= 0 and _f(c.get("mcap")) > 0 and _f(c.get("circ")) > 0:
            c_px = _f(c["mcap"]) / _f(c["circ"])
        if c_px <= 0:
            continue
        ratio = c_px / fair_px
        err = abs(math.log(ratio))
        rk = int(_f(c.get("rank"), 99999))
        # Only grant Binance Spot boost when Binance actually lists this asset (prevents cross-asset hijack)
        bn_boost = 2000 if (c.get("bn_source") == "binance_spot" and has_binance_market) else 0
        mcap_boost = 500 if _f(c.get("mcap")) > 1_000_000 else 0
        eff_rk = rk - bn_boost - mcap_boost
        if 0.35 <= ratio <= 2.85:
            tight_matches.append((eff_rk, err, c))
        elif 0.12 <= ratio <= 8.0:
            loose_matches.append((eff_rk, err, c))

    if tight_matches:
        tight_matches.sort(key=lambda x: (x[0], x[1]))
        top = tight_matches[0][2]
        # If multiple unranked/low-rank projects collide in price without Binance confirmation, require manual verification
        if (
            not spec
            and len(tight_matches) >= 2
            and not (top.get("bn_source") == "binance_spot" and has_binance_market)
            and int(_f(top.get("rank"), 99999)) > 1500
            and _f(top.get("mcap")) < 5_000_000
        ):
            return {}, True
        return top, False
    if loose_matches:
        loose_matches.sort(key=lambda x: (x[0], x[1]))
        top = loose_matches[0][2]
        if (
            not spec
            and len(loose_matches) >= 2
            and not (top.get("bn_source") == "binance_spot" and has_binance_market)
            and int(_f(top.get("rank"), 99999)) > 1500
        ):
            return {}, True
        return top, False
    for c in cands:
        if _f(c.get("price_usd")) <= 0 and _f(c.get("circ")) > 0:
            return c, False
    return {}, True


def _load_supply_from_disk() -> None:
    global _SUPPLY_LAST_TS
    p = _supply_cache_path()
    if not p.exists():
        return
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        items = raw.get("items") if isinstance(raw, dict) else None
        if isinstance(items, dict) and items and raw.get("version") == 3:
            with _SUPPLY_LOCK:
                _SUPPLY_UNIVERSE.update(items)
                _SUPPLY_LAST_TS = float(raw.get("ts") or 0.0)
    except Exception:
        pass


def refresh_supply_universe(blocking: bool = False) -> None:
    global _SUPPLY_LAST_TS, _SUPPLY_REFRESHING
    with _SUPPLY_LOCK:
        if _SUPPLY_REFRESHING:
            already_running = True
        else:
            _SUPPLY_REFRESHING = True
            already_running = False
    if already_running:
        if blocking and not _SUPPLY_UNIVERSE:
            _SUPPLY_READY_EVT.wait(timeout=18.0)
        return

    def _run() -> None:
        global _SUPPLY_LAST_TS, _SUPPLY_REFRESHING
        try:
            merged: dict[str, list[dict[str, Any]]] = {}
            s = get_settings()
            proxy_url = s.crypto_proxy_url
            # 1. CoinMarketCap public listing (4 pages x 1000 = Top 4000 coins by Market Cap)
            with _make_client(proxy_url, timeout=14.0) as c:
                for start in (1, 1001, 2001, 3001):
                    try:
                        r = c.get(
                            f"https://api.coinmarketcap.com/data-api/v3/cryptocurrency/listing"
                            f"?start={start}&limit=1000&sortBy=market_cap"
                        )
                        if r.status_code != 200:
                            break
                        lst = ((r.json() or {}).get("data") or {}).get("cryptoCurrencyList") or []
                        if not lst:
                            break
                        for it in lst:
                            sym = normalize_sym(str(it.get("symbol") or ""))
                            if not sym:
                                continue
                            rk = int(_f(it.get("cmcRank"), 99999))
                            circ = _f(it.get("circulatingSupply"))
                            self_circ = _f(it.get("selfReportedCirculatingSupply"))
                            tot = _f(it.get("totalSupply"))
                            mx = _f(it.get("maxSupply"))
                            quotes = it.get("quotes") or []
                            mcap = _f(quotes[0].get("marketCap")) if quotes else 0.0
                            px_u = _f(quotes[0].get("price")) if quotes else 0.0
                            eff_c = circ if circ > 0 else self_circ
                            entry = {
                                "sym": sym,
                                "name": str(it.get("name") or sym),
                                "slug": str(it.get("slug") or ""),
                                "cmc_id": int(_f(it.get("id"))),
                                "rank": rk,
                                "price_usd": px_u,
                                "circ": eff_c,
                                "circ_cmc": circ,
                                "self_circ": self_circ,
                                "total": tot,
                                "max": mx,
                                "mcap": mcap,
                                "tags": (it.get("tags") or [])[:8],
                                "source": "cmc",
                            }
                            bucket = merged.setdefault(sym, [])
                            if len(bucket) < 5:
                                bucket.append(entry)
                    except Exception as exc:
                        logger.debug("CMC supply page start=%d error: %s", start, exc)
                        break

            # 2. Binance Spot Marketing Directory (gives circulatingSupply, totalSupply, maxSupply, cmcUniqueId, slug)
            bn_spot_by_sym: dict[str, dict[str, Any]] = {}
            try:
                with _make_client(proxy_url, timeout=12.0) as cb:
                    rs = cb.get("https://www.binance.com/bapi/composite/v1/public/marketing/symbol/list")
                    if rs.status_code == 200:
                        for it in (rs.json() or {}).get("data") or []:
                            sym = normalize_sym(str(it.get("baseAsset") or it.get("name") or ""))
                            if not sym:
                                continue
                            cs = _f(it.get("circulatingSupply"))
                            ts = _f(it.get("totalSupply"))
                            ms = _f(it.get("maxSupply"))
                            cmc_uid = int(_f(it.get("cmcUniqueId")))
                            b_px = _f(it.get("price"))
                            if cs <= 0 and ts <= 0 and cmc_uid <= 0:
                                continue
                            prev_b = bn_spot_by_sym.get(sym)
                            if prev_b and prev_b.get("circ", 0) > cs:
                                continue
                            bn_spot_by_sym[sym] = {
                                "sym": sym,
                                "name": str(it.get("fullName") or it.get("name") or sym),
                                "slug": str(it.get("slug") or ""),
                                "cmc_id": cmc_uid,
                                "price_usd": b_px,
                                "circ": cs,
                                "total": ts,
                                "max": ms,
                                "source": "binance_spot",
                            }
            except Exception as exc:
                logger.debug("Binance spot marketing list error: %s", exc)

            # 3. Binance Alpha Token Directory (covers non-spot Alpha tokens like EVAA with chainId + contractAddress!)
            bn_alpha_by_sym: dict[str, list[dict[str, Any]]] = {}
            try:
                with _make_client(proxy_url, timeout=12.0) as ca:
                    ra = ca.get("https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list")
                    if ra.status_code == 200:
                        for it in (ra.json() or {}).get("data") or []:
                            sym = normalize_sym(str(it.get("symbol") or ""))
                            if not sym:
                                continue
                            bn_alpha_by_sym.setdefault(sym, []).append(
                                {
                                    "sym": sym,
                                    "name": str(it.get("name") or sym),
                                    "price_usd": _f(it.get("price")),
                                    "circ": _f(it.get("circulatingSupply")),
                                    "total": _f(it.get("totalSupply")),
                                    "chain_id": str(it.get("chainId") or ""),
                                    "chain_name": str(it.get("chainName") or ""),
                                    "contract": str(it.get("contractAddress") or ""),
                                    "source": "binance_alpha",
                                }
                            )
            except Exception as exc:
                logger.debug("Binance Alpha token list error: %s", exc)

            # Merge Binance Spot + Alpha into CMC candidates (prioritizing exact cmcUniqueId match, then price match)
            for sym, bs in bn_spot_by_sym.items():
                bucket = merged.setdefault(sym, [])
                matched = False
                for ex_e in bucket:
                    if (bs["cmc_id"] > 0 and ex_e.get("cmc_id") == bs["cmc_id"]) or (
                        bs["price_usd"] > 0 and _f(ex_e.get("price_usd")) > 0 and 0.2 <= _f(ex_e["price_usd"]) / bs["price_usd"] <= 5.0
                    ):
                        if bs["circ"] > 0:
                            ex_e["circ_binance"] = bs["circ"]
                            if _f(ex_e.get("circ")) <= 0:
                                ex_e["circ"] = bs["circ"]
                        if bs["total"] > 0 and _f(ex_e.get("total")) <= 0:
                            ex_e["total"] = bs["total"]
                        if bs["cmc_id"] > 0 and not ex_e.get("cmc_id"):
                            ex_e["cmc_id"] = bs["cmc_id"]
                        if bs["slug"] and not ex_e.get("slug"):
                            ex_e["slug"] = bs["slug"]
                        ex_e["bn_source"] = "binance_spot"
                        matched = True
                        break
                if not matched and bs["circ"] > 0:
                    bucket.insert(
                        0,
                        {
                            "sym": sym,
                            "name": bs["name"],
                            "slug": bs["slug"],
                            "cmc_id": bs["cmc_id"],
                            "rank": 5000,
                            "price_usd": bs["price_usd"],
                            "circ": bs["circ"],
                            "circ_cmc": 0.0,
                            "circ_binance": bs["circ"],
                            "self_circ": 0.0,
                            "total": bs["total"],
                            "max": bs["max"],
                            "mcap": bs["circ"] * bs["price_usd"] if bs["price_usd"] > 0 else 0.0,
                            "tags": [],
                            "source": "binance_spot",
                            "bn_source": "binance_spot",
                        },
                    )

            for sym, alpha_items in bn_alpha_by_sym.items():
                bucket = merged.setdefault(sym, [])
                for ai in alpha_items:
                    matched = False
                    for ex_e in bucket:
                        ex_px = _f(ex_e.get("price_usd"))
                        if ai["price_usd"] <= 0 or ex_px <= 0 or (0.15 <= ex_px / ai["price_usd"] <= 6.5):
                            if ai["circ"] > 0 and _f(ex_e.get("circ_binance")) <= 0:
                                ex_e["circ_binance"] = ai["circ"]
                                if _f(ex_e.get("circ")) <= 0:
                                    ex_e["circ"] = ai["circ"]
                            if ai["total"] > 0 and _f(ex_e.get("total")) <= 0:
                                ex_e["total"] = ai["total"]
                            if ai["contract"]:
                                ex_e.setdefault("alpha_chains", []).append(
                                    {
                                        "chain_name": ai["chain_name"],
                                        "chain_id": ai["chain_id"],
                                        "contract": ai["contract"],
                                    }
                                )
                            ex_e.setdefault("bn_source", "binance_alpha")
                            matched = True
                            break
                    if not matched and (ai["circ"] > 0 or ai["total"] > 0):
                        bucket.append(
                            {
                                "sym": sym,
                                "name": ai["name"],
                                "slug": "",
                                "cmc_id": 0,
                                "rank": 8000,
                                "price_usd": ai["price_usd"],
                                "circ": ai["circ"],
                                "circ_cmc": 0.0,
                                "circ_binance": ai["circ"],
                                "self_circ": 0.0,
                                "total": ai["total"],
                                "max": 0.0,
                                "mcap": ai["circ"] * ai["price_usd"] if (ai["circ"] > 0 and ai["price_usd"] > 0) else 0.0,
                                "tags": ["binance-alpha"],
                                "alpha_chains": [{"chain_name": ai["chain_name"], "chain_id": ai["chain_id"], "contract": ai["contract"]}] if ai["contract"] else [],
                                "source": "binance_alpha",
                                "bn_source": "binance_alpha",
                            }
                        )

            if merged:
                now_ts = time.time()
                with _SUPPLY_LOCK:
                    prev_len = len(_SUPPLY_UNIVERSE)
                    # Guard against partial CMC outage wiping >10% of the supply universe (N24)
                    if prev_len >= 500 and len(merged) < int(prev_len * 0.90):
                        logger.warning(
                            "Supply universe refresh aborted: new count %d < 90%% of previous %d",
                            len(merged),
                            prev_len,
                        )
                        return
                    _SUPPLY_UNIVERSE.clear()
                    _SUPPLY_UNIVERSE.update(merged)
                    _SUPPLY_LAST_TS = now_ts
                    snap_items = dict(_SUPPLY_UNIVERSE)
                p = _supply_cache_path()
                _atomic_write_json(p, {"version": 3, "ts": now_ts, "items": snap_items})
                logger.info("Supply universe refreshed: %d symbols", len(snap_items))
        finally:
            with _SUPPLY_LOCK:
                _SUPPLY_REFRESHING = False
            _SUPPLY_READY_EVT.set()

    if blocking:
        _run()
    else:
        threading.Thread(target=_run, daemon=True, name="supply-universe-refresh").start()


def ensure_supply_loaded() -> dict[str, list[dict[str, Any]]]:
    if not _SUPPLY_UNIVERSE:
        _load_supply_from_disk()
    now = time.time()
    if not _SUPPLY_UNIVERSE:
        refresh_supply_universe(blocking=True)
    elif (now - _SUPPLY_LAST_TS) > 1800.0:
        refresh_supply_universe(blocking=False)
    with _SUPPLY_LOCK:
        return dict(_SUPPLY_UNIVERSE)


# ---------------------------------------------------------------------------
# On-Chain Multi-Chain Deployment & Supply Probe (Single Coin On-Demand)
# ---------------------------------------------------------------------------

def _query_evm_total_supply(rpc_url: str, contract: str) -> float | None:
    if not contract or not contract.startswith("0x") or len(contract) != 42:
        return None
    try:
        with httpx.Client(timeout=5.0) as c:
            r_sup = c.post(
                rpc_url,
                json={"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [{"to": contract, "data": "0x18160ddd"}, "latest"]},
            ).json()
            r_dec = c.post(
                rpc_url,
                json={"jsonrpc": "2.0", "id": 2, "method": "eth_call", "params": [{"to": contract, "data": "0x313ce567"}, "latest"]},
            ).json()
            sup_hex = str(r_sup.get("result") or "")
            dec_hex = str(r_dec.get("result") or "")
            if not sup_hex.startswith("0x") or len(sup_hex) <= 2:
                return None
            raw_sup = int(sup_hex, 16)
            if not dec_hex.startswith("0x") or len(dec_hex) <= 2:
                return None
            dec = int(dec_hex, 16)
            if dec > 36:
                return None
            val = raw_sup / (10**dec)
            return round(val, 2) if val > 0 else None
    except Exception:
        return None


_CEX_WALLET_MATCHERS: list[tuple[str, str, tuple[str, ...]]] = [
    ("binance", "Binance", ("binance",)),
    ("okx", "OKX", ("okx", "okex")),
    ("bybit", "Bybit", ("bybit",)),
    ("gate", "Gate", ("gate.io", "gateio", "gate ")),
    ("bitget", "Bitget", ("bitget",)),
    ("mexc", "MEXC", ("mexc",)),
    ("kucoin", "KuCoin", ("kucoin",)),
    ("htx", "HTX", ("huobi", "htx ", "htx.")),
    ("bingx", "BingX", ("bingx",)),
]


def _match_cex_wallet_name(label: str) -> tuple[str, str] | None:
    nl = str(label or "").strip().lower()
    if not nl:
        return None
    if nl == "gate":
        return ("gate", "Gate")
    if nl == "htx":
        return ("htx", "HTX")
    for vid, vname, keys in _CEX_WALLET_MATCHERS:
        if any(k in nl for k in keys):
            return (vid, vname)
    return None


def _query_ton_jetton_details(addr: str) -> dict[str, Any] | None:
    """Query TonAPI for jetton total_supply, holder count, top-10 concentration, and labeled CEX wallets."""
    if not addr:
        return None
    try:
        with httpx.Client(timeout=5.5, headers={"User-Agent": CHROME_UA}) as c:
            r = c.get(f"https://tonapi.io/v2/jettons/{addr}")
            if r.status_code != 200:
                return None
            j = r.json() or {}
            raw_sup = _f(j.get("total_supply"))
            dec = int(_f((j.get("metadata") or {}).get("decimals"), 9))
            scale = 10**dec
            tot_sup = round(raw_sup / scale, 2) if raw_sup > 0 else None
            holders_cnt = int(_f(j.get("holders_count")))
            top10_pct: float | None = None
            cex_by_venue: dict[str, dict[str, Any]] = {}
            try:
                rh = c.get(f"https://tonapi.io/v2/jettons/{addr}/holders?limit=25")
                if rh.status_code == 200:
                    addrs = (rh.json() or {}).get("addresses") or []
                    if addrs and raw_sup > 0:
                        top10_raw = sum(_f(a.get("balance")) for a in addrs[:10])
                        top10_pct = round(min(100.0, top10_raw / raw_sup * 100.0), 2)
                    for a in addrs:
                        own = a.get("owner") or {}
                        if own.get("is_scam"):
                            continue
                        lbl = str(own.get("name") or "").strip()
                        matched = _match_cex_wallet_name(lbl)
                        if not matched:
                            continue
                        bal_coin = _f(a.get("balance")) / scale
                        if bal_coin <= 0:
                            continue
                        vid, vname = matched
                        cur = cex_by_venue.get(vid)
                        if not cur:
                            cex_by_venue[vid] = {
                                "venue": vid,
                                "venue_name": vname,
                                "chain": "TON",
                                "labels": [lbl],
                                "balance_coin": bal_coin,
                            }
                        else:
                            cur["balance_coin"] += bal_coin
                            if lbl and lbl not in cur["labels"]:
                                cur["labels"].append(lbl)
            except Exception:
                pass
            cex_wallets: list[dict[str, Any]] = []
            for cw in sorted(cex_by_venue.values(), key=lambda x: -x["balance_coin"]):
                bal_r = round(cw["balance_coin"], 2)
                cex_wallets.append(
                    {
                        "venue": cw["venue"],
                        "venue_name": cw["venue_name"],
                        "chain": cw["chain"],
                        "labels": cw["labels"][:3],
                        "balance_coin": bal_r,
                        "share_pct": round(bal_r / tot_sup * 100.0, 2) if (tot_sup and tot_sup > 0) else None,
                    }
                )
            return {
                "total_supply": tot_sup,
                "holders_count": holders_cnt,
                "top10_holders_pct": top10_pct,
                "cex_wallets": cex_wallets,
            }
    except Exception:
        return None


def _query_ton_jetton_supply(addr: str) -> float | None:
    d = _query_ton_jetton_details(addr)
    return d.get("total_supply") if d else None


def _query_solana_mint_supply(addr: str) -> float | None:
    if not addr:
        return None
    try:
        with httpx.Client(timeout=5.0) as c:
            r = c.post(
                "https://api.mainnet-beta.solana.com",
                json={"jsonrpc": "2.0", "id": 1, "method": "getTokenSupply", "params": [addr]},
            ).json()
            ui = _f((((r.get("result") or {}).get("value") or {}).get("uiAmount")))
            return round(ui, 2) if ui > 0 else None
    except Exception:
        return None


def _norm_chain_id_key(chain_raw: str) -> str:
    ck = str(chain_raw or "").lower().strip()
    if not ck or ck == "unknown":
        return ""
    if "binance-smart-chain" in ck or "bnb smart chain" in ck or ck in ("bsc", "bep20", "56"):
        return "bsc"
    if "the-open-network" in ck or ck in ("ton", "ct_607") or "toncoin" in ck:
        return "ton"
    if ck in ("ethereum", "eth", "erc20", "1"):
        return "ethereum"
    if "solana" in ck or ck in ("sol", "ct_501"):
        return "solana"
    if "arbitrum" in ck or ck == "42161":
        return "arbitrum"
    if ck in ("base", "8453"):
        return "base"
    if "optimis" in ck or ck == "10":
        return "optimism"
    if "polygon" in ck or ck == "137":
        return "polygon"
    if "avalanche" in ck or ck in ("avax", "43114"):
        return "avalanche"
    if "sui" in ck:
        return "sui"
    if "tron" in ck or ck in ("trx", "trc20"):
        return "tron"
    return ck


def _extract_cex_official_contracts(sym_u: str) -> dict[str, set[str]]:
    """Collect authoritative per-chain token contract addresses from CEX official deposit/withdraw catalogs & Binance Alpha."""
    out: dict[str, set[str]] = {}

    def _add_addr(chain_raw: str, addr_raw: str) -> None:
        cid = _norm_chain_id_key(chain_raw)
        addr_l = _norm_contract_addr(addr_raw).lower()
        if not cid or not addr_l or addr_l in _NATIVE_PLACEHOLDER_ADDRS:
            return
        if addr_l == "0x0000000000000000000000000000000000000000":
            return
        out.setdefault(cid, set()).add(addr_l)

    with _DW_LOCK:
        bulk_sym = dict(_DW_BULK.get(sym_u) or {})
    for _venue, rows in bulk_sym.items():
        for r in (rows or []):
            if isinstance(r, dict) and r.get("contract"):
                _add_addr(_dw_chain(r), str(r.get("contract") or ""))

    single_cached = _DW_SINGLE_CACHE.peek(sym_u)
    if isinstance(single_cached, dict):
        for r in (single_cached.get("routes") or []):
            if isinstance(r, dict) and r.get("contract"):
                _add_addr(str(r.get("chain") or _dw_chain(r)), str(r.get("contract") or ""))

    with _ALPHA_QUOTES_LOCK:
        alpha_items = list(_ALPHA_QUOTES_BY_SYM.get(sym_u) or [])
    for it in alpha_items:
        if isinstance(it, dict) and it.get("contractAddress"):
            _add_addr(str(it.get("chainName") or it.get("chainId") or ""), str(it.get("contractAddress") or ""))

    return out


def _check_web3_token_security(chain_id_key: str, contract: str) -> dict[str, Any]:
    """Query Binance Web3 security audit API (cached 6h) to reject honeypot / high-risk / high-tax contracts."""
    cid = _norm_chain_id_key(chain_id_key)
    addr_l = _norm_contract_addr(contract).lower()
    w3_cid = BINANCE_WEB3_CHAIN_ID.get(cid)
    if not w3_cid or not addr_l or addr_l in _NATIVE_PLACEHOLDER_ADDRS:
        return {"checked": False, "is_risky": False, "reason": ""}

    cache_key = f"{cid}:{addr_l}"
    cached = _WEB3_AUDIT_CACHE.peek(cache_key)
    if cached is not None:
        return cached

    res = {"checked": False, "is_risky": False, "reason": "", "risk_level": ""}
    try:
        with _make_client(get_settings().crypto_proxy_url, timeout=3.8) as c:
            r = c.post(
                "https://web3.binance.com/bapi/defi/v1/public/wallet-direct/security/token/audit",
                json={"binanceChainId": w3_cid, "contractAddress": contract, "requestId": f"qdh-{cid}-{addr_l[:10]}"},
                headers={"source": "agent"},
            )
            if r.status_code == 200:
                d = (r.json() or {}).get("data") or {}
                if d.get("hasResult"):
                    res["checked"] = True
                    lvl_enum = str(d.get("riskLevelEnum") or "").upper()
                    lvl_num = int(_f(d.get("riskLevel")))
                    res["risk_level"] = lvl_enum
                    buy_tax = _f(d.get("buyTax"))
                    sell_tax = _f(d.get("sellTax"))
                    bad_hits: list[str] = []
                    for grp in (d.get("riskItems") or []):
                        for det in (grp.get("details") or []):
                            if not det.get("isHit"):
                                continue
                            title = str(det.get("title") or "")
                            desc = str(det.get("description") or "")
                            hay = f"{title} {desc}".lower()
                            if any(
                                kw in hay
                                for kw in (
                                    "honeypot",
                                    "cannot sell",
                                    "unable to sell",
                                    "scam",
                                    "rug",
                                    "fake",
                                    "pause transfer",
                                    "trading cooldown",
                                    "blacklist",
                                    "cannot buy",
                                )
                            ):
                                bad_hits.append(title or "honeypot_risk")
                    if lvl_enum == "HIGH" or lvl_num >= 3:
                        res["is_risky"] = True
                        res["reason"] = f"Web3高危合约({lvl_enum or lvl_num})"
                    elif bad_hits:
                        res["is_risky"] = True
                        res["reason"] = f"疑似貔貅/受限合约({bad_hits[0][:32]})"
                    elif sell_tax > 10.0 or buy_tax > 10.0:
                        res["is_risky"] = True
                        res["reason"] = f"高滑点税合约(买{buy_tax:.1f}%/卖{sell_tax:.1f}%)"
    except Exception:
        pass
    _WEB3_AUDIT_CACHE.set(cache_key, res, ttl=21600.0 if res["checked"] else 600.0)
    return res


def _query_binance_web3_chain(chain_id_key: str, contract: str) -> dict[str, Any] | None:
    """Query Binance Web3 public token dynamic info (per-chain totalSupply, circulatingSupply, DEX price, vol, liq, holdings)."""
    w3_cid = BINANCE_WEB3_CHAIN_ID.get(chain_id_key)
    if not w3_cid or not contract:
        return None
    try:
        with _make_client(get_settings().crypto_proxy_url, timeout=6.5) as c:
            r = c.get(
                "https://web3.binance.com/bapi/defi/v4/public/wallet-direct/buw/wallet/market/token/dynamic/info",
                params={"chainId": w3_cid, "contractAddress": contract},
            )
            if r.status_code != 200:
                return None
            d = (r.json() or {}).get("data") or {}
            if not d:
                return None
            ret_addr = str(d.get("contractAddress") or "").strip()
            if ret_addr:
                if contract.lower().startswith("0x"):
                    if ret_addr.lower() != contract.lower():
                        return None
                elif ret_addr != contract:
                    return None
            tot = _f(d.get("totalSupply"))
            circ = _f(d.get("circulatingSupply"))
            bn_pct = _f(d.get("bnHoldingPercent"))
            top10_pct = _f(d.get("top10HoldersPercentage"))
            return {
                "total_supply": round(tot, 2) if tot > 0 else None,
                "circ_supply": round(circ, 2) if circ > 0 else None,
                "chain_price": _f(d.get("price") or d.get("aggPrice")),
                "chain_vol_24h": round(_f(d.get("volume24h")), 2),
                "chain_liquidity": round(_f(d.get("liquidity")), 2),
                "chain_holders": int(_f(d.get("holders"))),
                "bn_holding_pct": round(bn_pct, 4) if bn_pct > 0 else None,
                "bn_unique_holders": int(_f(d.get("bnUniqueHolders") or d.get("kycHolderCount"))),
                "top10_holders_pct": round(top10_pct, 2) if top10_pct > 0 else None,
                "source": "binance_web3",
            }
    except Exception:
        return None


def _query_geckoterminal_supply(chain_id_key: str, contract: str) -> float | None:
    net = GECKOTERMINAL_NET_ID.get(chain_id_key)
    if not net or not contract:
        return None
    try:
        with _make_client(get_settings().crypto_proxy_url, timeout=6.0) as c:
            r = c.get(f"https://api.geckoterminal.com/api/v2/networks/{net}/tokens/{contract}")
            if r.status_code != 200:
                return None
            attrs = ((r.json() or {}).get("data") or {}).get("attributes") or {}
            val = _f(attrs.get("normalized_total_supply"))
            return round(val, 2) if val > 0 else None
    except Exception:
        return None


def get_coin_chain_supply(
    sym: str,
    force: bool = False,
    fair_px: float = 0.0,
    active_venues: set[str] | None = None,
) -> dict[str, Any]:
    """Fetch Binance/Alpha + CMC + CoinGecko supply comparison & per-chain Web3/GeckoTerminal/RPC metrics."""
    sym_u = normalize_sym(sym)
    now = time.time()
    cached_meta = _DETAIL_META_CACHE.peek(sym_u)
    if not force and cached_meta is not None:
        return cached_meta

    sup_map = ensure_supply_loaded()
    base_info, had_col = _match_supply_candidate(sym_u, fair_px, sup_map, active_venues=active_venues)
    spec = ASSET_IDENTITY_SPECS.get(sym_u)
    slug = str(base_info.get("slug") or "")
    cmc_id = int(_f(base_info.get("cmc_id")))

    chains: dict[str, dict[str, Any]] = {}
    cmc_circ = _f(base_info.get("circ_cmc"))
    issuer_circ = 0.0
    cmc_total = _f(base_info.get("total"))
    cmc_max = _f(base_info.get("max"))
    cg_circ = 0.0
    cg_total = 0.0
    cg_id = ""
    coin_name = str((spec.get("friendly_name") if spec else "") or base_info.get("name") or sym_u)
    if had_col and not base_info:
        res_empty = {
            "sym": sym_u,
            "name": coin_name,
            "slug": "",
            "cmc_id": 0,
            "cg_id": "",
            "issuer_circ_supply": 0.0,
            "cmc_circ_supply": 0.0,
            "cg_circ_supply": 0.0,
            "binance_circ_supply": 0.0,
            "binance_source": "",
            "total_supply": 0.0,
            "max_supply": 0.0,
            "chains": [],
            "chain_count": 0,
            "cex_wallet_holdings": [],
            "identity_unmatched": True,
        }
        _DETAIL_META_CACHE.set(sym_u, res_empty, ttl=300.0, ts=now)
        return res_empty

    deprecated_chains: list[dict[str, Any]] = []
    seen_deprecated: set[tuple[str, str]] = set()
    cex_official = _extract_cex_official_contracts(sym_u)
    rejected_contracts: list[dict[str, str]] = []

    def _add_chain(chain_key: str, label: str, address: str, explorer: str = "", source: str = "") -> None:
        ck = chain_key.lower().strip()
        if not address or ck in ("", "unknown"):
            return
        norm = _norm_chain_id_key(ck)
        if norm == "bsc":
            label = "BNB Smart Chain (BSC)"
        elif norm == "ton":
            label = "TON (The Open Network)"
        elif norm == "ethereum":
            label = "Ethereum (ERC20)"
        elif norm == "solana":
            label = "Solana (SPL)"
        elif norm == "arbitrum":
            label = "Arbitrum One"
        elif norm == "base":
            label = "Base"
        elif norm == "optimism":
            label = "Optimism"
        elif norm == "polygon":
            label = "Polygon"

        addr_l = _norm_contract_addr(address).lower()
        dep_info = _DEPRECATED_CONTRACTS.get((sym_u, norm, addr_l))
        if dep_info:
            if (norm, addr_l) not in seen_deprecated:
                seen_deprecated.add((norm, addr_l))
                deprecated_chains.append(
                    {
                        "chain_id": f"{norm}_legacy",
                        "label": f"{label} (已退役旧合约)",
                        "contract": address,
                        "explorer_url": explorer,
                        "onchain_supply": None,
                        "web3_circ_supply": None,
                        "chain_price": 0.0,
                        "chain_vol_24h": 0.0,
                        "chain_liquidity": 0.0,
                        "chain_holders": 0,
                        "supply_share_pct": None,
                        "supply_share_basis": "deprecated",
                        "supply_source": "Deprecated Contract",
                        "deprecated": True,
                        "supply_anomaly": True,
                        "supply_anomaly_kind": "deprecated_migrated",
                        "supply_anomaly_reason": dep_info["reason"],
                    }
                )
            repl = str(dep_info.get("replacement") or "").strip()
            if repl:
                address = repl
                addr_l = repl.lower()
            else:
                return

        is_native_ph = addr_l in _NATIVE_PLACEHOLDER_ADDRS
        cex_addrs_for_chain = cex_official.get(norm) or set()
        if not is_native_ph and cex_addrs_for_chain and addr_l not in cex_addrs_for_chain:
            # Official CEX deposit/withdraw contract on this chain takes precedence over conflicting CMC/CG entries
            rejected_contracts.append({"chain": norm, "contract": address, "reason": "conflict_with_cex_official"})
            return

        is_cex_verified = bool((not is_native_ph) and (addr_l in cex_addrs_for_chain or source in ("cex_dw", "binance_alpha")))
        if norm not in chains:
            chains[norm] = {
                "chain_id": norm,
                "label": label,
                "contract": address,
                "explorer_url": explorer,
                "onchain_supply": None,
                "web3_circ_supply": None,
                "chain_price": 0.0,
                "chain_vol_24h": 0.0,
                "chain_liquidity": 0.0,
                "chain_holders": 0,
                "supply_share_pct": None,
                "supply_share_basis": "native_placeholder" if is_native_ph else "",
                "supply_source": "ERC-7528 原生占位符" if is_native_ph else "",
                "is_native_placeholder": is_native_ph,
                "cex_verified": is_cex_verified,
            }
        elif is_cex_verified:
            chains[norm]["cex_verified"] = True
            if explorer and not chains[norm].get("explorer_url"):
                chains[norm]["explorer_url"] = explorer

    # Pre-seed authoritative CEX official deposit/withdraw contracts first so CMC/CG cannot override them
    for off_cid, off_addrs in cex_official.items():
        for off_addr in sorted(off_addrs):
            _add_chain(off_cid, off_cid, off_addr, source="cex_dw")

    # Pre-seed active replacement contracts for known migrated assets (e.g. ACE BSC migration)
    for (dep_sym, dep_chain, _dep_addr), dep_meta in _DEPRECATED_CONTRACTS.items():
        if dep_sym == sym_u and dep_meta.get("replacement"):
            _add_chain(dep_chain, dep_chain, dep_meta["replacement"], source="cex_dw")

    # Pre-seed from Binance Alpha contracts if present
    for ac in base_info.get("alpha_chains") or []:
        _add_chain(str(ac.get("chain_name") or ac.get("chain_id") or ""), str(ac.get("chain_name") or ""), str(ac.get("contract") or ""), source="binance_alpha")

    with _make_client(get_settings().crypto_proxy_url, timeout=10.0) as c:
        # 1. CMC detail by cmcUniqueId (exact) or slug -> platforms + fresh statistics
        cmc_url = (
            f"https://api.coinmarketcap.com/data-api/v3/cryptocurrency/detail?id={cmc_id}"
            if cmc_id > 0
            else (f"https://api.coinmarketcap.com/data-api/v3/cryptocurrency/detail?slug={slug}" if slug else "")
        )
        if cmc_url:
            try:
                r = c.get(cmc_url)
                if r.status_code == 200:
                    d = (r.json() or {}).get("data") or {}
                    coin_name = str(d.get("name") or coin_name)
                    st = d.get("statistics") or {}
                    if _f(st.get("circulatingSupply")) > 0:
                        cmc_circ = _f(st.get("circulatingSupply"))
                    if _f(st.get("totalSupply")) > 0:
                        cmc_total = _f(st.get("totalSupply"))
                    for pl in d.get("platforms") or []:
                        cname = str(pl.get("contractPlatform") or "")
                        caddr = str(pl.get("contractAddress") or "")
                        exp = str(pl.get("contractBlockExplorerUrl") or "")
                        _add_chain(cname, cname, caddr, exp)
            except Exception as exc:
                logger.debug("CMC detail %s error: %s", sym_u, exc)

        if cmc_id == 38376 and slug == "evaa-protocol":
            try:
                issuer = c.get("https://api.evaa.space/query/historical/evaa_coin_totals/circulating_supply", timeout=4)
                issuer.raise_for_status()
                value = _f(issuer.text.strip())
                if 0 < value <= 50_000_000:
                    issuer_circ = value
            except httpx.HTTPError as exc:
                logger.debug("EVAA issuer supply unavailable: %s", exc)

        # 2. CoinGecko search + coin detail -> independent circulating supply & ALL chain addresses (incl. TON!)
        try:
            sr = c.get(f"https://api.coingecko.com/api/v3/search?query={sym_u}")
            if sr.status_code == 200:
                coins = (sr.json() or {}).get("coins") or []
                exact = [x for x in coins if str(x.get("symbol") or "").upper() == sym_u]
                if exact:
                    exact.sort(key=lambda x: int(x.get("market_cap_rank") or 999999))
                    cg_id = str(exact[0].get("id") or "")
            if cg_id:
                cr = c.get(
                    f"https://api.coingecko.com/api/v3/coins/{cg_id}"
                    "?localization=false&tickers=false&community_data=false&developer_data=false&sparkline=false"
                )
                if cr.status_code == 200:
                    cj = cr.json() or {}
                    cg_platforms = cj.get("platforms") or {}
                    # Guard against CoinGecko namesake symbol collisions: verify slug/name or shared contract before merging
                    existing_addrs = {
                        _norm_contract_addr(str(c_it.get("contract") or "")).lower()
                        for c_it in chains.values()
                        if c_it.get("contract") and not c_it.get("is_native_placeholder")
                    }
                    cg_addrs = {_norm_contract_addr(str(a)).lower() for a in cg_platforms.values() if a}
                    slug_norm = re.sub(r"[^a-z0-9]", "", slug.lower())
                    cg_id_norm = re.sub(r"[^a-z0-9]", "", cg_id.lower())
                    cg_name_norm = re.sub(r"[^a-z0-9]", "", str(cj.get("name") or "").lower())
                    cmc_name_norm = re.sub(r"[^a-z0-9]", "", coin_name.lower())
                    shared_addr = bool(existing_addrs and cg_addrs and (existing_addrs & cg_addrs))
                    name_match = bool(
                        (slug_norm and (slug_norm in cg_id_norm or cg_id_norm in slug_norm))
                        or (cmc_name_norm and cg_name_norm and (cmc_name_norm in cg_name_norm or cg_name_norm in cmc_name_norm))
                    )
                    cg_identity_ok = (not existing_addrs and not slug_norm) or shared_addr or name_match
                    if cg_identity_ok:
                        md = cj.get("market_data") or {}
                        cg_circ = _f(md.get("circulating_supply"))
                        cg_total = _f(md.get("total_supply"))
                        for ck, caddr in cg_platforms.items():
                            if caddr:
                                _add_chain(ck, ck, str(caddr), source="coingecko")
        except Exception as exc:
            logger.debug("CoinGecko detail %s error: %s", sym_u, exc)

    # 3. Parallel live per-chain supply + DEX price + holder/CEX wallet probe: Binance Web3 -> TonAPI -> GeckoTerminal -> direct RPC
    def _probe_chain(item: dict[str, Any]) -> None:
        if item.get("is_native_placeholder") or item.get("deprecated"):
            return
        cid = item["chain_id"]
        addr = item["contract"]
        w3 = _query_binance_web3_chain(cid, addr)
        if w3:
            item["onchain_supply"] = w3["total_supply"]
            item["web3_total_supply"] = w3["total_supply"]
            item["web3_circ_supply"] = w3["circ_supply"]
            item["chain_price"] = w3["chain_price"]
            item["chain_vol_24h"] = w3["chain_vol_24h"]
            item["chain_liquidity"] = w3["chain_liquidity"]
            item["chain_holders"] = w3["chain_holders"]
            item["chain_bn_holding_pct"] = w3.get("bn_holding_pct")
            item["chain_bn_unique_holders"] = w3.get("bn_unique_holders") or 0
            item["chain_top10_holders_pct"] = w3.get("top10_holders_pct")
            item["supply_source"] = "Binance Web3"

        ton_probed = False
        if cid == "ton":
            ton_probed = True
            ton_d = _query_ton_jetton_details(addr)
            if ton_d:
                if ton_d.get("total_supply") is not None and (cmc_id == 38376 or not item.get("onchain_supply")):
                    item["onchain_supply"] = ton_d["total_supply"]
                    item["supply_source"] = "TON Jetton · TonAPI"
                if ton_d.get("holders_count") and not item.get("chain_holders"):
                    item["chain_holders"] = ton_d["holders_count"]
                if ton_d.get("top10_holders_pct") is not None and not item.get("chain_top10_holders_pct"):
                    item["chain_top10_holders_pct"] = ton_d["top10_holders_pct"]
                if ton_d.get("cex_wallets"):
                    item["cex_wallet_holdings"] = ton_d["cex_wallets"]

        if cmc_id == 38376 and cid == "bsc":
            issuance = _query_evm_total_supply("https://bsc-rpc.publicnode.com", addr)
            if issuance is not None:
                item["onchain_supply"] = issuance
                item["supply_source"] = "BSC 合约 totalSupply"

        if not item.get("onchain_supply"):
            gt_s = _query_geckoterminal_supply(cid, addr)
            if gt_s:
                item["onchain_supply"] = gt_s
                item["supply_source"] = "GeckoTerminal"

        if not item.get("onchain_supply"):
            if cid == "bsc":
                item["onchain_supply"] = (
                    _query_evm_total_supply("https://bsc-dataseed.binance.org/", addr)
                    or _query_evm_total_supply("https://rpc.ankr.com/bsc", addr)
                )
            elif cid == "ethereum":
                item["onchain_supply"] = _query_evm_total_supply("https://cloudflare-eth.com", addr)
            elif cid == "arbitrum":
                item["onchain_supply"] = _query_evm_total_supply("https://arb1.arbitrum.io/rpc", addr)
            elif cid == "base":
                item["onchain_supply"] = _query_evm_total_supply("https://mainnet.base.org", addr)
            elif cid == "optimism":
                item["onchain_supply"] = _query_evm_total_supply("https://mainnet.optimism.io", addr)
            elif cid == "polygon":
                item["onchain_supply"] = _query_evm_total_supply("https://polygon-rpc.com", addr)
            elif cid == "ton" and not ton_probed:
                item["onchain_supply"] = _query_ton_jetton_supply(addr)
            elif cid == "solana":
                item["onchain_supply"] = _query_solana_mint_supply(addr)
            if item.get("onchain_supply"):
                item["supply_source"] = "On-Chain RPC"

    chain_list = list(chains.values())
    if chain_list:
        with ThreadPoolExecutor(max_workers=min(6, len(chain_list))) as pool:
            list(pool.map(_probe_chain, chain_list))

    valid_for_sum = [
        c for c in chain_list
        if c.get("onchain_supply") and not c.get("is_native_placeholder") and not c.get("deprecated")
    ]
    sum_onchain = sum(c["onchain_supply"] for c in valid_for_sum)
    if sum_onchain > 0:
        for c_it in valid_for_sum:
            c_it["supply_share_pct"] = round(c_it["onchain_supply"] / sum_onchain * 100.0, 1)

    chain_list.sort(key=lambda x: -(x.get("chain_vol_24h") or 0.0) if (x.get("chain_vol_24h") or 0.0) > 0 else -(x.get("onchain_supply") or 0.0))
    if deprecated_chains:
        chain_list.extend(deprecated_chains)

    cex_wallets_agg: list[dict[str, Any]] = []
    for c_it in chain_list:
        for cw in (c_it.get("cex_wallet_holdings") or []):
            cex_wallets_agg.append(cw)
    cex_wallets_agg.sort(key=lambda x: -_f(x.get("balance_coin")))

    meta = {
        "sym": sym_u,
        "name": coin_name,
        "slug": slug,
        "cmc_id": cmc_id,
        "cg_id": cg_id,
        "cmc_circ_supply": cmc_circ,
        "issuer_circ_supply": issuer_circ or None,
        "cg_circ_supply": cg_circ,
        "binance_circ_supply": _f(base_info.get("circ_binance")),
        "binance_source": str(base_info.get("bn_source") or ""),
        "total_supply": cmc_total or cg_total,
        "max_supply": cmc_max,
        "chains": chain_list,
        "chain_count": len(chain_list),
        "sum_onchain_supply": round(sum_onchain, 2) if sum_onchain > 0 else 0.0,
        "cex_wallet_holdings": cex_wallets_agg,
        "fetched_at_ms": int(now * 1000),
    }
    has_useful_meta = bool(chain_list or cmc_circ > 0 or cg_circ > 0 or issuer_circ > 0 or _f(base_info.get("circ_binance")) > 0)
    _DETAIL_META_CACHE.set(sym_u, meta, ttl=1800.0 if has_useful_meta else 60.0, ts=now)
    return meta


# ---------------------------------------------------------------------------
# Live On-Chain Platform Quotes (Binance Alpha + Multi-Chain DEX Pools)
# ---------------------------------------------------------------------------

def _get_binance_alpha_catalog() -> dict[str, list[dict[str, Any]]]:
    """Fetch & cache Binance Alpha real-time token quotes (30s TTL across all coins)."""
    global _ALPHA_QUOTES_TS
    now = time.time()
    with _ALPHA_QUOTES_LOCK:
        if _ALPHA_QUOTES_BY_SYM and (now - _ALPHA_QUOTES_TS) < 30.0:
            return _ALPHA_QUOTES_BY_SYM
    try:
        with _make_client(get_settings().crypto_proxy_url, timeout=6.0) as c:
            r = c.get("https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list")
            if r.status_code == 200:
                arr = (r.json() or {}).get("data") or []
                grouped: dict[str, list[dict[str, Any]]] = {}
                for it in arr:
                    if it.get("offline") or it.get("offsell"):
                        continue
                    sym = normalize_sym(str(it.get("symbol") or ""))
                    px = _f(it.get("price"))
                    if not sym or px <= 0:
                        continue
                    grouped.setdefault(sym, []).append(it)
                if grouped:
                    with _ALPHA_QUOTES_LOCK:
                        _ALPHA_QUOTES_BY_SYM.clear()
                        _ALPHA_QUOTES_BY_SYM.update(grouped)
                        _ALPHA_QUOTES_TS = time.time()
                        return _ALPHA_QUOTES_BY_SYM
    except Exception as exc:
        logger.debug("Binance Alpha live catalog refresh error: %s", exc)
    with _ALPHA_QUOTES_LOCK:
        return _ALPHA_QUOTES_BY_SYM


def get_coin_onchain_quotes(
    sym: str,
    fair_px: float,
    chain_meta: dict[str, Any] | None = None,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Aggregate real-time on-chain platform quotes: Binance Alpha (live ticker) + top DEX pools (DexScreener, 8s TTL)."""
    sym_u = normalize_sym(sym)
    now = time.time()
    cached = _ONCHAIN_QUOTES_CACHE.get_entry(sym_u)
    if not force and cached and (now - cached[0]) < 8.0:
        out_cached: list[dict[str, Any]] = []
        for row in cached[1]:
            r_copy = dict(row)
            px = _f(r_copy.get("price"))
            liq_ok = bool(r_copy.get("is_alpha")) or _f(r_copy.get("liquidity_usd")) >= 10_000.0
            r_copy["vs_perp_bps"] = round((fair_px - px) / px * 10000.0, 1) if (fair_px > 0 and px > 0 and liq_ok) else None
            out_cached.append(r_copy)
        return out_cached

    cm_chains = (chain_meta or {}).get("chains") or []
    cex_official_by_chain = _extract_cex_official_contracts(sym_u)
    cex_verified_addrs: set[str] = set()
    for _cid_o, _aset in cex_official_by_chain.items():
        cex_verified_addrs.update(_aset)
    for c in cm_chains:
        if c.get("cex_verified") and c.get("contract") and not c.get("deprecated") and not c.get("is_native_placeholder"):
            cex_verified_addrs.add(_norm_contract_addr(str(c.get("contract") or "")).lower())
    if sym_u in _CANONICAL_WRAPPED_ADDRS:
        for _w_cid, _w_addr in _CANONICAL_WRAPPED_ADDRS[sym_u]:
            cex_verified_addrs.add(_norm_contract_addr(_w_addr).lower())

    known_addrs: set[str] = set(cex_verified_addrs)
    probe_verified: list[tuple[str, str]] = []
    probe_unverified: list[tuple[str, str]] = []
    for c in cm_chains:
        if c.get("deprecated") or c.get("is_native_placeholder"):
            continue
        addr_raw = str(c.get("contract") or "").strip()
        if not addr_raw:
            continue
        cid_l = _norm_chain_id_key(str(c.get("chain_id") or ""))
        addr_l = _norm_contract_addr(addr_raw).lower()
        known_addrs.add(addr_l)
        if addr_l in cex_verified_addrs or c.get("cex_verified"):
            probe_verified.append((cid_l, addr_raw))
        else:
            probe_unverified.append((cid_l, addr_raw))
    for _cid_o, _aset in cex_official_by_chain.items():
        for _oa in sorted(_aset):
            probe_verified.append((_cid_o, _oa))
    probe_addrs: list[tuple[str, str]] = probe_verified + probe_unverified
    if not probe_addrs and sym_u in _CANONICAL_WRAPPED_ADDRS:
        probe_addrs = list(_CANONICAL_WRAPPED_ADDRS[sym_u])

    rows: list[dict[str, Any]] = []
    fetched_ms = int(now * 1000)
    proxy_url = get_settings().crypto_proxy_url

    # 1. Binance Alpha candidates (catalog + real-time per-token /alpha-trade/ticker for true second-level lastPrice)
    alpha_cands = _get_binance_alpha_catalog().get(sym_u) or []
    valid_alphas: list[tuple[dict[str, Any], str, str, str, str]] = []
    for it in alpha_cands:
        px = _f(it.get("price"))
        addr = str(it.get("contractAddress") or "").strip()
        if px <= 0:
            continue
        addr_l = _norm_contract_addr(addr).lower()
        addr_match = bool(addr_l and addr_l in known_addrs)
        px_ok = (fair_px <= 0) or (0.35 <= (px / fair_px) <= 2.85)
        if not addr_match and not px_ok:
            continue
        cid_raw = str(it.get("chainName") or it.get("chainId") or "").strip()
        chain_lbl = _CHAIN_PRETTY_NAMES.get(cid_raw.lower(), cid_raw.upper() or "On-Chain")
        alpha_id = str(it.get("alphaId") or "").strip()
        chain_slug = "bsc" if cid_raw.lower() in ("bsc", "56") else (cid_raw.lower() if cid_raw else "bsc")
        if addr_l:
            cex_verified_addrs.add(addr_l)
            if addr_l not in known_addrs:
                probe_addrs.insert(0, (chain_slug, addr))
                known_addrs.add(addr_l)
        valid_alphas.append((it, addr, chain_lbl, alpha_id, chain_slug))

    has_cex_official = bool(cex_verified_addrs)

    # 2. Deduplicate up to 4 contract addresses (prioritizing CEX-verified official contracts!) for DexScreener
    dedup_addrs: list[tuple[str, str]] = []
    seen_addr_l: set[str] = set()
    for cid, addr in probe_addrs:
        al = _norm_contract_addr(addr).lower()
        if al and al not in seen_addr_l:
            seen_addr_l.add(al)
            dedup_addrs.append((cid, addr))
    dedup_addrs = dedup_addrs[:4]

    def _fetch_alpha_ticker(alpha_id: str) -> dict[str, Any]:
        if not alpha_id:
            return {}
        try:
            with _make_client(proxy_url, timeout=3.0) as c:
                r = c.get(f"https://www.binance.com/bapi/defi/v1/public/alpha-trade/ticker?symbol={alpha_id}USDT")
                if r.status_code == 200:
                    d_tk = (r.json() or {}).get("data") or {}
                    if isinstance(d_tk, dict) and _f(d_tk.get("lastPrice")) > 0:
                        return d_tk
        except Exception:
            pass
        return {}

    def _fetch_ds(item: tuple[str, str]) -> list[dict[str, Any]]:
        cid_hint, addr = item
        out_local: list[dict[str, Any]] = []
        try:
            with _make_client(proxy_url, timeout=4.5) as c:
                r = c.get(f"https://api.dexscreener.com/latest/dex/tokens/{addr}")
                if r.status_code != 200:
                    return []
                pairs = (r.json() or {}).get("pairs") or []
                ts_now_ms = int(time.time() * 1000)
                for p in pairs:
                    px = _f(p.get("priceUsd"))
                    if px <= 0:
                        continue
                    if fair_px > 0 and not (0.35 <= (px / fair_px) <= 2.85):
                        continue
                    liq_obj = p.get("liquidity") or {}
                    liq = _f(liq_obj.get("usd"))
                    base_res = _f(liq_obj.get("base"))
                    quote_res = _f(liq_obj.get("quote"))
                    vol = _f((p.get("volume") or {}).get("h24"))
                    ch_id = _norm_chain_id_key(str(p.get("chainId") or cid_hint or ""))
                    addr_l = _norm_contract_addr(addr).lower()
                    is_verified = (addr_l in cex_verified_addrs) or (addr_l in (cex_official_by_chain.get(ch_id) or set()))
                    if has_cex_official and not is_verified:
                        # Unverified bridged/third-party chain when CEX official contracts exist: require deep real pool + security pass
                        if liq < 50_000 or vol < 10_000:
                            continue
                        if _check_web3_token_security(ch_id, addr).get("is_risky"):
                            continue
                    else:
                        if liq < 10_000 or vol < 1_000:
                            continue
                        if not is_verified and _check_web3_token_security(ch_id, addr).get("is_risky"):
                            continue
                    base_tok = p.get("baseToken") or {}
                    quote_tok = p.get("quoteToken") or {}
                    base_addr = _norm_contract_addr(str(base_tok.get("address") or "")).lower()
                    if base_addr and base_addr != addr_l:
                        continue
                    dex_id = str(p.get("dexId") or "dex").lower()
                    labels = [str(lb).upper() for lb in (p.get("labels") or []) if lb]
                    pretty_dex = _DEX_PRETTY_NAMES.get(dex_id, dex_id.replace("-", " ").title())
                    if labels and labels[0] not in pretty_dex.upper():
                        pretty_dex = f"{pretty_dex} {labels[0]}"
                    chain_lbl = _CHAIN_PRETTY_NAMES.get(ch_id, ch_id.upper() or "On-Chain")
                    quote_sym = str(quote_tok.get("symbol") or "USD")
                    pair_lbl = f"{base_tok.get('symbol') or sym_u}/{quote_sym}"
                    out_local.append(
                        {
                            "platform_id": dex_id,
                            "platform": pretty_dex,
                            "is_alpha": False,
                            "is_realtime": True,
                            "cex_verified": is_verified,
                            "updated_at_ms": ts_now_ms,
                            "chain": chain_lbl,
                            "pair": pair_lbl,
                            "price": px,
                            "chg_24h_pct": round(_f((p.get("priceChange") or {}).get("h24")), 2),
                            "vol_24h_usd": round(vol, 2),
                            "vol_24h_coin": round(vol / px, 2) if (vol > 0 and px > 0) else 0.0,
                            "liquidity_usd": round(liq, 2),
                            "base_reserve": round(base_res, 2) if base_res > 0 else 0.0,
                            "quote_reserve": round(quote_res, 2) if quote_res > 0 else 0.0,
                            "quote_symbol": quote_sym,
                            "holders": 0,
                            "contract": addr,
                            "url": str(p.get("url") or ""),
                            "vs_perp_bps": round((fair_px - px) / px * 10000.0, 1) if (fair_px > 0 and px > 0) else None,
                        }
                    )
        except Exception as exc:
            logger.debug("DexScreener %s/%s error: %s", sym_u, addr[:10], exc)
        return out_local

    alpha_tickers: dict[str, dict[str, Any]] = {}
    dex_raw_rows: list[dict[str, Any]] = []
    workers = max(1, min(6, len(dedup_addrs) + len(valid_alphas)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        alpha_futs = {aid: pool.submit(_fetch_alpha_ticker, aid) for _, _, _, aid, _ in valid_alphas if aid}
        ds_futs = [pool.submit(_fetch_ds, item) for item in dedup_addrs]
        for aid, fut in alpha_futs.items():
            try:
                alpha_tickers[aid] = fut.result() or {}
            except Exception:
                alpha_tickers[aid] = {}
        for fut in ds_futs:
            try:
                dex_raw_rows.extend(fut.result() or [])
            except Exception:
                pass

    cm_by_addr: dict[str, dict[str, Any]] = {
        str(c.get("contract") or "").strip().lower(): c
        for c in cm_chains
        if c.get("contract")
    }
    cm_by_cid: dict[str, dict[str, Any]] = {
        str(c.get("chain_id") or "").strip().lower(): c
        for c in cm_chains
        if c.get("chain_id")
    }
    fetched_ms = int(time.time() * 1000)
    for it, addr, chain_lbl, alpha_id, chain_slug in valid_alphas:
        tk = alpha_tickers.get(alpha_id) or {}
        live_px = _f(tk.get("lastPrice"))
        px = live_px if live_px > 0 else _f(it.get("price"))
        chg = round(_f(tk.get("priceChangePercent")), 2) if tk.get("priceChangePercent") is not None else round(_f(it.get("percentChange24h")), 2)
        alpha_vol = _f(it.get("volume24h"))
        mc = cm_by_addr.get(addr.lower()) or {}
        bn_pct = _f(mc.get("chain_bn_holding_pct"))
        bn_uh = int(_f(mc.get("chain_bn_unique_holders")))
        top10_pct = _f(mc.get("chain_top10_holders_pct"))
        bn_sup = _f(mc.get("web3_total_supply")) or _f(mc.get("onchain_supply"))
        bn_coin = round(bn_sup * bn_pct / 100.0, 2) if (bn_pct > 0 and bn_sup > 0) else 0.0
        rows.append(
            {
                "platform_id": "binance_alpha",
                "platform": "Binance Alpha",
                "is_alpha": True,
                "is_realtime": True,
                "cex_verified": True,
                "updated_at_ms": fetched_ms,
                "chain": chain_lbl,
                "pair": f"{sym_u}/USDT" + (f" ({alpha_id})" if alpha_id else ""),
                "price": px,
                "chg_24h_pct": chg,
                "vol_24h_usd": round(alpha_vol, 2),
                "vol_24h_coin": round(alpha_vol / px, 2) if (alpha_vol > 0 and px > 0) else 0.0,
                "liquidity_usd": round(_f(it.get("liquidity")), 2),
                "base_reserve": 0.0,
                "quote_reserve": 0.0,
                "bn_holding_pct": round(bn_pct, 2) if bn_pct > 0 else None,
                "bn_holding_coin": bn_coin,
                "bn_unique_holders": bn_uh,
                "top10_holders_pct": round(top10_pct, 2) if top10_pct > 0 else None,
                "holders": int(_f(it.get("holders"))) or int(_f(mc.get("chain_holders"))),
                "contract": addr,
                "url": f"https://www.binance.com/en/alpha/{chain_slug}/{addr}" if addr else "",
                "vs_perp_bps": round((fair_px - px) / px * 10000.0, 1) if (fair_px > 0 and px > 0) else None,
            }
        )

    # Deduplicate by (platform, chain, pair) keeping highest liquidity/volume pool, cap at top 8 DEX pools
    best_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for dr in dex_raw_rows:
        k = (dr["platform"], dr["chain"], dr["pair"])
        prev = best_by_key.get(k)
        if not prev or (dr["vol_24h_usd"] + dr["liquidity_usd"]) > (prev["vol_24h_usd"] + prev["liquidity_usd"]):
            best_by_key[k] = dr
    top_dex = sorted(best_by_key.values(), key=lambda x: -(x["vol_24h_usd"] * 0.7 + x["liquidity_usd"] * 1.3))[:8]
    rows.extend(top_dex)

    # 3. Strictly gated fallback from chain_meta (Binance Web3 / GeckoTerminal) — NEVER admit dust/zombie/honeypot pools!
    covered_chains = {r["chain"].lower() for r in rows if not r.get("is_alpha")}
    for c in cm_chains:
        if c.get("deprecated") or c.get("is_native_placeholder"):
            continue
        c_px = _f(c.get("chain_price"))
        c_liq = _f(c.get("chain_liquidity"))
        c_vol = _f(c.get("chain_vol_24h"))
        c_holders = int(_f(c.get("chain_holders")))
        cid_l = _norm_chain_id_key(str(c.get("chain_id") or ""))
        c_addr = str(c.get("contract") or "").strip()
        c_addr_l = _norm_contract_addr(c_addr).lower()
        c_lbl = _CHAIN_PRETTY_NAMES.get(cid_l, str(c.get("label") or c.get("chain_id") or ""))
        if c_px <= 0 or c_lbl.lower() in covered_chains:
            continue
        if fair_px > 0 and not (0.50 <= (c_px / fair_px) <= 2.00):
            continue
        is_verified = bool(
            c.get("cex_verified")
            or (c_addr_l and c_addr_l in cex_verified_addrs)
            or (c_addr_l and c_addr_l in (cex_official_by_chain.get(cid_l) or set()))
        )
        if is_verified:
            # Even for CEX-verified official contracts, require real active pool liquidity/volume (blocks $14-$853 dust pools!)
            if c_liq < 10_000.0 or c_vol < 1_000.0:
                continue
        else:
            # Unverified chain (not in CEX official D/W catalog, e.g. SOPH Arbitrum/Polygon, BTW Eth, ZETA/LUMIA BSC):
            # Require substantial real liquidity, real trading volume, non-zero holders, AND clean Web3 security audit
            min_liq = 50_000.0 if has_cex_official else 15_000.0
            min_vol = 10_000.0 if has_cex_official else 2_000.0
            min_hld = 100 if has_cex_official else 50
            if c_liq < min_liq or c_vol < min_vol or (c_holders < min_hld and c_liq < 200_000.0):
                continue
            if _check_web3_token_security(cid_l, c_addr).get("is_risky"):
                continue
        rows.append(
            {
                "platform_id": "web3_agg",
                "platform": str(c.get("supply_source") or "链上 DEX 聚合"),
                "is_alpha": False,
                "is_realtime": False,
                "cex_verified": is_verified,
                "updated_at_ms": fetched_ms,
                "chain": c_lbl,
                "pair": f"{sym_u}/USD",
                "price": c_px,
                "chg_24h_pct": None,
                "vol_24h_usd": round(c_vol, 2),
                "vol_24h_coin": round(c_vol / c_px, 2) if (c_vol > 0 and c_px > 0) else 0.0,
                "liquidity_usd": round(c_liq, 2),
                "base_reserve": 0.0,
                "quote_reserve": 0.0,
                "bn_holding_pct": round(_f(c.get("chain_bn_holding_pct")), 2) if _f(c.get("chain_bn_holding_pct")) > 0 else None,
                "bn_unique_holders": int(_f(c.get("chain_bn_unique_holders"))),
                "top10_holders_pct": round(_f(c.get("chain_top10_holders_pct")), 2) if _f(c.get("chain_top10_holders_pct")) > 0 else None,
                "holders": c_holders,
                "contract": c_addr,
                "url": str(c.get("explorer_url") or ""),
                "vs_perp_bps": round((fair_px - c_px) / c_px * 10000.0, 1) if (fair_px > 0 and c_px > 0 and c_liq >= 10_000.0) else None,
            }
        )

    rows.sort(key=lambda x: (0 if x.get("is_alpha") else 1, -x["vol_24h_usd"], -x["liquidity_usd"]))
    _ONCHAIN_QUOTES_CACHE.set(sym_u, rows, ttl=8.0, ts=now)
    return rows


# ---------------------------------------------------------------------------
# Exchange Deposit & Withdraw Status Engine (Gate / Bitget / MEXC / KuCoin)
# ---------------------------------------------------------------------------

def _dw_history_path() -> Path:
    return get_settings().meta_dir / "oi_dw_status_history.json"


def _load_dw_state_history_locked() -> None:
    """Load v2 DW transition state log (with automatic migration from legacy v1 closed-only dict)."""
    global _DW_STATE_LOADED, _DW_WATCHER_BASELINE_MS
    if _DW_STATE_LOADED:
        return
    p = _dw_history_path()
    if p.exists():
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                if raw.get("_v") == 2 and isinstance(raw.get("routes"), dict):
                    _DW_WATCHER_BASELINE_MS = int(raw.get("baseline_ms") or 0)
                    for k, rec in raw["routes"].items():
                        if isinstance(rec, dict) and "s" in rec and "t" in rec:
                            _DW_STATE_LOG[str(k)] = rec
                else:
                    # Legacy v1: { "SYM|venue|net|dep|wd": first_closed_ts_ms }
                    min_ts = 0
                    for k, v in raw.items():
                        if isinstance(v, (int, float)) and v > 0:
                            ts_i = int(v)
                            _DW_STATE_LOG[str(k)] = {"s": 0, "t": ts_i, "e": 0, "lc": ts_i, "lce": 0}
                            if not min_ts or ts_i < min_ts:
                                min_ts = ts_i
                    if min_ts:
                        _DW_WATCHER_BASELINE_MS = min_ts
        except Exception as exc:
            logger.warning("Corrupt DW state history file %s (%s); backing up before rebuild", p.name, exc)
            try:
                bak = p.with_name(f"oi_dw_status_history.corrupt.{int(time.time())}.json")
                os.replace(p, bak)
            except OSError:
                pass
    _DW_STATE_LOADED = True


def _save_dw_state_history_locked() -> None:
    p = _dw_history_path()
    payload = {
        "_v": 2,
        "baseline_ms": _DW_WATCHER_BASELINE_MS,
        "updated_ms": int(time.time() * 1000),
        "routes": _DW_STATE_LOG,
    }
    _atomic_write_json(p, payload)


def _record_dw_observations(
    sym_rows_list: list[tuple[str, list[dict[str, Any]]]],
    populate_rows: bool = False,
    read_only: bool = False,
) -> int:
    """Update or read per-(sym, venue, raw_network, dep|wd) state & transition timeline.

    When `read_only=True` (request thread), attaches existing watcher timeline metadata WITHOUT mutating
    `_DW_STATE_LOG` or writing disk, eliminating concurrent multi-request flip jitter (N12).
    """
    global _DW_WATCHER_BASELINE_MS
    now_ms = int(time.time() * 1000)
    changed = False
    flips = 0
    with _DW_LOCK:
        _load_dw_state_history_locked()
        if not read_only and not _DW_WATCHER_BASELINE_MS:
            _DW_WATCHER_BASELINE_MS = now_ms
            changed = True
        for sym, rows in sym_rows_list:
            for r in rows:
                v = r["venue"]
                net = r["network"]
                for field, key_tag, prefix in (
                    ("deposit_open", "dep", "deposit"),
                    ("withdraw_open", "wd", "withdraw"),
                ):
                    st_val = r.get(field)
                    k = f"{sym}|{v}|{net}|{key_tag}"
                    if st_val is None:
                        if populate_rows:
                            r[f"{prefix}_closed_since_ms"] = None
                            r[f"{prefix}_status_since_ms"] = None
                            r[f"{prefix}_status_exact"] = False
                        continue
                    new_s = 1 if st_val is True else 0
                    rec = _DW_STATE_LOG.get(k)
                    if not read_only:
                        if rec is None:
                            rec = {"s": new_s, "t": now_ms, "e": 0}
                            if new_s == 0:
                                rec["lc"] = now_ms
                                rec["lce"] = 0
                            _DW_STATE_LOG[k] = rec
                            changed = True
                        elif rec.get("s") != new_s:
                            old_s = int(rec.get("s", 1 - new_s))
                            rec["s"] = new_s
                            rec["t"] = now_ms
                            rec["e"] = 1
                            if new_s == 0:
                                rec["lc"] = now_ms
                                rec["lce"] = 1
                            else:
                                rec["lo"] = now_ms
                                rec["loe"] = 1
                            ev = list(rec.get("ev") or [])
                            ev.append([now_ms, old_s, new_s])
                            rec["ev"] = ev[-6:]
                            changed = True
                            flips += 1

                    if populate_rows:
                        eff_rec = rec if (rec is not None and rec.get("s") == new_s) else None
                        t_ms = eff_rec.get("t") if eff_rec else None
                        r[f"{prefix}_closed_since_ms"] = t_ms if new_s == 0 else None
                        r[f"{prefix}_status_since_ms"] = t_ms
                        r[f"{prefix}_status_exact"] = bool(eff_rec.get("e")) if eff_rec else False
                        r[f"{prefix}_last_closed_ms"] = rec.get("lc") if rec else None
                        r[f"{prefix}_last_closed_exact"] = bool(rec.get("lce")) if rec else False
                        r[f"{prefix}_last_opened_ms"] = rec.get("lo") if rec else None
                        r[f"{prefix}_last_opened_exact"] = bool(rec.get("loe")) if rec else False
                        r[f"{prefix}_events"] = [
                            {"ts_ms": int(x[0]), "from": "open" if x[1] else "closed", "to": "open" if x[2] else "closed"}
                            for x in ((rec or {}).get("ev") or [])
                            if isinstance(x, list) and len(x) >= 3
                        ]
        if changed and not read_only:
            _save_dw_state_history_locked()
    return flips


def _update_dw_closed_timestamps(sym: str, rows: list[dict[str, Any]]) -> None:
    """Attach watcher-maintained DW open/close timestamps and exact flip timeline (read-only on request path)."""
    _record_dw_observations([(sym, rows)], populate_rows=True, read_only=True)


def _parse_bool_flag(v: Any) -> bool | None:
    if v is None or v == "":
        return None
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("true", "1", "yes"):
        return True
    if s in ("false", "0", "no"):
        return False
    return None


def _classify_gate_currency(item: dict[str, Any]) -> tuple[bool, set[str], str]:
    """Detect Gate off-chain synthetic / tokenized-stock internal ledger currencies (addr='invalid-*', category='stocks'...)."""
    if not isinstance(item, dict):
        return False, set(), ""
    cats = {str(c).strip().lower() for c in (item.get("category") or []) if str(c).strip()}
    rwa_cats = cats & _GATE_NON_CRYPTO_CATEGORIES
    chains = item.get("chains") or []
    all_invalid = bool(chains) and all(str(ch.get("addr") or "").strip().lower().startswith("invalid-") for ch in chains)
    dep_all_off = (
        all(_parse_bool_flag(ch.get("deposit_disabled")) is True for ch in chains)
        if chains
        else (_parse_bool_flag(item.get("deposit_disabled")) is True)
    )
    wd_all_off = (
        all(_parse_bool_flag(ch.get("withdraw_disabled")) is True for ch in chains)
        if chains
        else (_parse_bool_flag(item.get("withdraw_disabled")) is True)
    )
    if all_invalid:
        if rwa_cats:
            return True, rwa_cats, "Gate 站内股票/Pre-IPO 合成凭证（无链上充提通道）"
        return True, rwa_cats, "Gate 站内合成/杠杆凭证（无链上充提通道）"
    if rwa_cats and dep_all_off and wd_all_off:
        has_real_addr = any(
            str(ch.get("addr") or "").strip() and not str(ch.get("addr") or "").strip().lower().startswith("invalid-")
            for ch in chains
        )
        if not has_real_addr:
            return True, rwa_cats, "Gate 站内股票/传统资产凭证（不开放链上充提）"
    return False, rwa_cats, ""


def _parse_gate_currency(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(item, dict):
        return out
    is_synth, _, _ = _classify_gate_currency(item)
    if is_synth:
        return out
    delisted = bool(item.get("delisted"))
    chains = item.get("chains") or []
    if chains:
        for ch in chains:
            addr = str(ch.get("addr") or "").strip()
            if addr.lower().startswith("invalid-"):
                continue
            dep_dis = _parse_bool_flag(ch.get("deposit_disabled"))
            wd_dis = _parse_bool_flag(ch.get("withdraw_disabled"))
            out.append(
                {
                    "venue": "gate",
                    "venue_name": "Gate",
                    "network": str(ch.get("name") or item.get("chain") or "UNKNOWN"),
                    "contract": addr,
                    "deposit_open": (not dep_dis) if dep_dis is not None else None,
                    "withdraw_open": (not wd_dis) if wd_dis is not None else None,
                    "withdraw_delayed": bool(ch.get("withdraw_delayed")),
                    "delisted": delisted,
                    "withdraw_fee": "",
                    "confirmations": "",
                    "maintain_end": "",
                    "notice_url": "",
                }
            )
    else:
        dep_dis = _parse_bool_flag(item.get("deposit_disabled"))
        wd_dis = _parse_bool_flag(item.get("withdraw_disabled"))
        out.append(
            {
                "venue": "gate",
                "venue_name": "Gate",
                "network": str(item.get("chain") or "MAIN"),
                "contract": "",
                "deposit_open": (not dep_dis) if dep_dis is not None else None,
                "withdraw_open": (not wd_dis) if wd_dis is not None else None,
                "withdraw_delayed": bool(item.get("withdraw_delayed")),
                "delisted": delisted,
                "withdraw_fee": "",
                "confirmations": "",
                "maintain_end": "",
                "notice_url": "",
            }
        )
    return out


def _parse_bitget_coin(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ch in item.get("chains") or []:
        dep_c = str(ch.get("depositConfirm") or "")
        wd_c = str(ch.get("withdrawConfirm") or "")
        out.append(
            {
                "venue": "bitget",
                "venue_name": "Bitget",
                "network": str(ch.get("chain") or "UNKNOWN"),
                "contract": str(ch.get("contractAddress") or ""),
                "deposit_open": _parse_bool_flag(ch.get("rechargeable")),
                "withdraw_open": _parse_bool_flag(ch.get("withdrawable")),
                "withdraw_delayed": False,
                "delisted": False,
                "need_tag": _parse_bool_flag(ch.get("needTag")),
                "min_deposit": str(ch.get("minDepositAmount") or ""),
                "min_withdraw": str(ch.get("minWithdrawAmount") or ""),
                "withdraw_fee": str(ch.get("withdrawFee") or ""),
                "confirmations": f"充{dep_c}/提{wd_c}" if (dep_c or wd_c) else "",
                "maintain_end": "",
                "notice_url": "",
            }
        )
    return out


def _parse_binance_coin(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ch in item.get("networkList") or []:
        net = str(ch.get("network") or "").strip()
        if not net or net.upper() == "FIAT_MONEY":
            continue
        c_in = str(ch.get("minConfirm") or "")
        c_out = str(ch.get("unLockConfirm") or "")
        conf = f"充{c_in}/解{c_out}" if (c_in and c_out) else (c_in or c_out)
        out.append(
            {
                "venue": "binance",
                "venue_name": "Binance",
                "network": net,
                "contract": _norm_contract_addr(str(ch.get("contractAddress") or "")),
                "deposit_open": _parse_bool_flag(ch.get("depositEnable")),
                "withdraw_open": _parse_bool_flag(ch.get("withdrawEnable")),
                "withdraw_delayed": bool(ch.get("busy")),
                "delisted": False,
                "need_tag": bool(ch.get("memoRegex")),
                "min_deposit": "",
                "min_withdraw": str(ch.get("withdrawMin") or ""),
                "withdraw_fee": str(ch.get("withdrawFee") or ""),
                "confirmations": conf,
                "deposit_desc": str(ch.get("depositDesc") or ""),
                "withdraw_desc": str(ch.get("withdrawDesc") or ""),
                "maintain_end": str(ch.get("estimatedRecoveryTime") or ""),
                "notice_url": "",
            }
        )
    return out


def _parse_binance_alpha_coin(item: dict[str, Any], alpha_offline: bool = False) -> dict[str, Any] | None:
    net = str(item.get("network") or "").strip()
    if not net:
        return None
    alpha_id = str(item.get("coin") or "").strip()
    wd_fee = item.get("withdrawFee")
    wd_min = item.get("withdrawMin")
    dep_open = _parse_bool_flag(item.get("depositEnable"))
    wd_open = _parse_bool_flag(item.get("withdrawEnable"))
    dep_desc = ""
    if dep_open is False:
        dep_desc = "Binance Alpha 钱包当前暂停该链充值" + ("（Alpha 交易已下架）" if alpha_offline else "")
    wd_desc = ""
    if wd_open is False:
        wd_desc = "Binance Alpha 钱包当前暂停该链提现"
    return {
        "venue": "binance",
        "venue_name": "Binance",
        "network": f"{net} [Alpha]",
        "is_alpha": True,
        "alpha_id": alpha_id,
        "alpha_offline": alpha_offline,
        "contract": _norm_contract_addr(str(item.get("contractAddress") or "")),
        "deposit_open": dep_open,
        "withdraw_open": wd_open,
        "withdraw_delayed": False,
        "delisted": alpha_offline,
        "need_tag": False,
        "min_deposit": "",
        "min_withdraw": str(wd_min) if wd_min not in (None, "") else "",
        "withdraw_fee": str(wd_fee) if wd_fee not in (None, "") else "",
        "confirmations": "",
        "deposit_desc": dep_desc,
        "withdraw_desc": wd_desc,
        "maintain_end": "",
        "notice_url": "",
    }


_DW_CHAIN_ALIASES: dict[str, tuple[str, ...]] = {
    "BSC": ("BEP20", "BNB SMART CHAIN", "BNBSMARTCHAIN", "BSC", "BSC_BEP20", "BNB"),
    "TON": ("TONCOIN", "TON", "THE OPEN NETWORK", "TONMEMO"),
    "Ethereum": ("ERC20", "ETHEREUM", "ETH", "ETH_ERC20"),
    "Tron": ("TRC20", "TRON", "TRX", "TRX_TRC20"),
    "Solana": ("SOLANA", "SOL", "SPL"),
    "Arbitrum": ("ARBITRUM", "ARB", "ARBI", "ARBITRUM ONE", "ARBITRUMONE", "ARBEVM"),
    "Arbitrum Nova": ("ARBNOVA", "ARBINOVA", "ARBITRUM NOVA"),
    "Optimism": ("OPTIMISM", "OP", "OP MAINNET", "OPETH"),
    "Base": ("BASE", "BASEERC20", "BASEEVM", "BASE MAINNET"),
    "Polygon": ("POLYGON", "POLYGON POS", "MATIC", "POL"),
    "Bitcoin": ("BTC", "BITCOIN"),
    "BRC20": ("BRC20", "BTCBRC"),
    "Lightning": ("LIGHTNING", "LIGHTNING NETWORK", "BTCLN"),
    "Endurance (ESC)": ("ENDURANCE", "ENDURANCE SMART CHAIN", "ESC", "ACE"),
    "Avalanche C": (
        "AVAX",
        "AVALANCHE",
        "AVAXC",
        "CAVAX",
        "AVAX-C",
        "AVAX_C",
        "C-CHAIN",
        "AVAX C-CHAIN",
        "AVAXC-CHAIN",
        "AVAXCCHAIN",
        "AVALANCHE C-CHAIN",
        "AVALANCHE C CHAIN",
    ),
    "Avalanche X": (
        "AVAXX",
        "AVAX-X",
        "AVAX_X",
        "X-CHAIN",
        "AVAX X-CHAIN",
        "AVAXX-CHAIN",
        "AVALANCHE X-CHAIN",
        "AVALANCHE X CHAIN",
    ),
    "zkSync Era": ("ZKSYNC", "ZKV2", "ZKSYNC ERA", "ZKSYNCERA", "ZKSERA", "ZKS20"),
    "zkSync Lite": ("ZKSYNC LITE", "ZKSYNCLITE"),
    "Linea": ("LINEA", "LINEAETH"),
    "Scroll": ("SCROLL", "SCROLLETH"),
    "Starknet": ("STARKNET", "STRK", "STRKETH"),
    "Mantle": ("MANTLE", "MNT"),
    "Manta": ("MANTA", "MANTAETH", "MANTANETWORK"),
    "Taiko": ("TAIKO", "TAIKOETH"),
    "opBNB": ("OPBNB", "OPBNB MAINNET"),
    "X Layer": ("X LAYER", "XLAYER", "X-LAYER"),
    "Robinhood": ("ROBINHOOD", "ROBINHOOD CHAIN"),
    "Sui": ("SUI", "SUINETWORK", "SUI NETWORK", "SUINEW"),
    "Aptos": ("APT", "APTOS"),
    "Near": ("NEAR", "NEAR PROTOCOL", "NEARPROTOCOL"),
    "HyperEVM": ("HYPEREVM", "HYPEEVM", "HYPERLIQUID"),
    "Sonic": ("SONIC", "S"),
    "Berachain": ("BERA", "BERACHAIN"),
    "Monad": ("MON", "MONAD"),
    "Ronin": ("RONIN", "RON"),
    "Canton": ("CANTON", "CANTON NETWORK", "CC"),
    "Chiliz": ("CHZ", "CHZ2", "CHILIZ", "CHILIZ CHAIN", "CAP20"),
    "Cardano": ("ADA", "CARDANO"),
    "Algorand": ("ALGO", "ALGORAND"),
    "Cosmos": ("ATOM", "ATOM1", "COSMOS", "COSMOS HUB"),
    "Celestia": ("TIA", "CELESTIA"),
    "Kaia": ("KAIA", "KLAY", "KLAYTN"),
    "Polkadot Asset Hub": ("ASSETHUB POLKADOT", "POLKADOT ASSETHUB", "POLKADOTASSETHUB", "DOTSM", "STATEMINT"),
    "Kusama Asset Hub": ("ASSETHUB KUSAMA", "ASSETHUBKUSAMA", "ASSET HUB KUSAMA", "KSMASSETHUB", "KSMSM", "STATEMINE"),
    "Stellar": ("XLM", "STELLAR", "STELLAR LUMENS", "STELLARLUMENS"),
    "XRP": ("XRP", "RIPPLE", "XRPL"),
    "Dogecoin": ("DOGE", "DOGECOIN"),
    "Litecoin": ("LTC", "LITECOIN"),
    "Bitcoin Cash": ("BCH", "BCHN", "BITCOIN CASH", "BITCOINCASH"),
    "Bitcoin SV": ("BSV", "BCHSV", "BITCOIN SV"),
    "Ethereum Classic": ("ETC", "ETHEREUM CLASSIC"),
    "ETHW": ("ETHW", "ETHEREUM POW", "ETHEREUMPOW"),
    "Hedera": ("HBAR", "HEDERA"),
    "VeChain": ("VET", "VECHAIN"),
    "Tezos": ("XTZ", "TEZOS"),
    "Etherlink": ("ETHERLINK", "XTZ EVM", "XTZEVM"),
    "Injective": ("INJ", "INJECTIVE"),
    "Bittensor": ("TAO", "BITTENSOR"),
    "Stacks": ("STX", "STACKS", "L-STACKS"),
    "Movement": ("MOVE", "MOVEMENT"),
    "Story": ("STORY", "IP"),
    "Conflux eSpace": ("CFX-EVM", "CFXEVM", "CFX_EVM", "CONFLUX ESPACE"),
    "Conflux Core": ("CFX", "CFXCORE", "CONFLUX"),
    "Kava EVM": ("KAVAEVM", "KAVA EVM CO-CHAIN"),
    "Cronos": ("CRO", "CRONOS", "CRONOSCHAIN"),
    "Filecoin": ("FIL", "FILECOIN"),
    "Filecoin EVM": ("FEVM", "FILEVM"),
    "Merlin": ("MERLIN", "MERLIN NETWORK", "MERLBTC"),
    "NEO N3": ("NEO3", "NEON3", "N3"),
    "Zcash": ("ZEC", "ZCASH"),
    "ZetaChain": ("ZETA", "ZETACHAIN"),
    "Ravencoin": ("RVN", "RAVENCOIN"),
    "THORChain": ("RUNE", "THORCHAIN"),
    "Harmony": ("ONE", "HARMONY"),
    "Kaspa": ("KAS", "KASPA"),
    "Internet Computer": ("ICP", "DFINITY", "INTERNET COMPUTER"),
    "Arweave": ("AR", "ARWEAVE"),
    "0G": ("0G", "ZEROGRAVITY"),
    "Vaulta (EOS)": ("EOS", "VAULTA"),
    "Babylon": ("BABY", "BABYLON"),
    "Chromia": ("CHR", "CHROMIA"),
    "Core": ("CORE", "COREDAO"),
    "Dymension": ("DYM", "DYMENSION", "DYMEVM"),
    "MultiversX": ("EGLD", "ELROND"),
    "Enjin": ("ENJ", "ENJIN", "ENJIN RELAY CHAIN"),
    "Flare": ("FLR", "FLARE"),
    "Initia": ("INIT", "INITIA"),
    "IoTeX": ("IOTX", "IOTEX", "IOTXEVM"),
    "Metis": ("METIS", "METISTOKEN"),
    "Mitosis": ("MITO", "MITOSIS"),
    "World Chain": ("WLD", "WORLD CHAIN", "WORLDCHAIN"),
    "Plasma": ("PLASMA", "XPL"),
    "eCash": ("XEC", "ECASH"),
    "WAX": ("WAX", "WAX1", "WAXP"),
    "Ontology": ("ONT", "ONTOLOGY"),
    "Polymesh": ("POLYX", "POLYMESH"),
    "Somnia": ("SOMI", "SOMNIA"),
    "MegaETH": ("MEGA", "MEGAETH"),
    "Allora": ("ALLO", "ALLORA"),
    "Partisia": ("MPC", "PARTISIA", "PARTISIABLOCKCHAIN"),
    "Gunz": ("GUN", "GUNZ"),
    "Immutable": ("IMMUTABLE", "IMX"),
    "Peaq": ("PEAQ", "PEAQEVM"),
    "Pi Network": ("PI", "PI NETWORK"),
    "Nervos": ("CKB", "NERVOS"),
    "Unichain": ("UNICHAIN",),
    "Qtum": ("QTUM", "QUANTUM"),
    "Celo": ("CELO", "CELO-TOKEN"),
}
_DW_CHAIN_LOOKUP: dict[str, str] = {
    alias: canon for canon, names in _DW_CHAIN_ALIASES.items() for alias in names
}


def _dw_chain(row: dict[str, Any]) -> str:
    name = row["network"].strip().upper()
    primary = name.partition("(")[0].partition("[")[0].strip()
    if row["venue"] == "gate" and primary == "GRAM":
        return "TON"
    if row["venue"] == "bybit" and primary == "ZKSYNC":
        return "zkSync Lite"
    if primary == "ASSET HUB":
        if "KUSAMA" in name or "STATEMINE" in name:
            return "Kusama Asset Hub"
        if "POLKADOT" in name or "STATEMINT" in name:
            return "Polkadot Asset Hub"
    if primary == "DATA NETWORK" and "STORY" in name:
        return "Story"
    hit = _DW_CHAIN_LOOKUP.get(primary)
    if hit:
        return hit
    if primary:
        return primary
    return name


_CHAIN_ID_TO_DW_CANON: dict[str, str] = {
    "bsc": "BSC",
    "ethereum": "Ethereum",
    "solana": "Solana",
    "ton": "TON",
    "tron": "Tron",
    "arbitrum": "Arbitrum",
    "optimism": "Optimism",
    "base": "Base",
    "polygon": "Polygon",
    "avalanche": "Avalanche C",
    "avax": "Avalanche C",
    "zksync": "zkSync Era",
    "linea": "Linea",
    "scroll": "Scroll",
    "starknet": "Starknet",
    "sui": "Sui",
    "aptos": "Aptos",
    "mantle": "Mantle",
    "manta": "Manta",
    "sonic": "Sonic",
    "berachain": "Berachain",
    "ronin": "Ronin",
    "hyperevm": "HyperEVM",
    "near": "Near",
    "celo": "Celo",
}
_DW_CONTRACT_REPORTING_VENUES = frozenset({"binance", "okx", "bybit", "gate", "bitget", "kucoin", "htx"})
_DW_IGNORED_NATIVE_CHAINS = frozenset({"UNKNOWN", "OTHER", "INTERNAL", "MAIN", "NONE", ""})


def _annotate_chain_supply_integrity(
    chain_meta: dict[str, Any],
    dw_status: dict[str, Any] | None,
    fair_px: float,
) -> dict[str, Any]:
    """Return a copy of chain_meta with native-mainnet awareness, honest share basis, and supply/price anomaly flags."""
    meta = dict(chain_meta or {})
    raw_chains = list(meta.get("chains") or [])

    covered_dw: set[str] = set()
    for c in raw_chains:
        cid = str(c.get("chain_id") or "").lower().strip()
        if cid in _CHAIN_ID_TO_DW_CANON:
            covered_dw.add(_CHAIN_ID_TO_DW_CANON[cid].upper())
        lbl = str(c.get("label") or "").upper().strip()
        if lbl:
            covered_dw.add(lbl)

    dw_by_chain: dict[str, list[dict[str, Any]]] = {}
    for r in ((dw_status or {}).get("routes") or []):
        ch = str(r.get("chain") or _dw_chain(r)).strip()
        if not ch or ch.upper() in _DW_IGNORED_NATIVE_CHAINS:
            continue
        dw_by_chain.setdefault(ch, []).append(r)

    native_dw_chains: list[str] = []
    for ch, rlist in sorted(dw_by_chain.items()):
        if ch.upper() in covered_dw:
            continue
        has_any_contract = any(str(r.get("contract") or "").strip() for r in rlist)
        has_reporting_venue = any(str(r.get("venue") or "").lower() in _DW_CONTRACT_REPORTING_VENUES for r in rlist)
        if has_reporting_venue and not has_any_contract:
            native_dw_chains.append(ch)

    has_native = bool(native_dw_chains)
    total_ref = (
        _f(meta.get("total_supply"))
        or _f(meta.get("max_supply"))
        or _f(meta.get("cmc_circ_supply"))
        or _f(meta.get("binance_circ_supply"))
    )

    sym_meta = normalize_sym(str(meta.get("sym") or ""))
    annotated: list[dict[str, Any]] = []
    for c in raw_chains:
        item = dict(c)
        addr_l = _norm_contract_addr(str(item.get("contract") or "")).lower()
        cid_l = str(item.get("chain_id") or "").lower().strip()
        is_native_ph = bool(item.get("is_native_placeholder")) or (addr_l in _NATIVE_PLACEHOLDER_ADDRS)
        dep_info = _DEPRECATED_CONTRACTS.get((sym_meta, cid_l, addr_l))
        is_dep = bool(item.get("deprecated")) or bool(dep_info)
        item["is_native_placeholder"] = is_native_ph
        item["deprecated"] = is_dep

        sup = _f(item.get("onchain_supply"))
        c_px = _f(item.get("chain_price"))
        anomaly = bool(item.get("supply_anomaly")) or is_dep
        anomaly_kind = str(item.get("supply_anomaly_kind") or "")
        anomaly_reason = str(item.get("supply_anomaly_reason") or "")
        if is_dep:
            anomaly = True
            anomaly_kind = anomaly_kind or "deprecated_migrated"
            anomaly_reason = anomaly_reason or (dep_info["reason"] if dep_info else "已退役旧合约，不计入有效发行量与占比")
        elif is_native_ph:
            # Native asset sentinel (e.g. ETH 0xeeee…eeee across L2s): never sum or treat as independent ERC-20 supply
            anomaly = False
            anomaly_kind = ""
            anomaly_reason = ""
            item["onchain_supply"] = None
            item["supply_source"] = item.get("supply_source") or "ERC-7528 原生占位符"
            item["native_placeholder_note"] = "ERC-7528 原生资产占位符（非独立 ERC-20 发行合约，不跨链叠加）"
        elif total_ref > 0 and sup > total_ref * 5.0:
            mult = sup / total_ref
            mult_txt = f"{mult:.1e}" if mult >= 1e5 else f"{mult:,.1f}"
            px_bad = bool(fair_px > 0 and c_px > 0 and (c_px < fair_px * 0.1 or c_px > fair_px * 10.0))
            anomaly = True
            if px_bad:
                anomaly_kind = "infinite_mint_or_legacy"
                anomaly_reason = f"链上总量达全网发行量的 {mult_txt} 倍且 DEX 价严重偏离现价，疑似遭遇增发攻击或为已废弃旧合约"
            else:
                anomaly_kind = "supply_inflated"
                anomaly_reason = f"链上总量达全网发行量的 {mult_txt} 倍，疑似异常增发、旧合约或跨链铸造未核销"
        elif (
            fair_px > 0
            and c_px > 0
            and (c_px < fair_px * 0.05 or c_px > fair_px * 20.0)
            and (_f(item.get("chain_vol_24h")) > 0 or _f(item.get("chain_liquidity")) >= 1000.0)
        ):
            anomaly = True
            anomaly_kind = "dex_price_diverged"
            anomaly_reason = "链上 DEX 价与合约公允价偏离超 20 倍，疑似已废弃旧合约、流动性枯竭或同名异币"

        item["supply_anomaly"] = anomaly
        item["supply_anomaly_kind"] = anomaly_kind
        item["supply_anomaly_reason"] = anomaly_reason
        annotated.append(item)

    valid_chains = [
        x for x in annotated
        if _f(x.get("onchain_supply")) > 0
        and not x.get("supply_anomaly")
        and not x.get("is_native_placeholder")
        and not x.get("deprecated")
    ]
    valid_sum = sum(_f(x.get("onchain_supply")) for x in valid_chains)
    for item in annotated:
        sup = _f(item.get("onchain_supply"))
        if item.get("is_native_placeholder"):
            item["supply_share_pct"] = None
            item["supply_share_basis"] = "native_placeholder"
        elif item.get("deprecated"):
            item["supply_share_pct"] = None
            item["supply_share_basis"] = "deprecated"
        elif item.get("supply_anomaly"):
            item["supply_share_pct"] = None
            item["supply_share_basis"] = "anomalous"
        elif sup <= 0:
            item["supply_share_pct"] = None
            item["supply_share_basis"] = "unknown"
        elif has_native:
            if total_ref > 0 and sup <= total_ref * 1.15:
                item["supply_share_pct"] = round(sup / total_ref * 100.0, 1)
                item["supply_share_basis"] = "vs_total_supply"
            else:
                item["supply_share_pct"] = None
                item["supply_share_basis"] = "contract_only_incomplete"
        elif len(valid_chains) == 1 and total_ref > 0 and sup < total_ref * 0.85:
            item["supply_share_pct"] = round(sup / total_ref * 100.0, 1)
            item["supply_share_basis"] = "vs_total_supply"
        elif valid_sum > 0:
            item["supply_share_pct"] = round(sup / valid_sum * 100.0, 1)
            item["supply_share_basis"] = "known_contracts"
        else:
            item["supply_share_pct"] = None
            item["supply_share_basis"] = "unknown"

    meta["chains"] = annotated
    meta["sum_onchain_supply"] = round(valid_sum, 2) if valid_sum > 0 else 0.0
    meta["has_native_chain"] = has_native
    meta["native_dw_chains"] = native_dw_chains
    meta["has_native_placeholder"] = any(x.get("is_native_placeholder") for x in annotated)
    meta["has_supply_anomaly"] = any(x.get("supply_anomaly") for x in annotated)
    return meta


def _parse_mexc_currency(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ch in item.get("chains") or []:
        wt = str(ch.get("walletType") or "")
        cn = str(ch.get("chainName") or wt or "UNKNOWN")
        net_label = f"{cn} [{wt}]" if (wt and wt.upper() not in cn.upper()) else cn
        dep_m = str(ch.get("depositFinishMaintainTime") or "")
        wd_m = str(ch.get("withdrawFinishMaintainTime") or "")
        dep_n = str(ch.get("depositMaintainNoticeUrl") or "")
        wd_n = str(ch.get("withdrawMaintainNoticeUrl") or "")
        out.append(
            {
                "venue": "mexc",
                "venue_name": "MEXC",
                "network": net_label,
                "contract": "",
                "deposit_open": _parse_bool_flag(ch.get("enableDeposit")),
                "withdraw_open": _parse_bool_flag(ch.get("enableWithdraw")),
                "withdraw_delayed": False,
                "delisted": False,
                "withdraw_fee": "",
                "confirmations": "",
                "deposit_maintain_end": dep_m,
                "withdraw_maintain_end": wd_m,
                "maintain_end": wd_m or dep_m,
                "deposit_notice_url": dep_n,
                "withdraw_notice_url": wd_n,
                "notice_url": wd_n or dep_n,
            }
        )
    return out


def _parse_kucoin_currency(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ch in item.get("chains") or []:
        cname = str(ch.get("chainName") or "UNKNOWN")
        cid = str(ch.get("chainId") or "")
        net_label = f"{cname} ({cid})" if (cid and cid.lower() != cname.lower()) else cname
        out.append(
            {
                "venue": "kucoin",
                "venue_name": "KuCoin",
                "network": net_label,
                "contract": _norm_contract_addr(str(ch.get("contractAddress") or "")),
                "deposit_open": _parse_bool_flag(ch.get("isDepositEnabled")),
                "withdraw_open": _parse_bool_flag(ch.get("isWithdrawEnabled")),
                "withdraw_delayed": False,
                "delisted": False,
                "need_tag": _parse_bool_flag(ch.get("needTag")) if "needTag" in ch else _parse_bool_flag(ch.get("isMemoRequired")),
                "min_deposit": str(ch.get("depositMinSize") or ""),
                "min_withdraw": str(ch.get("withdrawalMinSize") or ""),
                "withdraw_fee": str(ch.get("withdrawalMinFee") or ""),
                "confirmations": str(ch.get("confirms") or ""),
                "maintain_end": "",
                "notice_url": "",
            }
        )
    return out


def _parse_htx_currency(item: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for ch in item.get("chains") or []:
        disp = str(ch.get("displayName") or ch.get("baseChain") or ch.get("chain") or "UNKNOWN")
        dep_s = str(ch.get("depositStatus") or "").lower()
        wd_s = str(ch.get("withdrawStatus") or "").lower()
        dep_open = True if dep_s == "allowed" else (False if dep_s == "prohibited" else None)
        wd_open = True if wd_s == "allowed" else (False if wd_s == "prohibited" else None)
        out.append(
            {
                "venue": "htx",
                "venue_name": "HTX",
                "network": disp,
                "contract": _norm_contract_addr(str(ch.get("contractAddress") or "")),
                "deposit_open": dep_open,
                "withdraw_open": wd_open,
                "withdraw_delayed": False,
                "delisted": False,
                "min_deposit": str(ch.get("minDepositAmt") or ""),
                "min_withdraw": str(ch.get("minWithdrawAmt") or ""),
                "withdraw_fee": str(ch.get("transactFeeWithdraw") or ""),
                "confirmations": str(ch.get("numOfConfirmations") or ""),
                "maintain_end": "",
                "notice_url": "",
            }
        )
    return out


_OKX_PUBLIC_SPOT_CACHE: dict[str, Any] = {"ts": 0.0, "bases": set()}


def _get_okx_public_spot_bases(proxy_url: str | None = None, allow_network: bool = True) -> set[str]:
    """Fetch & cache OKX public SPOT base currencies (100% public, no API key needed) to distinguish perp-only coins."""
    now = time.time()
    cached = _OKX_PUBLIC_SPOT_CACHE.get("bases") or set()
    if cached and (now - float(_OKX_PUBLIC_SPOT_CACHE.get("ts") or 0.0)) < 600.0:
        return cached
    if not allow_network:
        return cached
    eff_proxy = proxy_url if proxy_url is not None else get_settings().crypto_proxy_url
    try:
        with _make_client(eff_proxy, timeout=5.0) as c:
            r = c.get("https://www.okx.com/api/v5/public/instruments?instType=SPOT")
            if r.status_code == 200:
                j = r.json() or {}
                arr = j.get("data") or []
                if isinstance(arr, list) and arr:
                    bases = {
                        normalize_sym(str(it.get("baseCcy") or ""))
                        for it in arr
                        if isinstance(it, dict) and it.get("baseCcy")
                    }
                    bases.discard("")
                    if bases:
                        _OKX_PUBLIC_SPOT_CACHE["bases"] = bases
                        _OKX_PUBLIC_SPOT_CACHE["ts"] = now
                        return bases
    except Exception:
        pass
    return cached


def _okx_dw_credentials() -> tuple[str, str, str] | None:
    """Read optional read-only OKX V5 API credentials strictly from environment variables."""
    key = (os.getenv("OKX_API_KEY") or "").strip()
    secret = (os.getenv("OKX_API_SECRET") or "").strip()
    passphrase = (os.getenv("OKX_API_PASSPHRASE") or "").strip()
    if key and secret and passphrase:
        return key, secret, passphrase
    return None


def _okx_dw_status_flag() -> str:
    key = (os.getenv("OKX_API_KEY") or "").strip()
    secret = (os.getenv("OKX_API_SECRET") or "").strip()
    passphrase = (os.getenv("OKX_API_PASSPHRASE") or "").strip()
    if key and secret and passphrase:
        return "active"
    if key or secret:
        return "missing_passphrase"
    return "unconfigured"


def _okx_signed_headers(method: str, request_path: str) -> dict[str, str] | None:
    creds = _okx_dw_credentials()
    if not creds:
        return None
    import base64
    from datetime import datetime, timezone
    import hashlib
    import hmac

    key, secret, passphrase = creds
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    prehash = f"{ts}{method.upper()}{request_path}"
    sig = base64.b64encode(hmac.new(secret.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).digest()).decode("utf-8")
    return {
        "OK-ACCESS-KEY": key,
        "OK-ACCESS-SIGN": sig,
        "OK-ACCESS-TIMESTAMP": ts,
        "OK-ACCESS-PASSPHRASE": passphrase,
    }


def _parse_okx_currency_rows(items: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Parse OKX /api/v5/asset/currencies rows into unified per-canonical-symbol DW records."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for it in items or []:
        raw_ccy = str(it.get("ccy") or "").strip().upper()
        if not raw_ccy:
            continue
        sym = resolve_dw_asset_key("okx", raw_ccy)
        if not sym:
            continue
        chain_raw = str(it.get("chain") or "").strip()
        prefix = f"{raw_ccy}-"
        net = chain_raw[len(prefix):] if chain_raw.upper().startswith(prefix) else (chain_raw or "UNKNOWN")
        can_dep = it.get("canDep")
        can_wd = it.get("canWd")
        grouped.setdefault(sym, []).append(
            {
                "venue": "okx",
                "venue_name": "OKX",
                "network": net or "UNKNOWN",
                "contract": _norm_contract_addr(str(it.get("ctAddr") or "")),
                "deposit_open": bool(can_dep) if can_dep is not None else None,
                "withdraw_open": bool(can_wd) if can_wd is not None else None,
                "withdraw_delayed": False,
                "delisted": False,
                "min_deposit": str(it.get("minDep") or ""),
                "min_withdraw": str(it.get("minWd") or ""),
                "withdraw_fee": str(it.get("minFee") or ""),
                "confirmations": str(it.get("minDepArrivalConfirm") or ""),
                "maintain_end": "",
                "notice_url": "",
            }
        )
    return grouped


def _bybit_dw_credentials() -> tuple[str, str] | None:
    """Read optional read-only Bybit V5 API credentials strictly from environment variables."""
    get_settings()
    key = (os.getenv("BYBIT_API_KEY") or "").strip()
    secret = (os.getenv("BYBIT_API_SECRET") or "").strip()
    if key and secret:
        return key, secret
    return None


def _bybit_dw_status_flag() -> str:
    get_settings()
    key = (os.getenv("BYBIT_API_KEY") or "").strip()
    secret = (os.getenv("BYBIT_API_SECRET") or "").strip()
    if key and secret:
        return "active"
    if key or secret:
        return "partial"
    return "unconfigured"


def _bybit_signed_headers(query_string: str = "") -> dict[str, str] | None:
    creds = _bybit_dw_credentials()
    if not creds:
        return None
    import hashlib
    import hmac

    key, secret = creds
    ts = str(int(time.time() * 1000))
    recv_win = "5000"
    prehash = f"{ts}{key}{recv_win}{query_string}"
    sig = hmac.new(secret.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).hexdigest()
    return {
        "X-BAPI-API-KEY": key,
        "X-BAPI-SIGN": sig,
        "X-BAPI-TIMESTAMP": ts,
        "X-BAPI-RECV-WINDOW": recv_win,
        "X-BAPI-SIGN-TYPE": "2",
    }


def _parse_bybit_coin_rows(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Parse Bybit /v5/asset/coin/query-info rows into unified per-canonical-symbol DW records."""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for it in rows or []:
        if not isinstance(it, dict):
            continue
        raw_ccy = str(it.get("coin") or "").strip().upper()
        if not raw_ccy:
            continue
        sym = resolve_dw_asset_key("bybit", raw_ccy)
        if not sym:
            continue
        for ch in it.get("chains") or []:
            if not isinstance(ch, dict):
                continue
            net = str(ch.get("chain") or ch.get("chainType") or "UNKNOWN").strip()
            cd = ch.get("chainDeposit")
            cw = ch.get("chainWithdraw")
            dep_open = (str(cd) == "1") if cd not in (None, "") else None
            wd_open = (str(cw) == "1") if cw not in (None, "") else None
            grouped.setdefault(sym, []).append(
                {
                    "venue": "bybit",
                    "venue_name": "Bybit",
                    "network": net or "UNKNOWN",
                    "contract": _norm_contract_addr(str(ch.get("contractAddress") or "")),
                    "deposit_open": dep_open,
                    "withdraw_open": wd_open,
                    "withdraw_delayed": False,
                    "delisted": False,
                    "min_deposit": str(ch.get("depositMin") or ""),
                    "min_withdraw": str(ch.get("withdrawMin") or ""),
                    "withdraw_fee": str(ch.get("withdrawFee") or ""),
                    "confirmations": str(ch.get("confirmation") or ""),
                    "maintain_end": "",
                    "notice_url": "",
                }
            )
    return grouped


def _norm_contract_addr(addr: str) -> str:
    """Normalize EVM contract addresses to lowercase 0x... (fixes HTX missing 0x prefix, N13)."""
    s = str(addr or "").strip()
    if not s:
        return ""
    if re.fullmatch(r"[0-9a-fA-F]{40}", s):
        return "0x" + s.lower()
    if re.fullmatch(r"0[xX][0-9a-fA-F]{40}", s):
        return "0x" + s[2:].lower()
    return s


def _dw_target_syms() -> set[str]:
    """Active perpetual symbols + already tracked symbols (keeps RAM < 5MB inside 550MB ECS cgroup)."""
    syms: set[str] = set()
    try:
        st = get_full_live_state(touch_viewer=False)
        for s in (st.get("perp") or {}).keys():
            if s:
                syms.add(str(s).upper())
    except Exception:
        pass
    with _DW_LOCK:
        _load_dw_state_history_locked()
        for k in _DW_STATE_LOG.keys():
            sym = k.partition("|")[0]
            if sym:
                syms.add(sym)
    return syms


def refresh_dw_bulk_cache(blocking: bool = False) -> None:
    """Refresh published wallet routes from all 6 exchanges (sequential & memory-bounded) and diff transitions."""
    global _DW_BULK_LAST_TS, _DW_BULK_REFRESHING
    with _DW_LOCK:
        if _DW_BULK_REFRESHING:
            return
        _DW_BULK_REFRESHING = True

    def _run() -> None:
        global _DW_BULK_LAST_TS, _DW_BULK_REFRESHING
        global _DW_BINANCE_CHECKED_AT
        try:
            import gc

            target_syms = _dw_target_syms()
            merged: dict[str, dict[str, list[dict[str, Any]]]] = {}
            gate_synth_map: dict[str, str] = {}
            gate_rwa_map: dict[str, set[str]] = {}
            succeeded_venues: set[str] = set()
            bn_spot_ok = False
            proxy_url = get_settings().crypto_proxy_url
            bn_checked = 0.0

            def _want(sym: str) -> bool:
                return bool(sym) and (not target_syms or sym in target_syms)

            # Pull 6 exchanges sequentially & filter immediately to active perp symbols so peak RAM stays <15MB!
            with _make_client(proxy_url, timeout=14.0) as c:
                # 1. Gate
                try:
                    arr = c.get("https://api.gateio.ws/api/v4/spot/currencies").json() or []
                    if isinstance(arr, list) and arr:
                        for it in arr:
                            sym = resolve_dw_asset_key("gate", str(it.get("currency") or ""))
                            if not _want(sym):
                                continue
                            is_synth, rwa_cats, note = _classify_gate_currency(it)
                            if rwa_cats:
                                gate_rwa_map[sym] = rwa_cats
                            if is_synth:
                                gate_synth_map[sym] = note
                                continue
                            parsed = _parse_gate_currency(it)
                            if parsed:
                                merged.setdefault(sym, {})["gate"] = parsed
                        succeeded_venues.add("gate")
                    del arr
                except Exception as exc:
                    logger.warning("Gate bulk DW error: %s", exc)

                # 2. Binance Spot
                try:
                    response = c.get("https://www.binance.com/bapi/capital/v1/public/capital/getNetworkCoinAll")
                    response.raise_for_status()
                    payload = response.json()
                    if payload.get("code") == "000000" and payload.get("data"):
                        for item in payload["data"]:
                            sym = resolve_dw_asset_key("binance", str(item.get("coin") or ""))
                            if not _want(sym):
                                continue
                            parsed = _parse_binance_coin(item)
                            if parsed:
                                merged.setdefault(sym, {})["binance"] = parsed
                        bn_spot_ok = True
                        bn_checked = time.time()
                        succeeded_venues.add("binance")
                    del payload
                    gc.collect()
                except Exception as exc:
                    logger.warning("Binance wallet catalogue unavailable: %s", exc)

                # 3. Bitget
                try:
                    arr = (c.get("https://api.bitget.com/api/v2/spot/public/coins").json() or {}).get("data") or []
                    if isinstance(arr, list) and arr:
                        for it in arr:
                            sym = resolve_dw_asset_key("bitget", str(it.get("coin") or ""))
                            if not _want(sym):
                                continue
                            parsed = _parse_bitget_coin(it)
                            if parsed:
                                merged.setdefault(sym, {})["bitget"] = parsed
                        succeeded_venues.add("bitget")
                    del arr
                except Exception as exc:
                    logger.warning("Bitget bulk DW error: %s", exc)

                # 4. MEXC
                try:
                    arr = (c.get("https://www.mexc.fm/api/platform/common/currency/deposit_withdraw/status").json() or {}).get("data") or []
                    if isinstance(arr, list) and arr:
                        for it in arr:
                            sym = resolve_dw_asset_key("mexc", str(it.get("currency") or ""))
                            if not _want(sym):
                                continue
                            parsed = _parse_mexc_currency(it)
                            if parsed:
                                merged.setdefault(sym, {})["mexc"] = parsed
                        succeeded_venues.add("mexc")
                    del arr
                    gc.collect()
                except Exception as exc:
                    logger.warning("MEXC bulk DW error: %s", exc)

                # 5. KuCoin
                try:
                    arr = (c.get("https://api.kucoin.com/api/v3/currencies").json() or {}).get("data") or []
                    if isinstance(arr, list) and arr:
                        for it in arr:
                            sym = resolve_dw_asset_key("kucoin", str(it.get("currency") or ""))
                            if not _want(sym) or not it.get("chains"):
                                continue
                            parsed = _parse_kucoin_currency(it)
                            if parsed:
                                merged.setdefault(sym, {})["kucoin"] = parsed
                        succeeded_venues.add("kucoin")
                    del arr
                except Exception as exc:
                    logger.warning("KuCoin bulk DW error: %s", exc)

                # 6. HTX
                try:
                    arr = (c.get("https://api.huobi.pro/v2/reference/currencies").json() or {}).get("data") or []
                    if isinstance(arr, list) and arr:
                        for it in arr:
                            sym = resolve_dw_asset_key("htx", str(it.get("currency") or ""))
                            if not _want(sym) or not it.get("chains"):
                                continue
                            parsed = _parse_htx_currency(it)
                            if parsed:
                                merged.setdefault(sym, {})["htx"] = parsed
                        succeeded_venues.add("htx")
                    del arr
                    gc.collect()
                except Exception as exc:
                    logger.warning("HTX bulk DW error: %s", exc)

                # 7. Binance Alpha Wallet (for active perp coins NOT listed in Binance Spot wallet, e.g. EVAA/PIPPIN/RIVER)
                # Only run Alpha supplement if Binance Spot succeeded (or retain previous Spot rows when Spot failed, N13)
                try:
                    ra = c.get("https://www.binance.com/bapi/capital/v1/public/capital/alpha/getNetworkCoinAll")
                    if ra.status_code == 200:
                        apay = ra.json() or {}
                        if apay.get("code") == "000000" and apay.get("data"):
                            from quant_hub.api import live_radar as _lr

                            perp_map = (_lr._FULL_STATE.get("perp") or {})
                            alpha_px_by_id: dict[str, float] = {}
                            alpha_catalog_fresh = False
                            now_cat = time.time()
                            with _ALPHA_QUOTES_LOCK:
                                if _ALPHA_QUOTES_BY_SYM and (now_cat - _ALPHA_QUOTES_TS) <= 120.0:
                                    for clist in _ALPHA_QUOTES_BY_SYM.values():
                                        for cit in clist:
                                            cid_a = str(cit.get("alphaId") or "").strip()
                                            if cid_a:
                                                alpha_px_by_id[cid_a] = _f(cit.get("price"))
                                    alpha_catalog_fresh = bool(alpha_px_by_id)
                            if not alpha_catalog_fresh:
                                try:
                                    rcat = c.get("https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list")
                                    if rcat.status_code == 200:
                                        alpha_px_by_id.clear()
                                        for cit in (rcat.json() or {}).get("data") or []:
                                            if cit.get("offline") or cit.get("offsell"):
                                                continue
                                            cid_a = str(cit.get("alphaId") or "").strip()
                                            if cid_a:
                                                alpha_px_by_id[cid_a] = _f(cit.get("price"))
                                        alpha_catalog_fresh = bool(alpha_px_by_id)
                                    del rcat
                                except Exception:
                                    pass
                            # Snapshot previous Binance spot symbols so Alpha never overwrites Spot routes if Spot failed (N13)
                            with _DW_LOCK:
                                prev_bn_spot_syms = {
                                    s_k for s_k, v_m in _DW_BULK.items()
                                    if any(not r.get("is_alpha") for r in (v_m.get("binance") or []))
                                } if not bn_spot_ok else set()
                            alpha_by_sym: dict[str, list[dict[str, Any]]] = {}
                            for ait in apay["data"]:
                                sym = resolve_dw_asset_key("binance", str(ait.get("symbol") or ""))
                                if not _want(sym) or "binance" in (merged.get(sym) or {}) or sym in prev_bn_spot_syms:
                                    continue
                                aid = str(ait.get("coin") or "").strip()
                                addr_l = _norm_contract_addr(str(ait.get("contractAddress") or "")).lower()
                                apx = alpha_px_by_id.get(aid)
                                known_contracts = {
                                    _norm_contract_addr(str(r.get("contract") or "")).lower()
                                    for v_rows in (merged.get(sym) or {}).values()
                                    for r in v_rows
                                    if r.get("contract")
                                }
                                addr_match = bool(addr_l and addr_l in known_contracts)
                                alpha_offline = False
                                if apx is not None:
                                    pmap_s = perp_map.get(sym) or {}
                                    ppxs = [_f(q.get("last")) for q in pmap_s.values() if _f(q.get("last")) > 0]
                                    ppx = sorted(ppxs)[len(ppxs) // 2] if ppxs else 0.0
                                    if not addr_match and apx > 0 and ppx > 0 and not (0.70 <= (apx / ppx) <= 1.45):
                                        continue
                                elif addr_match:
                                    # Only mark alpha_offline when live Alpha catalog was freshly fetched (N13)
                                    alpha_offline = alpha_catalog_fresh
                                else:
                                    continue
                                parsed_a = _parse_binance_alpha_coin(ait, alpha_offline=alpha_offline)
                                if parsed_a:
                                    alpha_by_sym.setdefault(sym, []).append(parsed_a)
                            for sym, arows in alpha_by_sym.items():
                                best_ch: dict[str, dict[str, Any]] = {}
                                for r_a in arows:
                                    ck = _dw_chain(r_a)
                                    prev = best_ch.get(ck)
                                    score = (2 if r_a.get("deposit_open") else 0) + (2 if r_a.get("withdraw_open") else 0) + (0 if r_a.get("alpha_offline") else 1)
                                    prev_score = ((2 if prev.get("deposit_open") else 0) + (2 if prev.get("withdraw_open") else 0) + (0 if prev.get("alpha_offline") else 1)) if prev else -1
                                    if score > prev_score:
                                        best_ch[ck] = r_a
                                if best_ch:
                                    merged.setdefault(sym, {})["binance"] = list(best_ch.values())
                            del alpha_px_by_id
                        del apay
                    del ra
                    gc.collect()
                except Exception as exc:
                    logger.warning("Binance Alpha DW catalogue unavailable: %s", exc)

                # 8. OKX Currencies (optional read-only V5 API key from env)
                okx_hdrs = _okx_signed_headers("GET", "/api/v5/asset/currencies")
                if okx_hdrs:
                    global _DW_OKX_CHECKED_AT, _DW_OKX_LAST_ERR
                    try:
                        ro = c.get("https://www.okx.com/api/v5/asset/currencies", headers=okx_hdrs, timeout=10.0)
                        opay = ro.json() if ro.content else {}
                        if ro.status_code == 200 and str(opay.get("code") or "") == "0" and isinstance(opay.get("data"), list):
                            parsed_okx = _parse_okx_currency_rows(opay["data"])
                            for sym, orows in parsed_okx.items():
                                if _want(sym) and orows:
                                    merged.setdefault(sym, {})["okx"] = orows
                            succeeded_venues.add("okx")
                            _DW_OKX_CHECKED_AT = time.time()
                            _DW_OKX_LAST_ERR = ""
                        else:
                            err_code = str(opay.get("code") or ro.status_code)
                            err_msg = str(opay.get("msg") or f"HTTP {ro.status_code}")[:120]
                            _DW_OKX_LAST_ERR = f"{err_code}: {err_msg}"
                            logger.warning("OKX bulk DW API error: %s", _DW_OKX_LAST_ERR)
                        del ro, opay
                    except Exception as exc:
                        _DW_OKX_LAST_ERR = type(exc).__name__
                        logger.warning("OKX bulk DW error: %s", exc)
                    gc.collect()
                else:
                    # Even without OKX_API_KEY, keep OKX's 500 public SPOT tickers cached so perp-only coins report not_listed accurately
                    _get_okx_public_spot_bases(proxy_url, allow_network=True)

                # 9. Bybit Currencies (optional read-only V5 API key from env)
                bybit_hdrs = _bybit_signed_headers("")
                if bybit_hdrs:
                    global _DW_BYBIT_CHECKED_AT, _DW_BYBIT_LAST_ERR
                    try:
                        rb = c.get("https://api.bybit.com/v5/asset/coin/query-info", headers=bybit_hdrs, timeout=10.0)
                        bpay = rb.json() if rb.content else {}
                        if rb.status_code == 200 and int(bpay.get("retCode", -1)) == 0:
                            brows = (bpay.get("result") or {}).get("rows") or []
                            parsed_bybit = _parse_bybit_coin_rows(brows)
                            for sym, by_rows in parsed_bybit.items():
                                if _want(sym) and by_rows:
                                    merged.setdefault(sym, {})["bybit"] = by_rows
                            succeeded_venues.add("bybit")
                            _DW_BYBIT_CHECKED_AT = time.time()
                            _DW_BYBIT_LAST_ERR = ""
                        else:
                            err_code = str(bpay.get("retCode", rb.status_code))
                            err_msg = str(bpay.get("retMsg") or f"HTTP {rb.status_code}")[:120]
                            _DW_BYBIT_LAST_ERR = f"{err_code}: {err_msg}"
                            logger.warning("Bybit bulk DW API error: %s", _DW_BYBIT_LAST_ERR)
                        del rb, bpay
                    except Exception as exc:
                        _DW_BYBIT_LAST_ERR = type(exc).__name__
                        logger.warning("Bybit bulk DW error: %s", exc)
                    gc.collect()

            if succeeded_venues or gate_synth_map:
                # Merge per-venue: retain previous routes for any venue that failed this tick (N13)
                with _DW_LOCK:
                    prev_bulk = {s_k: dict(v_m) for s_k, v_m in _DW_BULK.items()}
                    new_bulk: dict[str, dict[str, list[dict[str, Any]]]] = {}
                    all_syms = set(prev_bulk.keys()) | set(merged.keys())
                    for sym in all_syms:
                        v_out: dict[str, list[dict[str, Any]]] = {}
                        old_vmap = prev_bulk.get(sym) or {}
                        new_vmap = merged.get(sym) or {}
                        for ven in ("binance", "okx", "bybit", "gate", "bitget", "mexc", "kucoin", "htx"):
                            if ven in succeeded_venues:
                                if ven in new_vmap:
                                    v_out[ven] = new_vmap[ven]
                            elif ven == "binance" and ven in new_vmap:
                                # Alpha succeeded while Spot failed: preserve Spot rows if present, else use fresh Alpha
                                if ven in old_vmap and any(not r.get("is_alpha") for r in old_vmap[ven]):
                                    v_out[ven] = old_vmap[ven]
                                else:
                                    v_out[ven] = new_vmap[ven]
                            elif ven in old_vmap:
                                v_out[ven] = old_vmap[ven]
                        if v_out:
                            new_bulk[sym] = v_out
                    _DW_BULK.clear()
                    _DW_BULK.update(new_bulk)
                    if "gate" in succeeded_venues:
                        _GATE_SYNTHETIC_SPOTS.clear()
                        _GATE_SYNTHETIC_SPOTS.update(gate_synth_map)
                        _GATE_NON_CRYPTO_SYMS.clear()
                        _GATE_NON_CRYPTO_SYMS.update(gate_rwa_map)
                    _DW_BULK_LAST_TS = time.time()
                    for ok_v in succeeded_venues:
                        _DW_VENUE_CHECKED_AT[ok_v] = _DW_BULK_LAST_TS
                    # Only bump _DW_BINANCE_CHECKED_AT when Binance Spot actually succeeded (N13)
                    if bn_spot_ok and bn_checked > 0:
                        _DW_BINANCE_CHECKED_AT = bn_checked
                # Only record state transitions for freshly fetched venues (never for retained stale venues)
                obs_batch: list[tuple[str, list[dict[str, Any]]]] = [
                    (sym, [row for ven, v_rows in vmap.items() if (ven in succeeded_venues or ven == "binance") for row in v_rows])
                    for sym, vmap in merged.items()
                ]
                flips = _record_dw_observations(obs_batch, populate_rows=False)
                logger.info(
                    "Bulk DW cache refreshed: %d perp coins (ok_venues=%s, tracked=%d routes, flips=%d, Gate synth=%d)",
                    len(new_bulk),
                    ",".join(sorted(succeeded_venues)),
                    len(_DW_STATE_LOG),
                    flips,
                    len(gate_synth_map),
                )
            gc.collect()
        finally:
            with _DW_LOCK:
                _DW_BULK_REFRESHING = False

    if blocking:
        _run()
    else:
        threading.Thread(target=_run, daemon=True, name="dw-bulk-refresh").start()


def ensure_dw_watcher_started(interval_sec: int = 180) -> None:
    """Start a 24x7 background daemon that polls all 6 exchanges' DW status every `interval_sec` seconds."""
    global _DW_WATCHER_STARTED, _DW_WATCHER_INTERVAL_SEC
    with _DW_LOCK:
        if _DW_WATCHER_STARTED:
            return
        _DW_WATCHER_STARTED = True
        _DW_WATCHER_INTERVAL_SEC = max(60, int(interval_sec))

    def _loop() -> None:
        # Wait passively for radar_bg's first scan (never trigger a duplicate cold-boot radar scan!)
        from quant_hub.api import live_radar as _lr

        for _ in range(30):
            if _lr._FULL_STATE.get("ts_utc_ms", 0) > 0 and (_lr._FULL_STATE.get("perp") or {}):
                break
            time.sleep(1.5)
        while True:
            try:
                refresh_dw_bulk_cache(blocking=True)
            except Exception as exc:
                logger.debug("DW watcher tick error: %s", exc)
            time.sleep(_DW_WATCHER_INTERVAL_SEC)

    threading.Thread(target=_loop, daemon=True, name="dw-status-watcher").start()


def get_dw_bulk_snapshot() -> dict[str, dict[str, list[dict[str, Any]]]]:
    """Non-blocking snapshot of the in-memory bulk DW cache (used by collector & history basis filters)."""
    with _DW_LOCK:
        return dict(_DW_BULK)
def ensure_dw_bulk_loaded() -> dict[str, dict[str, list[dict[str, Any]]]]:
    now = time.time()
    if not _DW_BULK:
        refresh_dw_bulk_cache(blocking=False)
    elif (now - _DW_BULK_LAST_TS) > float(_DW_WATCHER_INTERVAL_SEC + 60):
        refresh_dw_bulk_cache(blocking=False)
    with _DW_LOCK:
        return dict(_DW_BULK)


def get_radar_dw_summary(
    syms: list[str] | set[str],
    venues: tuple[str, ...] = ("binance", "okx", "bybit", "bitget", "mexc", "gate", "kucoin", "htx"),
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Build compact per-symbol multi-chain CEX deposit/withdraw summary for Cross-Exchange Radar (zero blocking I/O)."""
    bulk = ensure_dw_bulk_loaded()
    okx_flag = _okx_dw_status_flag()
    bybit_flag = _bybit_dw_status_flag()
    now = time.time()
    primary_5 = ("binance", "okx", "bitget", "mexc", "bybit")
    covered_5: list[str] = []
    covered_all: list[str] = []
    for vid in venues:
        if vid == "bybit" and bybit_flag != "active":
            continue
        if vid == "okx" and okx_flag != "active":
            continue
        if _DW_VENUE_CHECKED_AT.get(vid, 0.0) > 0:
            covered_all.append(vid)
            if vid in primary_5:
                covered_5.append(vid)

    dw_meta = {
        "last_scan_ms": int(_DW_BULK_LAST_TS * 1000) if _DW_BULK_LAST_TS else 0,
        "okx_status": okx_flag,
        "bybit_status": bybit_flag,
        "bybit_error": _DW_BYBIT_LAST_ERR,
        "covered_venues": covered_5,
        "covered_all_venues": covered_all,
        "total_cex": len(primary_5),
    }

    okx_public_spot = _get_okx_public_spot_bases(allow_network=False) if okx_flag != "active" else set()
    summary: dict[str, dict[str, Any]] = {}
    for sym in syms:
        s_map = bulk.get(sym) or {}
        per_v: dict[str, Any] = {}
        sym_chains: set[str] = set()
        partial_blocks: list[str] = []
        for vid in venues:
            if vid == "bybit" and bybit_flag != "active":
                per_v[vid] = {"status": "unconfigured", "anyDep": None, "anyWd": None, "allClosed": False, "isAlphaOnly": False, "chains": []}
                continue
            if vid == "okx" and okx_flag != "active":
                if okx_public_spot and sym not in okx_public_spot:
                    per_v[vid] = {"status": "not_listed", "anyDep": None, "anyWd": None, "allClosed": False, "isAlphaOnly": False, "chains": []}
                else:
                    per_v[vid] = {"status": "unconfigured", "anyDep": None, "anyWd": None, "allClosed": False, "isAlphaOnly": False, "chains": []}
                continue
            v_rows = s_map.get(vid) or []
            if not v_rows:
                checked_ts = _DW_VENUE_CHECKED_AT.get(vid, 0.0)
                st = "not_listed" if (checked_ts > 0 and (now - checked_ts) <= 600) else "unknown"
                per_v[vid] = {"status": st, "anyDep": None, "anyWd": None, "allClosed": False, "isAlphaOnly": False, "chains": []}
                continue
            chains_out = []
            dep_vals: list[bool] = []
            wd_vals: list[bool] = []
            alpha_flags: list[bool] = []
            for r in v_rows:
                ch_canon = _dw_chain(r)
                if ch_canon and ch_canon.upper() not in _DW_IGNORED_NATIVE_CHAINS:
                    sym_chains.add(ch_canon)
                d_ok = r.get("deposit_open")
                w_ok = r.get("withdraw_open")
                is_al = bool(r.get("is_alpha"))
                alpha_flags.append(is_al)
                if d_ok is not None:
                    dep_vals.append(bool(d_ok))
                if w_ok is not None:
                    wd_vals.append(bool(w_ok))
                if vid in primary_5 and (d_ok is False or w_ok is False):
                    tag_act = "停充提" if (d_ok is False and w_ok is False) else ("停提" if w_ok is False else "停充")
                    partial_blocks.append(f"{VENUE_NAMES.get(vid, vid)}({ch_canon}{tag_act})")
                chains_out.append(
                    {
                        "chain": ch_canon,
                        "net": str(r.get("network") or ""),
                        "dep": d_ok,
                        "wd": w_ok,
                        "isAlpha": is_al,
                        "alphaOffline": bool(r.get("alpha_offline")),
                        "contract": str(r.get("contract") or ""),
                        "wdFee": str(r.get("withdraw_fee") or ""),
                    }
                )
            any_dep = any(dep_vals) if dep_vals else None
            any_wd = any(wd_vals) if wd_vals else None
            per_v[vid] = {
                "status": "known",
                "anyDep": any_dep,
                "anyWd": any_wd,
                "allClosed": (any_dep is False and any_wd is False),
                "hasChainClosed": (False in dep_vals) or (False in wd_vals),
                "isAlphaOnly": bool(alpha_flags) and all(alpha_flags),
                "chains": chains_out[:16],
            }
        sorted_chains = sorted(sym_chains)
        per_v["_meta"] = {
            "chains": sorted_chains,
            "multiChain": len(sorted_chains) >= 2,
            "chainCount": len(sorted_chains),
            "partialBlocks": partial_blocks[:6],
        }
        summary[sym] = per_v
    return summary, dw_meta


def match_transfer_routes(
    dw_sym_map: dict[str, Any] | None,
    buy_vid: str,
    sell_vid: str,
) -> dict[str, Any]:
    """Evaluate real transferability from buy_vid (withdraw) to sell_vid (deposit) by common chain + contract."""
    if not isinstance(dw_sym_map, dict):
        return {"status": "unknown", "common_chains": [], "reason": "充提数据加载中"}
    b_info = dw_sym_map.get(buy_vid)
    s_info = dw_sym_map.get(sell_vid)
    if not b_info or not s_info:
        return {"status": "unknown", "common_chains": [], "reason": "所充提未覆盖"}
    if b_info.get("status") == "unconfigured":
        return {"status": "unconfigured", "common_chains": [], "reason": f"{VENUE_NAMES.get(buy_vid, buy_vid)}充提待配Key"}
    if s_info.get("status") == "unconfigured":
        return {"status": "unconfigured", "common_chains": [], "reason": f"{VENUE_NAMES.get(sell_vid, sell_vid)}充提待配Key"}
    if b_info.get("status") == "not_listed":
        return {"status": "blocked", "common_chains": [], "reason": f"{VENUE_NAMES.get(buy_vid, buy_vid)}无现货钱包"}
    if s_info.get("status") == "not_listed":
        return {"status": "blocked", "common_chains": [], "reason": f"{VENUE_NAMES.get(sell_vid, sell_vid)}无现货钱包"}
    if b_info.get("status") != "known" or s_info.get("status") != "known":
        return {"status": "unknown", "common_chains": [], "reason": "充提目录暂缺"}

    b_wd_chains = [c for c in (b_info.get("chains") or []) if c.get("wd") is True]
    s_dep_chains = [c for c in (s_info.get("chains") or []) if c.get("dep") is True]
    if not b_wd_chains and not s_dep_chains:
        return {
            "status": "blocked",
            "common_chains": [],
            "reason": f"{VENUE_NAMES.get(buy_vid, buy_vid)}停提 & {VENUE_NAMES.get(sell_vid, sell_vid)}停充",
        }
    if not b_wd_chains:
        return {"status": "blocked", "common_chains": [], "reason": f"{VENUE_NAMES.get(buy_vid, buy_vid)}全链暂停提币"}
    if not s_dep_chains:
        return {"status": "blocked", "common_chains": [], "reason": f"{VENUE_NAMES.get(sell_vid, sell_vid)}全链暂停充币"}

    common: list[dict[str, str]] = []
    seen_ch: set[str] = set()
    contract_conflict = False
    for bc in b_wd_chains:
        b_ch = str(bc.get("chain") or "").upper()
        b_ct = str(bc.get("contract") or "").lower()
        for sc in s_dep_chains:
            s_ch = str(sc.get("chain") or "").upper()
            s_ct = str(sc.get("contract") or "").lower()
            if not b_ch or b_ch != s_ch:
                continue
            if b_ct and s_ct and b_ct != s_ct:
                contract_conflict = True
                continue
            if b_ch not in seen_ch:
                seen_ch.add(b_ch)
                common.append({"chain": b_ch, "wdFee": str(bc.get("wdFee") or ""), "isAlpha": bool(bc.get("isAlpha") or sc.get("isAlpha"))})

    if common:
        return {"status": "open", "common_chains": common, "reason": ""}
    if contract_conflict:
        return {"status": "blocked", "common_chains": [], "reason": "同链合约地址不一致"}
    b_open_names = "/".join(sorted({str(c.get("chain") or "") for c in b_wd_chains if c.get("chain")}))
    s_open_names = "/".join(sorted({str(c.get("chain") or "") for c in s_dep_chains if c.get("chain")}))
    return {
        "status": "blocked",
        "common_chains": [],
        "reason": f"链不匹配({VENUE_NAMES.get(buy_vid, buy_vid)}可提:{b_open_names} vs {VENUE_NAMES.get(sell_vid, sell_vid)}可充:{s_open_names})",
    }


def _summarize_dw_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    dep_closed: list[str] = []
    wd_closed: list[str] = []
    wd_closed_venues: set[str] = set()
    dep_closed_venues: set[str] = set()
    distinct_venues: set[str] = set()
    all_open_cnt = 0
    for r in rows:
        v = r["venue"]
        distinct_venues.add(v)
        tag = f"{r['venue_name']}({r['network']})"
        if r.get("deposit_open") is False:
            dep_closed.append(tag)
            dep_closed_venues.add(v)
        if r.get("withdraw_open") is False:
            wd_closed.append(tag)
            wd_closed_venues.add(v)
        if r.get("deposit_open") is True and r.get("withdraw_open") is True:
            all_open_cnt += 1

    # Strict multi-exchange signal: NEVER label a single exchange as "多所提现暂停"!
    # Flag severe blockage only when >=2 distinct exchanges block withdrawals/deposits
    # (or >=2 distinct venues have zero bidirectional deposit+withdraw routes left, e.g. EVAA).
    fully_wd_blocked_venues = sorted(v for v in wd_closed_venues if all(
        r.get("withdraw_open") is False for r in rows if r["venue"] == v))
    fully_dep_blocked_venues = sorted(v for v in dep_closed_venues if all(
        r.get("deposit_open") is False for r in rows if r["venue"] == v))
    no_bidir_route = bool(rows) and all(r.get("deposit_open") is False or r.get("withdraw_open") is False for r in rows)
    severe_wd_blocked = (
        len(fully_wd_blocked_venues) >= 2
        or (len(distinct_venues) >= 2 and bool(rows) and len(wd_closed) == len(rows))
        or (len(distinct_venues) >= 2 and no_bidir_route and len(wd_closed_venues) >= 2)
    )
    severe_dep_blocked = (
        len(fully_dep_blocked_venues) >= 2
        or (len(distinct_venues) >= 2 and bool(rows) and len(dep_closed) == len(rows))
    )

    return {
        "total_routes": len(rows),
        "distinct_venues_count": len(distinct_venues),
        "open_both_routes": all_open_cnt,
        "has_closed_deposit": bool(dep_closed),
        "has_closed_withdraw": bool(wd_closed),
        "severe_wd_blocked": severe_wd_blocked,
        "severe_dep_blocked": severe_dep_blocked,
        "fully_wd_blocked_venues": [VENUE_NAMES.get(v, v) for v in fully_wd_blocked_venues],
        "fully_dep_blocked_venues": [VENUE_NAMES.get(v, v) for v in fully_dep_blocked_venues],
        "closed_deposit_list": dep_closed[:8],
        "closed_withdraw_list": wd_closed[:8],
    }


def get_coin_dw_status(sym: str, force: bool = False) -> dict[str, Any]:
    """Live wallet routes, per-direction availability and first observed closure."""
    sym_u = resolve_canonical_sym(sym) or normalize_sym(sym)
    if not sym_u or not is_valid_sym(sym_u):
        raise LookupError(f"Unknown symbol: {sym}")
    st_check = get_full_live_state(touch_viewer=False)
    if st_check.get("perp") and sym_u not in (st_check.get("perp") or {}) and sym_u not in (st_check.get("spot") or {}):
        raise LookupError(f"Unknown symbol: {sym_u}")
    now = time.time()
    cached = _DW_SINGLE_CACHE.get_entry(sym_u)
    if not force and cached and cached[0] >= _DW_BINANCE_CHECKED_AT and (now - cached[0]) < 45.0:
        res_cached = dict(cached[1])
        res_cached["custom_notes"] = get_dw_notes(sym_u)
        return res_cached

    spec = ASSET_IDENTITY_SPECS.get(sym_u)
    raw_ticker = str(spec.get("display_ticker") or sym_u) if spec else sym_u
    bulk = ensure_dw_bulk_loaded()
    bulk_sym_map = bulk.get(sym_u) or {}
    bulk_fresh_window = float(_DW_WATCHER_INTERVAL_SEC + 120)
    rows: list[dict[str, Any]] = []
    venue_errors: dict[str, str] = {}
    notes: dict[str, str] = {}
    proxy_url = get_settings().crypto_proxy_url

    def _can_reuse_bulk(vid: str) -> bool:
        if force:
            return False
        checked_at = _DW_VENUE_CHECKED_AT.get(vid, 0.0)
        return checked_at > 0 and (now - checked_at) <= bulk_fresh_window

    def _f_gate() -> list[dict[str, Any]]:
        if _can_reuse_bulk("gate"):
            cached_g = bulk_sym_map.get("gate")
            if cached_g is not None:
                return [dict(x) for x in cached_g]
            if is_gate_synthetic_spot(sym_u):
                notes["gate"] = get_gate_synthetic_note(sym_u)
            return []
        gate_q = resolve_venue_dw_query_ticker("gate", sym_u, raw_ticker)
        if not gate_q:
            return []
        try:
            with _make_client(proxy_url, timeout=5.5) as c:
                gate_enc = urllib.parse.quote(gate_q, safe="")
                r = c.get(f"https://api.gateio.ws/api/v4/spot/currencies/{gate_enc}")
                if r.status_code == 200:
                    item = r.json()
                    is_synth, rwa_cats, note = _classify_gate_currency(item)
                    if rwa_cats:
                        with _DW_LOCK:
                            _GATE_NON_CRYPTO_SYMS[sym_u] = rwa_cats
                    if is_synth:
                        with _DW_LOCK:
                            _GATE_SYNTHETIC_SPOTS[sym_u] = note
                        notes["gate"] = note
                        return []
                    return _parse_gate_currency(item)
                if r.status_code != 404:
                    cached_g = bulk_sym_map.get("gate")
                    if cached_g is not None:
                        notes["gate"] = f"实时接口 HTTP {r.status_code}，已回退最近全量巡检缓存"
                        return [dict(x) for x in cached_g]
                    venue_errors["gate"] = f"HTTP {r.status_code}"
        except Exception as exc:
            cached_g = bulk_sym_map.get("gate")
            if cached_g is not None:
                notes["gate"] = f"实时接口 {type(exc).__name__}，已回退最近全量巡检缓存"
                return [dict(x) for x in cached_g]
            venue_errors["gate"] = type(exc).__name__
        return []

    def _f_bitget() -> list[dict[str, Any]]:
        if _can_reuse_bulk("bitget"):
            cached_b = bulk_sym_map.get("bitget")
            return [dict(x) for x in cached_b] if cached_b is not None else []
        bg_q = resolve_venue_dw_query_ticker("bitget", sym_u, raw_ticker)
        if not bg_q:
            return []
        try:
            with _make_client(proxy_url, timeout=5.5) as c:
                bg_enc = urllib.parse.quote(bg_q, safe="")
                r = c.get(f"https://api.bitget.com/api/v2/spot/public/coins?coin={bg_enc}")
                if r.status_code == 200:
                    arr = (r.json() or {}).get("data") or []
                    if arr:
                        return _parse_bitget_coin(arr[0])
                else:
                    cached_b = bulk_sym_map.get("bitget")
                    if cached_b is not None:
                        notes["bitget"] = f"实时接口 HTTP {r.status_code}，已回退最近全量巡检缓存"
                        return [dict(x) for x in cached_b]
                    venue_errors["bitget"] = f"HTTP {r.status_code}"
        except Exception as exc:
            cached_b = bulk_sym_map.get("bitget")
            if cached_b is not None:
                notes["bitget"] = f"实时接口 {type(exc).__name__}，已回退最近全量巡检缓存"
                return [dict(x) for x in cached_b]
            venue_errors["bitget"] = type(exc).__name__
        return []

    def _f_kucoin() -> list[dict[str, Any]]:
        if _can_reuse_bulk("kucoin"):
            cached_k = bulk_sym_map.get("kucoin")
            return [dict(x) for x in cached_k] if cached_k is not None else []
        kc_q = resolve_venue_dw_query_ticker("kucoin", sym_u, raw_ticker)
        if not kc_q:
            return []
        try:
            with _make_client(proxy_url, timeout=5.5) as c:
                kc_enc = urllib.parse.quote(kc_q, safe="")
                r = c.get(f"https://api.kucoin.com/api/v3/currencies/{kc_enc}")
                if r.status_code == 200:
                    d = (r.json() or {}).get("data") or {}
                    if d and d.get("chains"):
                        return _parse_kucoin_currency(d)
                elif r.status_code != 404:
                    cached_k = bulk_sym_map.get("kucoin")
                    if cached_k is not None:
                        notes["kucoin"] = f"实时接口 HTTP {r.status_code}，已回退最近全量巡检缓存"
                        return [dict(x) for x in cached_k]
                    venue_errors["kucoin"] = f"HTTP {r.status_code}"
        except Exception as exc:
            cached_k = bulk_sym_map.get("kucoin")
            if cached_k is not None:
                notes["kucoin"] = f"实时接口 {type(exc).__name__}，已回退最近全量巡检缓存"
                return [dict(x) for x in cached_k]
            venue_errors["kucoin"] = type(exc).__name__
        return []

    def _f_mexc() -> list[dict[str, Any]]:
        if not resolve_venue_dw_query_ticker("mexc", sym_u, raw_ticker):
            return []
        if _can_reuse_bulk("mexc") or bulk_sym_map.get("mexc") is not None:
            cached_m = bulk_sym_map.get("mexc")
            return [dict(x) for x in cached_m] if cached_m is not None else []
        # On-demand MEXC fallback if bulk cache is still warming up
        try:
            with _make_client(proxy_url, timeout=8.0) as c:
                arr = (c.get("https://www.mexc.fm/api/platform/common/currency/deposit_withdraw/status").json() or {}).get("data") or []
                for it in arr:
                    if resolve_dw_asset_key("mexc", str(it.get("currency") or "")) == sym_u:
                        return _parse_mexc_currency(it)
        except Exception as exc:
            venue_errors["mexc"] = type(exc).__name__
        return []

    def _f_htx() -> list[dict[str, Any]]:
        if _can_reuse_bulk("htx"):
            cached_h = bulk_sym_map.get("htx")
            return [dict(x) for x in cached_h] if cached_h is not None else []
        htx_q = resolve_venue_dw_query_ticker("htx", sym_u, raw_ticker)
        if not htx_q:
            return []
        try:
            with _make_client(proxy_url, timeout=5.5) as c:
                htx_enc = urllib.parse.quote(htx_q.lower(), safe="")
                r = c.get(f"https://api.huobi.pro/v2/reference/currencies?currency={htx_enc}")
                if r.status_code == 200:
                    arr = (r.json() or {}).get("data") or []
                    if arr:
                        return _parse_htx_currency(arr[0])
        except Exception:
            cached_h = bulk_sym_map.get("htx")
            if cached_h is not None:
                return [dict(x) for x in cached_h]
        return []

    def _f_okx() -> list[dict[str, Any]]:
        okx_st = _okx_dw_status_flag()
        has_okx_perp = bool(((st_check.get("perp") or {}).get(sym_u) or {}).get("okx"))
        okx_ccy = resolve_venue_dw_query_ticker("okx", sym_u, raw_ticker)
        if okx_st != "active":
            okx_sp_bases = _get_okx_public_spot_bases(proxy_url, allow_network=True)
            ccy_u = normalize_sym(okx_ccy) if okx_ccy else ""
            if okx_sp_bases and (sym_u not in okx_sp_bases) and (not ccy_u or ccy_u not in okx_sp_bases):
                notes["okx"] = "OKX 现货未上架（仅永续合约，无现货充提钱包）" if has_okx_perp else "OKX 现货未上架"
                return []
            if okx_st == "missing_passphrase":
                notes["okx"] = "OKX 现货已上架 · 只读 API Key 已写入，补填 OKX_API_PASSPHRASE 后自动启用按链充提状态"
            else:
                notes["okx"] = "OKX 现货已上架 · 按链充提开关需只读 API Key（配置 OKX_API_KEY / SECRET / PASSPHRASE 后自动启用）"
            return []
        cached_o = bulk_sym_map.get("okx")
        if not force and _DW_OKX_CHECKED_AT > 0 and (time.time() - _DW_OKX_CHECKED_AT) <= bulk_fresh_window:
            if cached_o is not None:
                return [dict(x) for x in cached_o]
            notes["okx"] = "OKX 现货未上架（仅永续合约，无现货充提钱包）" if has_okx_perp else "OKX 现货未上架"
            return []
        if not okx_ccy:
            return []
        if not okx_ccy.isascii():
            has_okx_market = bool(
                has_okx_perp
                or ((st_check.get("spot") or {}).get(sym_u) or {}).get("okx")
            )
            if not has_okx_market:
                return [dict(x) for x in cached_o] if cached_o is not None else []
        try:
            okx_enc = urllib.parse.quote(okx_ccy, safe="")
            req_path = f"/api/v5/asset/currencies?ccy={okx_enc}"
            hdrs = _okx_signed_headers("GET", req_path)
            if not hdrs:
                return []
            with _make_client(proxy_url, timeout=5.5) as c:
                r = c.get("https://www.okx.com" + req_path, headers=hdrs)
                j = r.json() if r.content else {}
                if r.status_code == 200 and str(j.get("code") or "") == "0":
                    parsed = _parse_okx_currency_rows(j.get("data") or [])
                    o_out = parsed.get(sym_u, [])
                    if not o_out:
                        notes["okx"] = "OKX 现货未上架（仅永续合约，无现货充提钱包）" if has_okx_perp else "OKX 现货未上架"
                    return o_out
                if cached_o is not None:
                    notes["okx"] = "OKX 实时接口受限，已回退最近巡检缓存"
                    return [dict(x) for x in cached_o]
                venue_errors["okx"] = f"{j.get('code') or r.status_code}: {str(j.get('msg') or '')[:80]}"
        except Exception as exc:
            if cached_o is not None:
                notes["okx"] = f"OKX 实时接口 {type(exc).__name__}，已回退最近巡检缓存"
                return [dict(x) for x in cached_o]
            venue_errors["okx"] = type(exc).__name__
        return []

    def _f_bybit() -> list[dict[str, Any]]:
        by_st = _bybit_dw_status_flag()
        if by_st == "partial":
            notes["bybit"] = "Bybit API Key/Secret 不完整，补全 BYBIT_API_KEY 与 BYBIT_API_SECRET 后自动启用"
            return []
        if by_st != "active":
            notes["bybit"] = "Bybit 充提需只读 API Key（配置环境变量 BYBIT_API_KEY/BYBIT_API_SECRET 后自动启用）"
            return []
        cached_b = bulk_sym_map.get("bybit")
        if not force and _DW_BYBIT_CHECKED_AT > 0 and (time.time() - _DW_BYBIT_CHECKED_AT) <= bulk_fresh_window:
            if cached_b is not None:
                return [dict(x) for x in cached_b]
            return []
        by_ccy = resolve_venue_dw_query_ticker("bybit", sym_u, raw_ticker)
        if not by_ccy:
            return []
        if not by_ccy.isascii():
            has_bybit_market = bool(
                ((st_check.get("perp") or {}).get(sym_u) or {}).get("bybit")
                or ((st_check.get("spot") or {}).get(sym_u) or {}).get("bybit")
            )
            if not has_bybit_market:
                return [dict(x) for x in cached_b] if cached_b is not None else []
        try:
            by_enc = urllib.parse.quote(by_ccy, safe="")
            qs = f"coin={by_enc}"
            hdrs = _bybit_signed_headers(qs)
            if not hdrs:
                return []
            with _make_client(proxy_url, timeout=5.5) as c:
                r = c.get(f"https://api.bybit.com/v5/asset/coin/query-info?{qs}", headers=hdrs)
                j = r.json() if r.content else {}
                if r.status_code == 200 and int(j.get("retCode", -1)) == 0:
                    parsed = _parse_bybit_coin_rows((j.get("result") or {}).get("rows") or [])
                    return parsed.get(sym_u, [])
                if cached_b is not None:
                    notes["bybit"] = "Bybit 实时接口受限，已回退最近巡检缓存"
                    return [dict(x) for x in cached_b]
                venue_errors["bybit"] = f"{j.get('retCode', r.status_code)}: {str(j.get('retMsg') or '')[:80]}"
        except Exception as exc:
            if cached_b is not None:
                notes["bybit"] = f"Bybit 实时接口 {type(exc).__name__}，已回退最近巡检缓存"
                return [dict(x) for x in cached_b]
            venue_errors["bybit"] = type(exc).__name__
        return []

    with ThreadPoolExecutor(max_workers=7) as pool:
        futs = [pool.submit(fn) for fn in (_f_gate, _f_bitget, _f_kucoin, _f_mexc, _f_htx, _f_okx, _f_bybit)]
        for fut in as_completed(futs):
            try:
                rows.extend(fut.result() or [])
            except Exception:
                pass

    binance_routes = bulk_sym_map.get("binance", [])
    if time.time() - _DW_BINANCE_CHECKED_AT <= 360:
        rows.extend(dict(route) for route in binance_routes)
        if not binance_routes:
            notes["binance"] = "币安现货及 Alpha 钱包目录未列此币"
        elif all(r.get("is_alpha") for r in binance_routes):
            has_off = any(r.get("alpha_offline") for r in binance_routes)
            notes["binance"] = "币安现货未上架 · 已接入 Alpha 钱包充提开关" + ("（Alpha 交易已下架）" if has_off else "（仅支持链上钱包，勿充入现货地址）")
    else:
        notes["binance"] = "未取得币安钱包目录"
    if "gate" not in notes and is_gate_synthetic_spot(sym_u):
        notes["gate"] = get_gate_synthetic_note(sym_u)
    route_venues = {str(r.get("venue") or "").lower() for r in rows}
    perp_map = (st_check.get("perp") or {}).get(sym_u) or {}
    spot_map = (st_check.get("spot") or {}).get(sym_u) or {}
    _dw_venue_labels = {
        "binance": "币安",
        "okx": "OKX",
        "bybit": "Bybit",
        "gate": "Gate",
        "bitget": "Bitget",
        "mexc": "MEXC",
        "kucoin": "KuCoin",
        "htx": "HTX",
    }
    for vid in ("binance", "okx", "bybit", "gate", "bitget", "mexc", "kucoin"):
        if vid in route_venues or vid in notes or vid in venue_errors:
            continue
        v_label = _dw_venue_labels.get(vid, vid.capitalize())
        if spot_map.get(vid):
            notes[vid] = f"{v_label} 现货已上架 · 暂未取得按链充提记录"
        elif perp_map.get(vid):
            notes[vid] = f"{v_label} 现货未上架（仅永续合约，无现货充提钱包）"
        else:
            notes[vid] = f"{v_label} 现货未上架（无充提记录）"
    for row in rows:
        row["chain"] = _dw_chain(row)
    venue_order = {"binance": 0, "okx": 1, "bybit": 2, "gate": 3, "bitget": 4, "mexc": 5, "kucoin": 6, "htx": 7}
    rows.sort(key=lambda x: (venue_order.get(x["venue"], 9), x["network"]))
    _update_dw_closed_timestamps(sym_u, rows)

    res = {
        "sym": sym_u,
        "fetched_at_ms": int(now * 1000),
        "watcher": {
            "interval_sec": _DW_WATCHER_INTERVAL_SEC,
            "baseline_ms": _DW_WATCHER_BASELINE_MS,
            "last_scan_ms": int(_DW_BULK_LAST_TS * 1000) if _DW_BULK_LAST_TS else 0,
            "tracked_routes": len(_DW_STATE_LOG),
            "okx_status": _okx_dw_status_flag(),
            "okx_error": _DW_OKX_LAST_ERR,
            "bybit_status": _bybit_dw_status_flag(),
            "bybit_error": _DW_BYBIT_LAST_ERR,
        },
        "summary": _summarize_dw_rows(rows),
        "routes": rows,
        "venue_notes": notes,
        "custom_notes": get_dw_notes(sym_u),
        "errors": venue_errors,
    }
    _DW_SINGLE_CACHE.set(sym_u, res, ttl=45.0, ts=now)
    return res


# ---------------------------------------------------------------------------
# Per-Exchange Perpetual Index Price Constituents & Funding Interval Enrichment
# ---------------------------------------------------------------------------

def get_coin_index_constituents(sym: str, perp_map: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Fetch exact index price constituents & weights across Binance, OKX, Gate, KuCoin, Bybit, Bitget."""
    sym_u = normalize_sym(sym)
    now = time.time()
    cached = _INDEX_CONST_CACHE.get_entry(sym_u)
    if cached and (now - cached[0]) < 120.0:
        return cached[1]
    prev_out = dict(cached[1]) if cached and isinstance(cached[1], dict) else {}

    s = get_settings()
    out: dict[str, dict[str, Any]] = {}
    now_ms = int(now * 1000)

    def _reuse_prev_on_err(vid: str, entry: dict[str, Any], err_msg: str) -> dict[str, Any]:
        old = prev_out.get(vid)
        if old and old.get("constituents"):
            reused = dict(old)
            reused["note"] = f"{err_msg}（已保留上次成功成分快照）"
            return reused
        entry["note"] = err_msg
        return entry

    def _get_with_retry(c: httpx.Client, url: str) -> httpx.Response:
        try:
            return c.get(url)
        except httpx.TimeoutException:
            return c.get(url)

    def _fetch_bn() -> None:
        q = perp_map.get("binance")
        if not q:
            return
        code = str(q.get("code") or f"{sym_u}USDT")
        entry: dict[str, Any] = {
            "venue": "binance",
            "name": "Binance",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://fapi.binance.com/fapi/v1/constituents?symbol={code}")
                if r.status_code == 200:
                    j = r.json() or {}
                    for it in j.get("constituents") or []:
                        entry["constituents"].append(
                            {
                                "exchange": str(it.get("exchange") or ""),
                                "symbol": str(it.get("symbol") or ""),
                                "price": _f(it.get("price")),
                                "weight_pct": round(_f(it.get("weight")) * 100.0, 2),
                            }
                        )
                else:
                    entry = _reuse_prev_on_err("binance", entry, f"HTTP {r.status_code}（需合规代理节点）")
        except Exception as exc:
            entry = _reuse_prev_on_err("binance", entry, f"查询失败: {type(exc).__name__}")
        out["binance"] = entry

    def _fetch_okx() -> None:
        q = perp_map.get("okx")
        if not q:
            return
        entry: dict[str, Any] = {
            "venue": "okx",
            "name": "OKX",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://www.okx.com/api/v5/market/index-components?index={sym_u}-USDT")
                if r.status_code == 200:
                    data = (r.json() or {}).get("data") or {}
                    if _f(data.get("last")) > 0:
                        entry["index_price"] = _f(data.get("last"))
                    for it in data.get("components") or []:
                        entry["constituents"].append(
                            {
                                "exchange": str(it.get("exch") or ""),
                                "symbol": str(it.get("symbol") or ""),
                                "price": _f(it.get("symPx") or it.get("cnvPx")),
                                "weight_pct": round(_f(it.get("wgt")) * 100.0, 2),
                            }
                        )
        except Exception as exc:
            entry = _reuse_prev_on_err("okx", entry, f"查询失败: {type(exc).__name__}")
        out["okx"] = entry

    def _fetch_gate() -> None:
        q = perp_map.get("gate")
        if not q:
            return
        code = str(q.get("code") or f"{sym_u}_USDT")
        entry: dict[str, Any] = {
            "venue": "gate",
            "name": "Gate",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://api.gateio.ws/api/v4/futures/usdt/index_constituents/{code}")
                if r.status_code == 200:
                    j = r.json() or {}
                    for it in j.get("constituents") or []:
                        syms = it.get("symbols") or []
                        entry["constituents"].append(
                            {
                                "exchange": str(it.get("exchange") or ""),
                                "symbol": str(syms[0]) if syms else code,
                                "price": _f(it.get("price")),
                                "weight_pct": round(_f(it.get("weight")) * 100.0, 2),
                            }
                        )
        except Exception as exc:
            entry = _reuse_prev_on_err("gate", entry, f"查询失败: {type(exc).__name__}")
        out["gate"] = entry

    def _fetch_kucoin() -> None:
        q = perp_map.get("kucoin")
        if not q:
            return
        idx_sym = str(q.get("indexSymbol") or f".K{sym_u}USDT")
        entry: dict[str, Any] = {
            "venue": "kucoin",
            "name": "KuCoin",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://api-futures.kucoin.com/api/v1/index/query?symbol={idx_sym}&maxCount=1")
                if r.status_code == 200:
                    dlist = ((r.json() or {}).get("data") or {}).get("dataList") or []
                    if dlist:
                        d0 = dlist[0]
                        if _f(d0.get("value")) > 0:
                            entry["index_price"] = _f(d0.get("value"))
                        for it in d0.get("decomposionList") or []:
                            entry["constituents"].append(
                                {
                                    "exchange": str(it.get("exchangeName") or it.get("exchange") or ""),
                                    "symbol": f"{sym_u}/USDT",
                                    "price": _f(it.get("price")),
                                    "weight_pct": round(_f(it.get("weight")) * 100.0, 2),
                                }
                            )
        except Exception as exc:
            entry = _reuse_prev_on_err("kucoin", entry, f"查询失败: {type(exc).__name__}")
        out["kucoin"] = entry

    def _fetch_bybit() -> None:
        q = perp_map.get("bybit")
        if not q:
            return
        code = str(q.get("code") or f"{sym_u}USDT")
        entry: dict[str, Any] = {
            "venue": "bybit",
            "name": "Bybit",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://api.bybit.com/v5/market/index-price-components?indexName={code}")
                if r.status_code == 200:
                    res_d = (r.json() or {}).get("result") or {}
                    if _f(res_d.get("lastPrice")) > 0:
                        entry["index_price"] = _f(res_d.get("lastPrice"))
                    if _f(res_d.get("updateTime")) > 0:
                        entry["fetched_at_ms"] = int(_f(res_d.get("updateTime")))
                    for it in res_d.get("components") or []:
                        entry["constituents"].append(
                            {
                                "exchange": str(it.get("exchange") or ""),
                                "symbol": str(it.get("spotPair") or it.get("symbol") or code),
                                "price": _f(it.get("equivalentPrice") or it.get("price")),
                                "weight_pct": round(_f(it.get("weight")) * 100.0, 2),
                            }
                        )
                    if not entry["constituents"]:
                        entry["note"] = "Bybit 指数成分接口未返回明细"
                else:
                    entry = _reuse_prev_on_err("bybit", entry, f"HTTP {r.status_code}")
        except Exception as exc:
            entry = _reuse_prev_on_err("bybit", entry, f"查询失败: {type(exc).__name__}")
        out["bybit"] = entry

    def _fetch_bitget() -> None:
        q = perp_map.get("bitget")
        if not q:
            return
        code = str(q.get("code") or f"{sym_u}USDT")
        entry: dict[str, Any] = {
            "venue": "bitget",
            "name": "Bitget",
            "index_price": _f(q.get("indexPx")),
            "mark_price": _f(q.get("markPx")),
            "fetched_at_ms": now_ms,
            "constituents": [],
            "note": "",
        }
        try:
            with _make_client(s.crypto_proxy_url, timeout=5.5) as c:
                r = _get_with_retry(c, f"https://api.bitget.com/api/v3/market/index-components?symbol={code}")
                if r.status_code == 200:
                    j = r.json() or {}
                    if _f(j.get("requestTime")) > 0:
                        entry["fetched_at_ms"] = int(_f(j.get("requestTime")))
                    data = j.get("data") or {}
                    comps = data.get("componentList") or data.get("components") or []
                    for it in comps:
                        entry["constituents"].append(
                            {
                                "exchange": str(it.get("exchange") or ""),
                                "symbol": str(it.get("spotPair") or it.get("symbol") or code),
                                "price": _f(it.get("equivalentPrice") or it.get("price")),
                                "weight_pct": round(_f(it.get("weight")) * 100.0, 2),
                            }
                        )
                    if not entry["constituents"]:
                        entry["note"] = "Bitget 指数成分接口未返回明细"
                else:
                    entry = _reuse_prev_on_err("bitget", entry, f"HTTP {r.status_code}")
        except Exception as exc:
            entry = _reuse_prev_on_err("bitget", entry, f"查询失败: {type(exc).__name__}")
        out["bitget"] = entry

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(fn) for fn in (_fetch_bn, _fetch_okx, _fetch_gate, _fetch_kucoin, _fetch_bybit, _fetch_bitget)]
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception:
                pass

    # Add summary index/mark status for venues without public weights REST (MEXC / Hyperliquid)
    for vid, note_txt in (
        ("mexc", "MEXC 公开 REST 未返回具体权重，取多家头部交易所现货/合约中位数"),
        ("hyperliquid", "Hyperliquid 使用 Validator 加权 Oracle 预言机价（Binance/OKX/Bybit 等中位数）"),
    ):
        if vid in perp_map and vid not in out:
            q = perp_map[vid]
            out[vid] = {
                "venue": vid,
                "name": VENUE_NAMES.get(vid, vid),
                "index_price": _f(q.get("indexPx")),
                "mark_price": _f(q.get("markPx")),
                "fetched_at_ms": now_ms,
                "constituents": [],
                "note": note_txt,
            }

    _INDEX_CONST_CACHE.set(sym_u, out, ttl=900.0, ts=now)
    return out


def _enrich_single_coin_funding(sym: str, perp_map: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Fetch exact real-time funding interval & next settlement timestamp for Bitget/OKX/Gate/MEXC."""
    sym_u = normalize_sym(sym)
    now = time.time()
    cached = _FUNDING_ENRICH_CACHE.get_entry(sym_u)
    if cached and (now - cached[0]) < 45.0:
        return cached[1]

    s = get_settings()
    info: dict[str, dict[str, Any]] = {}

    def _bg() -> None:
        if "bitget" not in perp_map:
            return
        code = str(perp_map["bitget"]["code"])
        try:
            with _make_client(s.crypto_proxy_url, timeout=4.0) as c:
                j = (c.get(f"https://api.bitget.com/api/v2/mix/market/current-fund-rate?symbol={code}&productType=USDT-FUTURES").json() or {}).get("data") or []
                if j:
                    info["bitget"] = {
                        "fundingPct": round(_f(j[0].get("fundingRate")) * 100.0, 4),
                        "fundingIntervalH": _f(j[0].get("fundingRateInterval"), 8.0),
                        "nextFundingMs": int(_f(j[0].get("nextUpdate"))),
                    }
        except Exception:
            pass

    def _okx() -> None:
        if "okx" not in perp_map:
            return
        code = str(perp_map["okx"]["code"])
        try:
            with _make_client(s.crypto_proxy_url, timeout=4.0) as c:
                j = (c.get(f"https://www.okx.com/api/v5/public/funding-rate?instId={code}").json() or {}).get("data") or []
                if j:
                    ft = int(_f(j[0].get("fundingTime")))
                    nft = int(_f(j[0].get("nextFundingTime")))
                    int_h = round((nft - ft) / 3_600_000.0, 2) if (nft > ft > 0) else 8.0
                    info["okx"] = {
                        "fundingPct": round(_f(j[0].get("fundingRate")) * 100.0, 4),
                        "fundingIntervalH": int_h,
                        "nextFundingMs": ft,
                    }
        except Exception:
            pass

    def _gate() -> None:
        if "gate" not in perp_map:
            return
        code = str(perp_map["gate"]["code"])
        try:
            with _make_client(s.crypto_proxy_url, timeout=4.0) as c:
                j = c.get(f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{code}").json() or {}
                if j.get("name"):
                    fint = _f(j.get("funding_interval"), 28800.0)
                    info["gate"] = {
                        "fundingPct": round(_f(j.get("funding_rate")) * 100.0, 4),
                        "fundingIntervalH": round(fint / 3600.0, 2) if fint > 0 else 8.0,
                        "nextFundingMs": int(_f(j.get("funding_next_apply")) * 1000),
                    }
        except Exception:
            pass

    def _mexc() -> None:
        if "mexc" not in perp_map:
            return
        code = str(perp_map["mexc"]["code"])
        for dom in ("https://contract.mexc.fm", "https://contract.mexc.com"):
            try:
                with _make_client(s.crypto_proxy_url, timeout=4.0) as c:
                    j = (c.get(f"{dom}/api/v1/contract/funding_rate/{code}").json() or {}).get("data") or {}
                    if j:
                        info["mexc"] = {
                            "fundingPct": round(_f(j.get("fundingRate")) * 100.0, 4),
                            "fundingIntervalH": _f(j.get("collectCycle"), 8.0),
                            "nextFundingMs": int(_f(j.get("nextSettleTime"))),
                        }
                        break
            except Exception:
                continue

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fn) for fn in (_bg, _okx, _gate, _mexc)]
        for fut in as_completed(futs):
            try:
                fut.result()
            except Exception:
                pass

    for vid_f, fdict in info.items():
        if vid_f in perp_map and perp_map[vid_f].get("code"):
            update_cached_funding_interval(
                vid_f,
                str(perp_map[vid_f]["code"]),
                fdict.get("fundingIntervalH"),
                int(fdict.get("nextFundingMs") or 0),
            )

    _FUNDING_ENRICH_CACHE.set(sym_u, info, ttl=45.0, ts=now)
    return info


# ---------------------------------------------------------------------------
# Effective Circulating Supply Helper (applies user chain exclusions / overrides)
# ---------------------------------------------------------------------------

def _resolve_effective_supply(
    sym: str,
    sup_row: dict[str, Any],
    override: dict[str, Any] | None,
    chain_meta: dict[str, Any] | None = None,
) -> tuple[float, str]:
    ov = override or {}
    # 1. Explicit custom circulating supply ALWAYS wins (including EVAA)
    if _f(ov.get("custom_circ_supply")) > 0:
        note = ov.get("note") or "手工修正有效流通"
        return _f(ov["custom_circ_supply"]), f"自定义({note})"

    # Gather available source figures from detail chain_meta and bulk sup_row
    pref = str(ov.get("prefer_source") or "auto")
    issuer_c = _f((chain_meta or {}).get("issuer_circ_supply"))
    cmc_c = _f((chain_meta or {}).get("cmc_circ_supply")) or _f(sup_row.get("circ_cmc")) or _f(sup_row.get("self_circ"))
    cg_c = _f((chain_meta or {}).get("cg_circ_supply"))
    bn_c = _f((chain_meta or {}).get("binance_circ_supply")) or _f(sup_row.get("circ_binance"))
    tot_c = (
        _f((chain_meta or {}).get("total_supply"))
        or _f((chain_meta or {}).get("max_supply"))
        or _f(sup_row.get("total"))
        or _f(sup_row.get("max"))
    )

    excl = set(ov.get("excluded_chains") or [])

    # 2026-12-08: Default EVAA to CMC/Binance (~17.85M) circulating caliber with an explicit note
    # (multi-chain bridge inventory & unclassified major holders exist; CG/total supply differ).
    if sym == "EVAA" and pref == "auto" and not excl:
        evaa_c = cmc_c or bn_c or issuer_c
        if evaa_c > 0:
            return evaa_c, "CMC/Binance(跨链库存未核查)"
        return 0.0, "无数据（跨链实际流通未核实）"

    adopted_c = _f(ov.get("adopted_circ_supply"))
    if pref == "issuer":
        # Overview may not have EVAA detail chain_meta warm yet; CMC/Binance Alpha/persisted adopted value mirror issuer (~17.85M)
        if issuer_c > 0:
            base_c, src_lbl = issuer_c, "项目方自报"
        elif cmc_c > 0:
            base_c, src_lbl = cmc_c, "项目方/CMC"
        elif bn_c > 0:
            base_c, src_lbl = bn_c, "项目方/Binance"
        elif adopted_c > 0:
            base_c, src_lbl = adopted_c, "项目方自报"
        else:
            return 0.0, "无数据"
    elif pref == "total" and (tot_c > 0 or adopted_c > 0):
        base_c, src_lbl = (tot_c if tot_c > 0 else adopted_c), "总发行上限"
    elif pref == "coingecko" and (cg_c > 0 or adopted_c > 0):
        base_c, src_lbl = (cg_c if cg_c > 0 else adopted_c), "CoinGecko"
    elif pref == "binance" and (bn_c > 0 or adopted_c > 0):
        base_c, src_lbl = (bn_c if bn_c > 0 else adopted_c), "Binance"
    elif pref == "cmc" and (cmc_c > 0 or adopted_c > 0):
        base_c, src_lbl = (cmc_c if cmc_c > 0 else adopted_c), "CMC"
    elif pref == "auto" and issuer_c > 0:
        base_c, src_lbl = issuer_c, "项目方自报"
    else:
        if cmc_c > 0:
            base_c, src_lbl = cmc_c, "CMC"
        elif cg_c > 0:
            base_c, src_lbl = cg_c, "CoinGecko"
        elif bn_c > 0:
            base_c, src_lbl = bn_c, "Binance"
        elif _f(sup_row.get("self_circ")) > 0:
            base_c, src_lbl = _f(sup_row["self_circ"]), "CMC 项目自报"
        elif tot_c > 0 and pref == "total":
            base_c, src_lbl = tot_c, "总发行上限"
        else:
            return 0.0, "无数据"

    # 2. Apply excluded chains ratio if chain_meta has on-chain supply shares
    if excl and chain_meta:
        chains = chain_meta.get("chains") or []
        excl_pct = sum(_f(c.get("supply_share_pct")) for c in chains if c.get("chain_id") in excl)
        if 0 < excl_pct < 99.5:
            kept_ratio = (100.0 - excl_pct) / 100.0
            eff = base_c * kept_ratio
            excl_names = ",".join(sorted(excl)).upper()
            return eff, f"{src_lbl}(按链上发行占比估算，剔除{excl_names} -{excl_pct:.0f}%)"

    return base_c, src_lbl


def _build_supply_ref_ratios(
    sym: str,
    tot_oi_coin: float,
    sup_row: dict[str, Any],
    chain_meta: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Return deduplicated reference OI/Supply ratios across public sources & total supply."""
    if tot_oi_coin <= 0:
        return []
    cm = chain_meta or {}
    issuer_c = _f(cm.get("issuer_circ_supply"))
    cmc_c = _f(cm.get("cmc_circ_supply")) or _f(sup_row.get("circ_cmc")) or _f(sup_row.get("self_circ"))
    bn_c = _f(cm.get("binance_circ_supply")) or _f(sup_row.get("circ_binance"))
    cg_c = _f(cm.get("cg_circ_supply"))
    tot_c = _f(cm.get("total_supply")) or _f(cm.get("max_supply")) or _f(sup_row.get("total")) or _f(sup_row.get("max"))
    bn_lbl = "Alpha" if cm.get("binance_source") == "binance_alpha" else "Binance"

    candidates: list[tuple[str, str, float]] = []
    if issuer_c > 0:
        candidates.append(("issuer", "项目方", issuer_c))
    if cmc_c > 0:
        candidates.append(("cmc", "CMC", cmc_c))
    if bn_c > 0:
        candidates.append(("binance", bn_lbl, bn_c))
    if tot_c > 0:
        candidates.append(("total", "总发行", tot_c))
    if cg_c > 0:
        candidates.append(("coingecko", "CG", cg_c))

    out: list[dict[str, Any]] = []
    for src, lbl, val in candidates:
        merged = False
        for prev in out:
            if abs(val - prev["circ"]) / max(prev["circ"], 1.0) <= 0.005 and src != "total" and prev["source"] != "total":
                if lbl not in prev["label"]:
                    prev["label"] = f"{prev['label']}/{lbl}"
                merged = True
                break
        if not merged:
            out.append(
                {
                    "source": src,
                    "label": lbl,
                    "circ": round(val, 2),
                    "oi_to_circ_pct": round(tot_oi_coin / val * 100.0, 2),
                }
            )
    return out


# ---------------------------------------------------------------------------
# Unified Perp-Spot / Cross-Perp Basis Engine (shared by Overview, Detail & Alerts, P0-3/P0-4/P1-5)
# ---------------------------------------------------------------------------

def _weighted_median(pairs: list[tuple[float, float]]) -> float:
    """Volume-weighted median of (value, weight) pairs; robust to single-venue outliers (M1)."""
    clean = [(float(v), max(float(w), 1e-9)) for v, w in pairs if v is not None and math.isfinite(float(v)) and float(v) > 0]
    if not clean:
        return 0.0
    if len(clean) == 1:
        return clean[0][0]
    clean.sort(key=lambda x: x[0])
    total_w = sum(w for _, w in clean)
    half_w = total_w * 0.5
    acc = 0.0
    for v, w in clean:
        acc += w
        if acc >= half_w:
            return v
    return clean[-1][0]


def _classify_spot_dw(
    venue: str,
    dw_venues_map: dict[str, list[dict[str, Any]]] | None,
) -> tuple[bool, str]:
    """Return (is_dw_closed, chinese_reason) for a spot venue based on DW routes (M1).

    A venue with at least one bidirectional (deposit_open=True & withdraw_open=True) route is transferable (False, '').
    Venues not covered by the 7-venue DW monitor (e.g. Bybit/Coinbase) or with no route records default to transferable.
    """
    rlist = (dw_venues_map or {}).get(str(venue or "").lower()) or []
    if not rlist:
        return False, ""
    if any(r.get("deposit_open") is True and r.get("withdraw_open") is True for r in rlist):
        return False, ""
    all_dep_closed = all(r.get("deposit_open") is False for r in rlist)
    all_wd_closed = all(r.get("withdraw_open") is False for r in rlist)
    if all_dep_closed and all_wd_closed:
        return True, "充提全关"
    if all_dep_closed:
        return True, "充值关闭"
    if all_wd_closed:
        return True, "提现关闭"
    return True, "充提受限"


def compute_basis_metrics(
    perp_legs: list[dict[str, Any]],
    spot_legs: list[dict[str, Any]],
    is_stock_rwa: bool = False,
    dw_venues_map: dict[str, list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """M1 Unified Basis Engine split into 3 explicit views:
    1. Primary Transferable Basis: volume-weighted perp consensus vs volume-weighted transferable (D+W open) spot consensus
    2. Same-Venue Basis: each venue's own perp vs its own spot
    3. Island Spots: spot venues with closed deposit/withdraw deviating >=5% from consensus (never counted as extreme basis!).
    """
    valid_pxs = [float(p["last"]) for p in perp_legs if float(p.get("last") or 0) > 0]
    perp_med = sorted(valid_pxs)[len(valid_pxs) // 2] if valid_pxs else 0.0

    # Eligible perp legs: sane price band + live tradable quote quality
    elig_perps = [
        p for p in perp_legs
        if float(p.get("last") or 0) > 0
        and str(p.get("quote_quality") or "ok") == "ok"
        and (perp_med <= 0 or 0.25 <= (float(p["last"]) / perp_med) <= 4.0)
    ]

    def _spot_ok(s: dict[str, Any], min_vol: float) -> bool:
        sp = float(s.get("last") or 0)
        sv = float(s.get("vol_24h_usd") or 0)
        if sp <= 0 or sv < min_vol:
            return False
        if s.get("price_mismatch") or s.get("synthetic_closed_spot"):
            return False
        if str(s.get("quote_quality") or "ok") != "ok":
            return False
        if perp_med > 0:
            ratio = sp / perp_med
            if not (0.04 <= ratio <= 25.0):
                return False
            if sv < 200_000 and not (0.30 <= ratio <= 3.00):
                return False
        return True

    elig_spots = [s for s in spot_legs if _spot_ok(s, 15_000.0)]
    if not elig_spots:
        elig_spots = [s for s in spot_legs if _spot_ok(s, 5_000.0)]

    # M1: Partition eligible spots into Transferable (at least 1 D+W open route or unmonitored) vs Closed-DW Island candidates
    transferable_spots: list[dict[str, Any]] = []
    closed_dw_spots: list[tuple[dict[str, Any], str]] = []
    for s in elig_spots:
        is_closed, dw_rsn = _classify_spot_dw(str(s.get("venue") or ""), dw_venues_map)
        if is_closed:
            closed_dw_spots.append((s, dw_rsn))
        else:
            transferable_spots.append(s)

    perp_consensus = _weighted_median(
        [(float(p["last"]), max(float(p.get("vol_24h_usd") or 0), 1.0)) for p in elig_perps]
    )
    spot_consensus = _weighted_median(
        [(float(s["last"]), max(float(s.get("vol_24h_usd") or 0), 1.0)) for s in transferable_spots]
    )
    ref_spot_min = min((float(s["last"]) for s in transferable_spots), default=0.0)
    ref_spot_avg = (sum(float(s["last"]) for s in transferable_spots) / len(transferable_spots)) if transferable_spots else 0.0

    # 2. Same-Venue Basis (per exchange's own perp vs its own spot)
    perp_by_v = {str(p.get("venue") or ""): p for p in elig_perps}
    spot_by_v = {str(s.get("venue") or ""): s for s in elig_spots}
    same_venue_basis_list: list[dict[str, Any]] = []
    for vid, p_leg in perp_by_v.items():
        s_leg = spot_by_v.get(vid)
        if not s_leg:
            continue
        sp_v = float(s_leg["last"])
        pp_v = float(p_leg["last"])
        if sp_v <= 0 or pp_v <= 0:
            continue
        is_cl, dw_r = _classify_spot_dw(vid, dw_venues_map)
        sv_bps = round((pp_v - sp_v) / sp_v * 10000.0, 1)
        same_venue_basis_list.append(
            {
                "venue": vid,
                "name": p_leg.get("name") or VENUE_NAMES.get(vid, vid),
                "bps": sv_bps,
                "perp_price": pp_v,
                "spot_price": sp_v,
                "dw_closed": is_cl,
                "dw_reason": dw_r,
            }
        )
    same_venue_basis_list.sort(key=lambda x: -abs(float(x["bps"])))
    transferable_sv = [x for x in same_venue_basis_list if not x["dw_closed"]]
    same_venue_basis = transferable_sv[0] if transferable_sv else (same_venue_basis_list[0] if same_venue_basis_list else None)

    # 3. Island Spots (closed D/W spot deviating >=5% from transferable consensus or perp consensus)
    island_ref_px = spot_consensus if spot_consensus > 0 else perp_consensus
    island_spots: list[dict[str, Any]] = []
    if island_ref_px > 0:
        for s_leg, dw_rsn in closed_dw_spots:
            sp_i = float(s_leg["last"])
            dev_pct = round((sp_i - island_ref_px) / island_ref_px * 100.0, 1)
            if abs(dev_pct) >= 5.0:
                island_spots.append(
                    {
                        "venue": str(s_leg.get("venue") or ""),
                        "name": str(s_leg.get("name") or ""),
                        "spot_price": sp_i,
                        "ref_price": island_ref_px,
                        "dev_pct": dev_pct,
                        "dev_bps": round(dev_pct * 100.0, 1),
                        "dw_reason": dw_rsn,
                        "label": f"{s_leg.get('name')}现货孤岛{dev_pct:+.1f}%（{dw_rsn}）",
                    }
                )
    island_spots.sort(key=lambda x: -abs(float(x["dev_pct"])))

    # Cross-perp spread (for perp-only / all-stranded fallback)
    cross_perp_bps: float | None = None
    cross_perp_leg: dict[str, Any] | None = None
    if len(elig_perps) >= 2:
        hi_p = max(elig_perps, key=lambda x: float(x["last"]))
        lo_p = min(elig_perps, key=lambda x: float(x["last"]))
        if float(lo_p["last"]) > 0:
            cp_bps = round((float(hi_p["last"]) - float(lo_p["last"])) / float(lo_p["last"]) * 10000.0, 1)
            cross_perp_bps = cp_bps
            cross_perp_leg = {
                "bps": cp_bps,
                "perp_venue": hi_p["venue"],
                "perp_name": hi_p["name"],
                "perp_price": float(hi_p["last"]),
                "perp_ts_ms": hi_p.get("quote_time_ms"),
                "perp_funding_pct": hi_p.get("funding_pct"),
                "perp_funding_interval_h": hi_p.get("funding_interval_h"),
                "ref_venue": lo_p["venue"],
                "ref_name": lo_p["name"],
                "ref_price": float(lo_p["last"]),
                "ref_ts_ms": lo_p.get("quote_time_ms"),
                "ref_type": "perp",
                "desc": f"{hi_p['name']} vs {lo_p['name']}合约",
            }

    pos_basis: dict[str, Any] | None = None
    neg_basis: dict[str, Any] | None = None
    basis_trigger: dict[str, Any] | None = None
    max_basis_bps: float | None = None
    basis_desc = ""
    basis_mode = "none"
    basis_reference_only = False

    if transferable_spots and elig_perps and perp_consensus > 0 and spot_consensus > 0:
        basis_mode = "perp_vs_spot"
        primary_bps = round((perp_consensus - spot_consensus) / spot_consensus * 10000.0, 1)
        basis_reference_only = len(transferable_spots) < 2
        dom_perp = max(elig_perps, key=lambda x: float(x.get("vol_24h_usd") or 0))
        dom_spot = max(transferable_spots, key=lambda x: float(x.get("vol_24h_usd") or 0))
        hi_p = max(elig_perps, key=lambda x: float(x["last"]))
        lo_p = min(elig_perps, key=lambda x: float(x["last"]))
        lo_s = min(transferable_spots, key=lambda x: float(x["last"]))
        hi_s = max(transferable_spots, key=lambda x: float(x["last"]))

        pos_bps = round((float(hi_p["last"]) - float(lo_s["last"])) / float(lo_s["last"]) * 10000.0, 1)
        neg_bps = round((float(lo_p["last"]) - float(hi_s["last"])) / float(hi_s["last"]) * 10000.0, 1)

        pos_basis = {
            "bps": pos_bps,
            "perp_venue": hi_p["venue"],
            "perp_name": hi_p["name"],
            "perp_price": float(hi_p["last"]),
            "perp_ts_ms": hi_p.get("quote_time_ms"),
            "perp_funding_pct": hi_p.get("funding_pct"),
            "perp_funding_interval_h": hi_p.get("funding_interval_h"),
            "ref_venue": lo_s["venue"],
            "ref_name": lo_s["name"],
            "ref_price": float(lo_s["last"]),
            "ref_ts_ms": lo_s.get("quote_time_ms"),
            "ref_type": "spot",
            "desc": f"{hi_p['name']}合约 vs {lo_s['name']}可流通现货",
        }
        neg_basis = {
            "bps": neg_bps,
            "perp_venue": lo_p["venue"],
            "perp_name": lo_p["name"],
            "perp_price": float(lo_p["last"]),
            "perp_ts_ms": lo_p.get("quote_time_ms"),
            "perp_funding_pct": lo_p.get("funding_pct"),
            "perp_funding_interval_h": lo_p.get("funding_interval_h"),
            "ref_venue": hi_s["venue"],
            "ref_name": hi_s["name"],
            "ref_price": float(hi_s["last"]),
            "ref_ts_ms": hi_s.get("quote_time_ms"),
            "ref_type": "spot",
            "desc": f"{lo_p['name']}合约 vs {hi_s['name']}可流通现货",
        }
        # Volume-weighted perp funding consensus for pos_premium_pos_funding
        f_num, f_den = 0.0, 0.0
        for p_l in elig_perps:
            fp_l = p_l.get("funding_pct")
            if fp_l is not None:
                w_l = max(float(p_l.get("vol_24h_usd") or 0), 1.0)
                f_num += float(fp_l) * w_l
                f_den += w_l
        cons_fp = (f_num / f_den) if f_den > 0 else dom_perp.get("funding_pct")
        ref_suffix = "（参考）" if basis_reference_only else ""
        basis_desc = f"合约共识 vs {len(transferable_spots)}所可流通现货{ref_suffix}"
        max_basis_bps = primary_bps
        basis_trigger = {
            "bps": primary_bps,
            "perp_venue": dom_perp["venue"],
            "perp_name": f"{len(elig_perps)}所合约共识",
            "perp_price": perp_consensus,
            "perp_ts_ms": dom_perp.get("quote_time_ms"),
            "perp_funding_pct": round(cons_fp, 4) if cons_fp is not None else None,
            "perp_funding_interval_h": dom_perp.get("funding_interval_h"),
            "ref_venue": dom_spot["venue"],
            "ref_name": f"{len(transferable_spots)}所可流通现货",
            "ref_price": spot_consensus,
            "ref_ts_ms": dom_spot.get("quote_time_ms"),
            "ref_type": "spot",
            "desc": basis_desc,
            "is_reference": basis_reference_only,
        }
    elif cross_perp_leg is not None:
        basis_mode = "cross_perp"
        basis_reference_only = True
        basis_desc = cross_perp_leg["desc"] + (" · 现货均停充提（参考）" if island_spots else "（无双开现货·参考）")
        pos_basis = {**cross_perp_leg, "desc": basis_desc, "is_reference": True}
        basis_trigger = pos_basis
        max_basis_bps = cross_perp_leg["bps"]
    elif island_spots:
        basis_mode = "island_only"
        max_basis_bps = None
        basis_reference_only = True
        basis_desc = island_spots[0]["label"]
    else:
        basis_mode = "none"
        max_basis_bps = None
        basis_desc = ""

    trig_fp = (basis_trigger or {}).get("perp_funding_pct")
    pos_prem_pos_fund = bool(
        basis_mode == "perp_vs_spot"
        and not basis_reference_only
        and max_basis_bps is not None
        and float(max_basis_bps) > 0
        and trig_fp is not None
        and float(trig_fp) > 0
    )

    return {
        "basis_mode": basis_mode,
        "max_basis_bps": max_basis_bps,
        "basis_desc": basis_desc,
        "basis_reference_only": basis_reference_only,
        "pos_basis": pos_basis,
        "neg_basis": neg_basis,
        "basis_trigger": basis_trigger,
        "cross_perp_bps": cross_perp_bps,
        "perp_consensus_price": perp_consensus,
        "ref_spot_consensus": spot_consensus,
        "ref_spot_min": ref_spot_min,
        "ref_spot_avg": ref_spot_avg,
        "transferable_spot_count": len(transferable_spots),
        "same_venue_basis": same_venue_basis,
        "same_venue_basis_list": same_venue_basis_list,
        "island_spots": island_spots,
        "pos_premium_pos_funding": pos_prem_pos_fund,
        "eligible_perp_count": len(elig_perps),
        "eligible_spot_count": len(elig_spots),
    }


# ---------------------------------------------------------------------------
# Mother Overview Page Data Synthesis
# ---------------------------------------------------------------------------

_OVERVIEW_SORT_KEYS = {
    "anomaly_score", "sym", "fair_price", "oi_to_circ_pct", "total_oi_usd",
    "market_cap_usd", "max_basis_bps", "max_funding_pct", "oi_chg_1h_pct",
}


def get_oi_overview(
    filter_mode: str = "all",
    q: str = "",
    min_oi_usd: float = 0.0,
    limit: int = 250,
    offset: int = 0,
    sort_by: str = "anomaly_score",
    sort_dir: str = "desc",
    bypass_cache: bool = False,
    touch_viewer: bool = True,
) -> dict[str, Any]:
    """Build the full-market OI/Circulating Ratio & Anomaly overview table with server-side sorting & pagination (2.5s cached)."""
    eff_sort_by = sort_by if sort_by in _OVERVIEW_SORT_KEYS else "anomaly_score"
    eff_sort_dir = "asc" if str(sort_dir).lower() in ("asc", "ascending") else "desc"
    eff_offset = max(0, int(offset))
    eff_limit = max(1, min(800, int(limit)))
    kw_raw_key = (q or "").strip().lower()[:64]
    ov_ckey = (str(filter_mode), kw_raw_key, round(float(min_oi_usd), 2), eff_limit, eff_offset, eff_sort_by, eff_sort_dir)
    if not bypass_cache:
        cached_ov = _OVERVIEW_RESP_CACHE.peek(ov_ckey)
        if cached_ov is not None:
            if touch_viewer:
                get_full_live_state(touch_viewer=True)
            return cached_ov

    state = get_full_live_state(touch_viewer=touch_viewer)
    sup_map = ensure_supply_loaded()
    dw_bulk = ensure_dw_bulk_loaded()
    overrides = get_supply_overrides()
    hf_list = get_high_freq_syms()
    hf_set = set(hf_list)
    oi_changes = get_recent_oi_changes()
    cfg = load_alert_config()
    ocfg = cfg.get("oi_anomaly") or {}
    oi_warn_pct = _f(ocfg.get("oi_ratio_warn_pct"), 50.0) or 50.0
    oi_crit_pct = _f(ocfg.get("oi_ratio_crit_pct"), 80.0) or 80.0
    basis_warn_bps = _f(ocfg.get("basis_warn_bps"), 500.0) or 500.0
    drop_warn_pct = _f(ocfg.get("oi_drop_1h_warn_pct"), 12.0) or 12.0

    all_perp = state.get("perp") or {}
    all_spot = state.get("spot") or {}
    canon_aliases = state.get("canon_aliases") or {}
    state_ts_ms = int(state.get("ts_utc_ms") or int(time.time() * 1000))
    kw_raw = (q or "").strip().lower()
    kw = normalize_sym(q)
    kw_canon = resolve_canonical_sym(kw) if kw else ""

    rows: list[dict[str, Any]] = []
    cnt_over_50 = 0
    cnt_over_80 = 0
    cnt_extreme_basis = 0
    cnt_oi_drop = 0
    cnt_dw_blocked = 0

    for sym, pmap in all_perp.items():
        if not sym or sym in ALL_STABLES:
            continue
        aliases_for_sym = canon_aliases.get(sym) or []
        spec = ASSET_IDENTITY_SPECS.get(sym) or {}
        display_ticker = str(spec.get("display_ticker") or sym)
        friendly_nm = str(spec.get("friendly_name") or TRADFI_FRIENDLY_NAMES.get(sym) or "")
        if kw_raw:
            matched = (
                (kw and (kw in sym or kw in display_ticker or (kw_canon and kw_canon == sym)))
                or (kw and any(kw in a for a in aliases_for_sym))
                or (kw and any(kw in str(qv.get("code") or "").upper() for qv in pmap.values()))
                or (friendly_nm and kw_raw in friendly_nm.lower())
                or (kw_raw in sym.lower())
            )
            if not matched:
                continue

        smap = all_spot.get(sym) or {}
        tot_oi_usd = 0.0
        tot_oi_coin = 0.0
        tot_vol_usd = 0.0
        vwap_num, vwap_den = 0.0, 0.0
        chg_vals: list[float] = []
        perp_legs: list[dict[str, Any]] = []
        fundings: list[tuple[float, str, float]] = []
        fundings_24h: list[float] = []
        venue_oi_list: list[dict[str, Any]] = []
        venue_oi_map: dict[str, float] = {}

        clean_pmap, excluded_perps = filter_consistent_perp_venues(pmap, OI_VENUES)
        oi_missing_venues: list[str] = []
        oi_stale_venues: list[str] = []
        oi_valid_venues: list[str] = []
        oi_expected_venues: list[str] = []
        funding_unknown_interval_venues: list[str] = []
        for vid in OI_VENUES:
            qv = clean_pmap.get(vid)
            if not qv:
                continue
            px = _f(qv.get("last"))
            if px <= 0:
                continue
            oi_expected_venues.append(vid)
            vol = _f(qv.get("vol24hU"))
            mark_p = _f(qv.get("markPx")) or px
            oi_st = str(qv.get("oiStatus") or "ok").strip().lower()
            oi_last_c = _f(qv.get("oiLastValidCoin"))
            if oi_st == "stale" and oi_last_c > 0.0:
                # M5: Include expired polling venue via last_valid_coin * current_mark_px and flag row as '≈ 含过期'
                oi_c = oi_last_c
                oi_u = oi_c * mark_p
                oi_stale_venues.append(vid)
            elif oi_st in ("stale", "missing"):
                oi_u = 0.0
                oi_c = 0.0
                oi_missing_venues.append(vid)
            else:
                oi_u = _f(qv.get("oiU"))
                oi_c = _f(qv.get("oiCoin"))
                if oi_c <= 0 and oi_u > 0:
                    oi_c = oi_u / mark_p
                if oi_u <= 0 and oi_c > 0:
                    oi_u = oi_c * mark_p
                oi_valid_venues.append(vid)
            tot_oi_usd += oi_u
            tot_oi_coin += oi_c
            tot_vol_usd += vol
            w = max(vol, 1.0)
            vwap_num += px * w
            vwap_den += w
            chg_vals.append(_f(qv.get("chgPct")))
            fp_raw = qv.get("fundingPct")
            fi_raw = qv.get("fundingIntervalH")
            fp = _f(fp_raw) if fp_raw is not None else None
            fi = _f(fi_raw) if fi_raw is not None else 0.0
            q_qual = str(qv.get("quoteQuality") or "ok")
            q_ts = qv.get("sourceTradeMs") or qv.get("fetchedAtMs") or qv.get("quoteTimeMs") or state_ts_ms
            perp_legs.append(
                {
                    "venue": vid,
                    "name": VENUE_NAMES.get(vid, vid),
                    "last": px,
                    "vol_24h_usd": vol,
                    "funding_pct": fp,
                    "funding_interval_h": fi or None,
                    "quote_quality": q_qual,
                    "quote_time_ms": q_ts,
                }
            )
            if fp is not None:
                fundings.append((fp, vid, fi))
                if fi > 0:
                    fundings_24h.append(round(fp * 24.0 / fi, 3))
                else:
                    funding_unknown_interval_venues.append(vid)
            if oi_u > 0:
                venue_oi_map[vid] = oi_u
                venue_oi_list.append(
                    {
                        "id": vid,
                        "name": VENUE_NAMES.get(vid, vid),
                        "oi_usd": round(oi_u, 2),
                        "oi_coin": round(oi_c, 2),
                        "oi_status": oi_st,
                        "oi_coin_estimated": bool(qv.get("oiCoinEstimated")) or oi_st == "stale" or (_f(qv.get("oiCoin")) <= 0 and oi_c > 0),
                        "last": px,
                        "funding_pct": fp,
                        "funding_interval_h": fi or None,
                        "quote_quality": q_qual,
                    }
                )

        oi_has_stale = bool(oi_stale_venues)
        oi_partial_missing = bool(oi_missing_venues)

        if vwap_den <= 0:
            continue
        if tot_oi_usd < min_oi_usd and sym not in hf_set:
            if not (oi_partial_missing and min_oi_usd <= 0 and tot_vol_usd >= 10_000):
                continue
        if tot_oi_usd <= 0 and not oi_missing_venues and sym not in hf_set:
            continue

        fair_px = vwap_num / vwap_den
        implied_px = (tot_oi_usd / tot_oi_coin) if (tot_oi_coin > 0 and tot_oi_usd > 0) else fair_px
        chg_24h = round(sum(chg_vals) / len(chg_vals), 2) if chg_vals else 0.0

        venue_oi_list.sort(key=lambda x: x["oi_usd"], reverse=True)
        for v_it in venue_oi_list:
            v_it["share_pct"] = round(v_it["oi_usd"] / tot_oi_usd * 100.0, 1) if tot_oi_usd > 0 else 0.0

        # Resolve supply, identity conflict & stock/Pre-IPO classification BEFORE spot-basis & DW evaluation
        dw_venues_map = dw_bulk.get(sym) or {}
        active_vset = set(clean_pmap.keys()) | set(smap.keys())
        sup_row, had_collision = _match_supply_candidate(sym, fair_px, sup_map, dw_venues_map=dw_venues_map, active_venues=active_vset)
        identity_conflict = _detect_dw_identity_conflict(dw_venues_map, smap)
        if identity_conflict:
            had_collision = True
        is_stock_rwa = is_non_crypto_rwa(sym, sup_row)

        # Build unified spot legs (same exact rules as detail, P0-3/P1-5)
        gate_is_synth = is_gate_synthetic_spot(sym)
        spot_legs: list[dict[str, Any]] = []
        for sv, sq in smap.items():
            sp = _f(sq.get("last"))
            if sp <= 0:
                continue
            spot_legs.append(
                {
                    "venue": sv,
                    "name": VENUE_NAMES.get(sv, sv),
                    "last": sp,
                    "vol_24h_usd": _f(sq.get("vol24hU")),
                    "quote_quality": str(sq.get("quoteQuality") or "ok"),
                    "quote_time_ms": sq.get("sourceTradeMs") or sq.get("fetchedAtMs") or state_ts_ms,
                    "price_mismatch": bool(fair_px > 0 and not (0.04 <= (sp / fair_px) <= 25.0)),
                    "synthetic_closed_spot": bool(
                        (sv == "gate" and gate_is_synth)
                        or (is_stock_rwa and sym not in TRANSFERABLE_RWA_TOKENS and not dw_venues_map.get(sv))
                    ),
                }
            )
        _quarantine_mismatched_spots(fair_px, spot_legs, dw_venues_map)

        # M1: Pass dw_venues_map so closed-D/W island spots are separated from transferable primary basis
        basis_res = compute_basis_metrics(perp_legs, spot_legs, is_stock_rwa=is_stock_rwa, dw_venues_map=dw_venues_map)
        max_basis_bps = basis_res["max_basis_bps"]
        basis_mode = basis_res["basis_mode"]
        basis_desc = basis_res["basis_desc"]
        basis_ref_only = bool(basis_res.get("basis_reference_only"))
        pos_basis = basis_res["pos_basis"]
        neg_basis = basis_res["neg_basis"]
        basis_trigger = basis_res["basis_trigger"]
        cross_perp_bps = basis_res["cross_perp_bps"]
        same_venue_basis = basis_res.get("same_venue_basis")
        island_spots = basis_res.get("island_spots") or []
        pos_prem_pos_fund = bool(
            basis_res["pos_premium_pos_funding"]
            and not basis_ref_only
            and max_basis_bps is not None
            and float(max_basis_bps) >= basis_warn_bps
        )

        min_f = min((x[0] for x in fundings), default=None)
        max_f = max((x[0] for x in fundings), default=None)
        min_f_24h = min(fundings_24h) if fundings_24h else None
        max_f_24h = max(fundings_24h) if fundings_24h else None
        funding_has_unknown_interval = bool(funding_unknown_interval_venues)
        # Native 1h-funding DEXes (Hyperliquid, dYdX) do not signal anomalous CEX settlement acceleration (N18)
        min_int_h = min((x[2] for x in fundings if x[2] > 0 and x[1] not in ("hyperliquid", "dydx")), default=0.0)

        cached_cm = _DETAIL_META_CACHE.peek(sym)
        # M8: Exempt PAXG/XAUT (TRANSFERABLE_RWA_TOKENS) from stock/Pre-IPO supply hiding!
        if is_stock_rwa and sym not in TRANSFERABLE_RWA_TOKENS and sym not in overrides:
            eff_circ, circ_src = 0.0, "股票 / Pre-IPO 类（无链上流通量）"
        elif had_collision and sym not in overrides:
            eff_circ, circ_src = 0.0, ("同名待核实（已隔离跨所流通率）" if identity_conflict else "项目身份待核实")
        else:
            eff_circ, circ_src = _resolve_effective_supply(sym, sup_row, overrides.get(sym), cached_cm)
        mcap_usd = eff_circ * fair_px if eff_circ > 0 else 0.0
        oi_to_circ_pct: float | None = None
        oi_to_circ_partial_pct: float | None = None
        if eff_circ > 0 and tot_oi_coin > 0:
            raw_ratio = round(tot_oi_coin / eff_circ * 100.0, 2)
            if oi_partial_missing:
                # M5: Never compute official OI/Circ or severity on a partial total missing expected venues!
                oi_to_circ_partial_pct = raw_ratio
            else:
                oi_to_circ_pct = raw_ratio
        supply_ref_ratios = (
            _build_supply_ref_ratios(sym, tot_oi_coin, sup_row, cached_cm)
            if (oi_to_circ_pct is None and not oi_partial_missing and (not is_stock_rwa or sym in TRANSFERABLE_RWA_TOKENS) and not had_collision)
            else []
        )

        chgs = oi_changes.get(sym) or {}
        oi_chg_15m = chgs.get("oi_chg_15m_pct")
        oi_chg_1h = chgs.get("oi_chg_1h_pct")
        oi_chg_4h = chgs.get("oi_chg_4h_pct")

        def _enrich_chg_meta(meta_obj: dict[str, Any] | None) -> dict[str, Any] | None:
            if not isinstance(meta_obj, dict):
                return None
            m_copy = dict(meta_obj)
            maj = m_copy.get("excluded_major_venues") or []
            m_copy["excluded_major_names"] = [VENUE_NAMES.get(v, v) for v in maj]
            excl = m_copy.get("excluded_venues") or []
            m_copy["excluded_names"] = [VENUE_NAMES.get(v, v) for v in excl]
            return m_copy

        oi_chg_15m_meta = _enrich_chg_meta(chgs.get("oi_chg_15m_meta"))
        oi_chg_1h_meta = _enrich_chg_meta(chgs.get("oi_chg_1h_meta"))
        oi_chg_4h_meta = _enrich_chg_meta(chgs.get("oi_chg_4h_meta"))

        # Anomaly tagging & scoring (verifiable metric labels, M1/M5 guarded)
        tags: list[str] = []
        severity = "normal"
        if oi_partial_missing:
            tags.append(f"缺{len(oi_missing_venues)}所OI")
        elif oi_to_circ_pct is not None and oi_to_circ_pct >= oi_crit_pct:
            cnt_over_80 += 1
            cnt_over_50 += 1
            tags.append(f"OI/流通≥{oi_crit_pct:.0f}%")
            severity = "critical"
        elif oi_to_circ_pct is not None and oi_to_circ_pct >= oi_warn_pct:
            cnt_over_50 += 1
            tags.append(f"OI/流通≥{oi_warn_pct:.0f}%")
            severity = "warn"

        if max_basis_bps is not None and abs(max_basis_bps) >= basis_warn_bps and not basis_ref_only:
            cnt_extreme_basis += 1
            if pos_prem_pos_fund:
                tags.append("正溢价+正费率")
            elif basis_mode == "cross_perp":
                tags.append(f"跨所价差{max_basis_bps/100:+.1f}%")
            elif max_basis_bps >= 0:
                tags.append(f"期现溢价{max_basis_bps/100:+.1f}%")
            else:
                tags.append(f"期现折价{max_basis_bps/100:+.1f}%")
            if abs(max_basis_bps) >= basis_warn_bps * 3:
                severity = "critical"
            elif severity == "normal":
                severity = "warn"

        # M1: Stranded island spot (closed D/W deviating >=5%) gets its own transparent badge, max severity 'watch', NOT extreme basis!
        if island_spots:
            top_isl = island_spots[0]
            tags.append(f"{top_isl['name']}现货孤岛{top_isl['dev_pct']:+.0f}%({top_isl['dw_reason']})")
            if severity == "normal":
                severity = "watch"

        if oi_chg_1h is not None and oi_chg_1h <= -drop_warn_pct:
            cnt_oi_drop += 1
            tags.append(f"1h掉仓{oi_chg_1h:.1f}%")
            if severity != "critical":
                severity = "warn"

        if abs(chg_24h) >= 20.0:
            tags.append(f"剧烈波动{chg_24h:+.0f}%")
            if severity == "normal" and tot_vol_usd >= 20_000_000:
                severity = "watch"

        if 0 < min_int_h <= 2.0:
            tags.append(f"{min_int_h:g}h高频结算")

        # Bulk Deposit/Withdraw status summary — skip non-transferable stock/Pre-IPO RWA & unverified collisions (keep PAXG/XAUT!)
        dw_flat: list[dict[str, Any]] = []
        if (is_stock_rwa and sym not in TRANSFERABLE_RWA_TOKENS) or identity_conflict:
            dw_sum = _summarize_dw_rows([])
            dw_blocked = False
        else:
            dw_flat = [r_dw for v_list in dw_venues_map.values() for r_dw in v_list]
            dw_sum = _summarize_dw_rows(dw_flat)
            dw_blocked = dw_sum["severe_wd_blocked"] or dw_sum["severe_dep_blocked"]
            if dw_sum["severe_wd_blocked"]:
                cnt_dw_blocked += 1
                tags.append("多所提现暂停")
                if severity == "normal" and max_basis_bps is not None and not basis_ref_only and abs(max_basis_bps) >= 200:
                    severity = "warn"
            elif dw_sum["severe_dep_blocked"]:
                cnt_dw_blocked += 1
                tags.append("多所充值暂停")

        ov_chains_map: dict[str, str] = {}
        if not ((is_stock_rwa and sym not in TRANSFERABLE_RWA_TOKENS) or identity_conflict):
            for r_dw in dw_flat:
                ch_c = _dw_chain(r_dw)
                if ch_c and ch_c.upper() not in _DW_IGNORED_NATIVE_CHAINS:
                    ov_chains_map.setdefault(ch_c.upper(), ch_c)
            sup_plats = sup_row.get("platforms")
            if isinstance(sup_plats, dict):
                for pk in sup_plats.keys():
                    ch_p = _CHAIN_ID_TO_DW_CANON.get(str(pk or "").lower().strip())
                    if ch_p and ch_p.upper() not in _DW_IGNORED_NATIVE_CHAINS:
                        ov_chains_map.setdefault(ch_p.upper(), ch_p)
        ov_chains = sorted(ov_chains_map.values())

        is_hf = sym in hf_set
        is_anomaly = bool(tags) or is_hf

        # Filter mode check
        if filter_mode == "anomaly" and not is_anomaly:
            continue
        elif filter_mode == "ratio50" and not (oi_to_circ_pct is not None and oi_to_circ_pct >= oi_warn_pct):
            continue
        elif filter_mode == "ratio80" and not (oi_to_circ_pct is not None and oi_to_circ_pct >= oi_crit_pct):
            continue
        elif filter_mode == "highfreq" and not is_hf:
            continue
        elif filter_mode == "oi_drop" and not (oi_chg_1h is not None and oi_chg_1h <= -drop_warn_pct):
            continue
        elif filter_mode == "dw_blocked" and not dw_blocked:
            continue
        elif filter_mode == "volatile" and not (abs(chg_24h) >= 15.0 or (max_basis_bps is not None and not basis_ref_only and abs(max_basis_bps) >= 250.0)):
            continue

        # Anomaly priority score: High-Freq & Critical OI/Circ ratio rise to top naturally
        basis_abs_for_score = abs(max_basis_bps) if (max_basis_bps is not None and not basis_ref_only) else 0.0
        score = (
            (10_000.0 if is_hf else 0.0)
            + (5_000.0 if severity == "critical" else (2_000.0 if severity == "warn" else (400.0 if severity == "watch" else 0.0)))
            + min((oi_to_circ_pct or 0.0) * 15.0, 5000.0)
            + min(basis_abs_for_score * 0.5, 2500.0)
            + min(abs(chg_24h) * 8.0, 800.0)
            + math.log10(max(tot_oi_usd, 1.0)) * 20.0
        )

        rows.append(
            {
                "sym": sym,
                "display_ticker": display_ticker,
                "name": str(friendly_nm or sup_row.get("name") or sym),
                "merged_aliases": aliases_for_sym,
                "chains": ov_chains,
                "chain_count": len(ov_chains),
                "is_multi_chain": len(ov_chains) >= 2,
                "is_stock_rwa": is_stock_rwa,
                "is_transferable_rwa": sym in TRANSFERABLE_RWA_TOKENS,
                "asset_identity_conflict": identity_conflict,
                "cmc_rank": sup_row.get("rank") if sup_row.get("rank", 99999) < 9999 else None,
                "is_high_freq": is_hf,
                "is_anomaly": is_anomaly,
                "severity": severity,
                "anomaly_tags": tags,
                "anomaly_score": round(score, 1),
                "fair_price": fair_px,
                "implied_price": implied_px,
                "chg_24h_pct": chg_24h,
                "total_oi_coin": round(tot_oi_coin, 2),
                "total_oi_usd": round(tot_oi_usd, 2),
                "total_vol_24h_usd": round(tot_vol_usd, 2),
                "effective_circ_supply": round(eff_circ, 2) if eff_circ > 0 else None,
                "circ_source": circ_src,
                "has_supply_override": sym in overrides and eff_circ > 0,
                "market_cap_usd": round(mcap_usd, 2) if mcap_usd > 0 else None,
                "oi_to_circ_pct": oi_to_circ_pct,
                "oi_to_circ_partial_pct": oi_to_circ_partial_pct,
                "supply_ref_ratios": supply_ref_ratios,
                "vol_to_oi": round(tot_vol_usd / tot_oi_usd, 2) if tot_oi_usd > 0 else None,
                "max_basis_bps": max_basis_bps,
                "basis_mode": basis_mode,
                "basis_desc": basis_desc,
                "basis_reference_only": basis_ref_only,
                "transferable_spot_count": basis_res.get("transferable_spot_count", 0),
                "same_venue_basis": same_venue_basis,
                "island_spots": island_spots,
                "pos_basis": pos_basis,
                "neg_basis": neg_basis,
                "basis_trigger": basis_trigger,
                "pos_premium_pos_funding": pos_prem_pos_fund,
                "cross_perp_bps": cross_perp_bps,
                "min_funding_pct": min_f,
                "max_funding_pct": max_f,
                "min_funding_24h_pct": min_f_24h,
                "max_funding_24h_pct": max_f_24h,
                "min_funding_interval_h": min_int_h,
                "funding_unknown_interval_venues": [VENUE_NAMES.get(v, v) for v in funding_unknown_interval_venues],
                "funding_has_unknown_interval": funding_has_unknown_interval,
                "oi_chg_15m_pct": oi_chg_15m,
                "oi_chg_1h_pct": oi_chg_1h,
                "oi_chg_4h_pct": oi_chg_4h,
                "oi_chg_15m_meta": oi_chg_15m_meta,
                "oi_chg_1h_meta": oi_chg_1h_meta,
                "oi_chg_4h_meta": oi_chg_4h_meta,
                "venue_count": len(venue_oi_list),
                "oi_valid_venues": oi_valid_venues,
                "oi_stale_venues": oi_stale_venues,
                "oi_expected_venues": oi_expected_venues,
                "oi_missing_venues": oi_missing_venues,
                "oi_missing_venue_names": [VENUE_NAMES.get(v, v) for v in oi_missing_venues],
                "oi_stale_venue_names": [VENUE_NAMES.get(v, v) for v in oi_stale_venues],
                "oi_has_stale": oi_has_stale,
                "oi_partial_missing": oi_partial_missing,
                "excluded_perp_count": len(excluded_perps),
                "venue_oi_list": venue_oi_list,
                "venue_oi_map": {k: round(v, 2) for k, v in venue_oi_map.items()},
                "dw_summary": dw_sum,
            }
        )

    # Server-side full-market sorting BEFORE pagination so BTC/top-OI coins are never dropped (P1-6)
    is_desc = eff_sort_dir == "desc"
    if eff_sort_by == "sym":
        rows.sort(key=lambda r: str(r.get("sym") or ""), reverse=is_desc)
    elif eff_sort_by == "anomaly_score":
        rows.sort(key=lambda r: (r["anomaly_score"], r["total_oi_usd"]), reverse=is_desc)
    else:
        def _extract_sort_num(r: dict[str, Any]) -> float | None:
            if eff_sort_by == "oi_to_circ_pct":
                if r["oi_to_circ_pct"] is not None:
                    return float(r["oi_to_circ_pct"])
                refs = r.get("supply_ref_ratios") or []
                return float(refs[0]["oi_to_circ_pct"]) if refs else None
            if eff_sort_by == "max_basis_bps":
                if r.get("max_basis_bps") is None or r.get("basis_reference_only"):
                    return None
                return abs(float(r["max_basis_bps"]))
            if eff_sort_by == "max_funding_pct":
                # M2: Strictly sort by 24h normalized funding rate (never mix 1h and 8h raw per-period rates)
                vals = [abs(float(x)) for x in (r.get("min_funding_24h_pct"), r.get("max_funding_24h_pct")) if x is not None]
                return max(vals) if vals else None
            v = r.get(eff_sort_by)
            return float(v) if v is not None else None

        present = [(val, r) for r in rows if (val := _extract_sort_num(r)) is not None]
        missing = [r for r in rows if _extract_sort_num(r) is None]
        present.sort(key=lambda item: (item[0], item[1]["total_oi_usd"]), reverse=is_desc)
        missing.sort(key=lambda r: -r["total_oi_usd"])
        rows = [item[1] for item in present] + missing

    sliced_rows = rows[eff_offset : eff_offset + eff_limit]
    res = {
        "ts_utc_ms": state_ts_ms,
        "oi_basis_mode": "single_sided",
        "oi_warmup": state.get("oi_warmup") or {"warming_up": False, "message": ""},
        "total_scanned_perps": len(all_perp),
        "sort_by": eff_sort_by,
        "sort_dir": eff_sort_dir,
        "offset": eff_offset,
        "limit": eff_limit,
        "returned_count": len(sliced_rows),
        "total_matched": len(rows),
        "summary": {
            "over_50_count": cnt_over_50,
            "over_80_count": cnt_over_80,
            "over_warn_count": cnt_over_50,
            "over_crit_count": cnt_over_80,
            "extreme_basis_count": cnt_extreme_basis,
            "oi_drop_count": cnt_oi_drop,
            "dw_blocked_count": cnt_dw_blocked,
            "high_freq_count": len(hf_list),
            "supply_universe_size": len(sup_map),
        },
        "thresholds": {
            "oi_ratio_warn_pct": oi_warn_pct,
            "oi_ratio_crit_pct": oi_crit_pct,
            "basis_warn_bps": basis_warn_bps,
            "oi_drop_1h_warn_pct": drop_warn_pct,
        },
        "high_freq_syms": hf_list,
        "oi_alert_enabled": bool(ocfg.get("enabled", True)),
        "global_alert_enabled": bool(cfg.get("enabled", True)),
        "active_oi_alerts": get_active_oi_alerts() if (ocfg.get("enabled", True) and cfg.get("enabled", True)) else [],
        "alert_channel_configured": bool(
            cfg.get("feishu_webhook_url")
            or (cfg.get("feishu_app_id") and cfg.get("feishu_app_secret") and cfg.get("feishu_receive_id"))
        ),
        "alert_last_delivery": get_alert_delivery_status(),
        "storage_status": get_storage_status(),
        "rows": sliced_rows,
    }
    if not bypass_cache:
        _OVERVIEW_RESP_CACHE.set(ov_ckey, res, ttl=2.5)
    return res


def run_oi_anomaly_alert_check() -> list[dict[str, Any]]:
    cfg = load_alert_config()
    ocfg = cfg.get("oi_anomaly") or {}
    if not cfg.get("enabled", True) or not ocfg.get("enabled", True):
        return evaluate_oi_anomaly_alerts([])
    ov = get_oi_overview(filter_mode="all", limit=300, bypass_cache=True, touch_viewer=False)
    return evaluate_oi_anomaly_alerts(ov.get("rows") or [])


# ---------------------------------------------------------------------------
# Single-Coin Deep Real-Time Detail Page Data Synthesis
# ---------------------------------------------------------------------------

def get_oi_coin_detail(
    sym: str,
    hours: int = 12,
    granularity: str = "1m",
    trigger_backfill: bool = True,
) -> dict[str, Any]:
    """Deep real-time view for one coin: per-venue OI/price/premium/funding, chains, index constituents & history curves."""
    raw_sym = normalize_sym(sym)
    if not raw_sym or not is_valid_sym(raw_sym):
        raise LookupError(f"Unknown perpetual symbol: {sym}")
    sym_u = resolve_canonical_sym(raw_sym) or raw_sym
    state = get_full_live_state(focus_sym=sym_u)
    sym_u = resolve_canonical_sym(sym_u) or sym_u
    all_perp = state.get("perp") or {}
    all_spot = state.get("spot") or {}
    if all_perp and sym_u not in all_perp:
        raise LookupError(f"Unknown perpetual symbol: {sym_u}")
    sup_map = ensure_supply_loaded()
    overrides = get_supply_overrides()
    hf_list = get_high_freq_syms()
    is_hf = sym_u in set(hf_list)
    state_ts_ms = int(state.get("ts_utc_ms") or int(time.time() * 1000))

    raw_pmap = dict(all_perp.get(sym_u) or {})
    pmap, excluded_perps = filter_consistent_perp_venues(raw_pmap, OI_VENUES)
    # Include outlier quotes dropped during cross-exchange alias merge (N30)
    for m_ex in (state.get("merge_excluded") or {}).get(sym_u) or []:
        excluded_perps.append(dict(m_ex))
    for ex_item in excluded_perps:
        ex_item["name"] = VENUE_NAMES.get(ex_item["venue"], ex_item["venue"])
    smap = dict(all_spot.get(sym_u) or {})

    # Enqueue bounded single-worker on-demand 8h history backfill (N9)
    if trigger_backfill:
        _enqueue_backfill_8h(sym_u)

    # Parallel fetch: chain/supply metadata, index constituents, exact live funding intervals, DW status, and Parquet history
    chain_meta: dict[str, Any] = {}
    constituents: dict[str, Any] = {}
    fund_enrich: dict[str, Any] = {}
    dw_status: dict[str, Any] = {}
    hist_data: dict[str, Any] = {}

    est_pxs = [_f(q.get("last")) for vid, q in pmap.items() if vid in OI_VENUES and _f(q.get("last")) > 0]
    est_fair = sorted(est_pxs)[len(est_pxs) // 2] if est_pxs else 0.0
    allowed_hist_venues = set(pmap.keys()) if pmap else None

    # Pre-resolve stock/Pre-IPO RWA & DW cache so synthetic closed-loop spots (e.g. Gate OPENAI $737) are excluded from BOTH live basis and historical charts
    dw_bulk_map = ensure_dw_bulk_loaded().get(sym_u) or {}
    active_vset = set(pmap.keys()) | set(smap.keys())
    pre_sup_row, _ = _match_supply_candidate(sym_u, est_fair, sup_map, dw_venues_map=dw_bulk_map, active_venues=active_vset)
    pre_is_stock_rwa = is_non_crypto_rwa(sym_u, pre_sup_row)
    gate_is_synth = is_gate_synthetic_spot(sym_u)

    def _is_closed_loop_spot(sv: str) -> bool:
        if sv == "gate" and gate_is_synth:
            return True
        if pre_is_stock_rwa and sym_u not in TRANSFERABLE_RWA_TOKENS and not dw_bulk_map.get(sv):
            return True
        return False

    clean_smap = {
        sv: sq
        for sv, sq in smap.items()
        if _f(sq.get("last")) > 0
        and (est_fair <= 0 or (0.04 <= (_f(sq.get("last")) / est_fair) <= 25.0))
        and not _is_closed_loop_spot(sv)
    }

    with ThreadPoolExecutor(max_workers=5) as pool:
        f_chain = pool.submit(get_coin_chain_supply, sym_u, False, est_fair, active_vset)
        f_const = pool.submit(get_coin_index_constituents, sym_u, pmap)
        f_fund = pool.submit(_enrich_single_coin_funding, sym_u, pmap)
        f_dw = pool.submit(get_coin_dw_status, sym_u, False)
        f_hist = pool.submit(query_coin_oi_history, sym_u, hours, granularity, allowed_hist_venues, pmap, clean_smap)
        try:
            chain_meta = f_chain.result()
        except Exception:
            chain_meta = {"sym": sym_u, "chains": [], "chain_count": 0}
        try:
            constituents = f_const.result()
        except Exception:
            constituents = {}
        try:
            fund_enrich = f_fund.result()
        except Exception:
            fund_enrich = {}
        try:
            dw_status = f_dw.result()
        except Exception:
            dw_status = {"sym": sym_u, "routes": [], "summary": {}}
        try:
            hist_data = f_hist.result()
        except Exception:
            hist_data = {"sym": sym_u, "granularity": granularity, "points": [], "venues": []}

    # Compute fair perp price and benchmark lowest/average spot price
    cex_wallets = chain_meta.get("cex_wallet_holdings") or []
    wallet_by_venue: dict[str, list[dict[str, Any]]] = {}
    for cw in cex_wallets:
        wv = str(cw.get("venue") or "").lower()
        if wv:
            wallet_by_venue.setdefault(wv, []).append(cw)

    spot_rows: list[dict[str, Any]] = []
    for sv, sq in smap.items():
        lp = _f(sq.get("last"))
        if lp <= 0:
            continue
        v_usd = round(_f(sq.get("vol24hU")), 2)
        wlist = wallet_by_venue.get(sv) or []
        w_coin = round(sum(_f(w.get("balance_coin")) for w in wlist), 2) if wlist else 0.0
        w_chains = [str(w.get("chain")) for w in wlist if w.get("chain")]
        w_labels = [lb for w in wlist for lb in (w.get("labels") or [])]
        q_qual = str(sq.get("quoteQuality") or "ok")
        spot_rows.append(
            {
                "venue": sv,
                "name": VENUE_NAMES.get(sv, sv),
                "code": str(sq.get("code") or ""),
                "last": lp,
                "bid": _f(sq.get("bid"), lp),
                "ask": _f(sq.get("ask"), lp),
                "vol_24h_usd": v_usd,
                "vol_24h_coin": round(v_usd / lp, 2) if v_usd > 0 else 0.0,
                "chg_24h_pct": round(_f(sq.get("chgPct")), 2),
                "source_trade_ms": sq.get("sourceTradeMs"),
                "fetched_at_ms": sq.get("fetchedAtMs") or state_ts_ms,
                "quote_time_ms": sq.get("sourceTradeMs") or sq.get("fetchedAtMs") or state_ts_ms,
                "has_real_bbo": bool(sq.get("hasRealBbo", True)),
                "quote_quality": q_qual,
                "quote_quality_reason": str(sq.get("quoteQualityReason") or ""),
                "wallet_holding_coin": w_coin,
                "wallet_holding_chains": w_chains,
                "wallet_holding_labels": w_labels[:3],
            }
        )
    spot_rows.sort(key=lambda x: -x["vol_24h_usd"])
    # Re-check synthetic spot status after live get_coin_dw_status() finishes (covers cold start)
    gate_is_synth = gate_is_synth or is_gate_synthetic_spot(sym_u)
    dw_live_venues = {r["venue"] for r in (dw_status.get("routes") or [])}
    is_stock_rwa_pre = pre_is_stock_rwa or is_non_crypto_rwa(sym_u, pre_sup_row)

    # Exclude cross-asset colliding spot tickers (>25x price mismatch OR chain/open-DW quarantine) AND closed-loop internal stock vouchers
    dw_by_venue_live: dict[str, list[dict[str, Any]]] = {}
    for r_dw in (dw_status.get("routes") or []):
        dw_by_venue_live.setdefault(str(r_dw.get("venue") or ""), []).append(r_dw)
    for sr in spot_rows:
        sr["price_mismatch"] = bool(est_fair > 0 and not (0.04 <= (sr["last"] / est_fair) <= 25.0))
        sr["synthetic_closed_spot"] = bool(
            (sr["venue"] == "gate" and gate_is_synth)
            or (is_stock_rwa_pre and sym_u not in TRANSFERABLE_RWA_TOKENS and sr["venue"] not in dw_live_venues)
        )
        if sr["synthetic_closed_spot"]:
            sr["spot_note"] = get_gate_synthetic_note(sym_u) if sr["venue"] == "gate" else "股票/Pre-IPO 站内凭证（无链上充提，未计入期现溢价）"
    _quarantine_mismatched_spots(est_fair, spot_rows, dw_by_venue_live)
    compatible_spots = [
        x for x in spot_rows
        if not x["price_mismatch"] and not x["synthetic_closed_spot"] and x.get("quote_quality", "ok") == "ok"
    ]
    compatible_spot_by_venue = {x["venue"]: x["last"] for x in compatible_spots}

    # Per-venue perpetual rows
    tot_oi_coin, tot_oi_usd, tot_vol = 0.0, 0.0, 0.0
    vwap_num, vwap_den = 0.0, 0.0
    venue_rows: list[dict[str, Any]] = []
    dt_oi_expected: list[str] = []
    dt_oi_valid: list[str] = []
    dt_oi_stale: list[str] = []
    dt_oi_missing: list[str] = []
    for vid in OI_VENUES:
        q = pmap.get(vid)
        if not q:
            continue
        last_px = _f(q.get("last"))
        if last_px <= 0:
            continue
        dt_oi_expected.append(vid)
        fe = fund_enrich.get(vid) or {}
        mark_px = _f(q.get("markPx"))
        idx_px = _f((constituents.get(vid) or {}).get("index_price")) or _f(q.get("indexPx"))
        oi_st = str(q.get("oiStatus") or "ok").strip().lower()
        oi_rsn = str(q.get("oiReason") or "")
        oi_last_c = q.get("oiLastValidCoin")
        oi_last_u = q.get("oiLastValidU")
        eff_mark = mark_px if mark_px > 0 else last_px
        if oi_st == "stale" and _f(oi_last_c) > 0.0:
            oi_c = _f(oi_last_c)
            oi_u = oi_c * eff_mark
            dt_oi_stale.append(vid)
        elif oi_st in ("stale", "missing"):
            oi_u = 0.0
            oi_c = 0.0
            dt_oi_missing.append(vid)
        else:
            oi_u = _f(q.get("oiU"))
            oi_c = _f(q.get("oiCoin"))
            if oi_c <= 0 and oi_u > 0:
                oi_c = oi_u / eff_mark
            if oi_u <= 0 and oi_c > 0:
                oi_u = oi_c * eff_mark
            dt_oi_valid.append(vid)
        imp_px = (oi_u / oi_c) if (oi_c > 0 and oi_u > 0) else last_px
        vol = _f(q.get("vol24hU"))
        fp_src = fe.get("fundingPct") if fe.get("fundingPct") is not None else q.get("fundingPct")
        fp = _f(fp_src) if fp_src is not None else None
        fi_src = fe.get("fundingIntervalH") if fe.get("fundingIntervalH") is not None else q.get("fundingIntervalH")
        fi = _f(fi_src) if fi_src is not None else 0.0
        next_ms = fe.get("nextFundingMs") or int(_f(q.get("nextFundingMs")))
        q_qual = str(q.get("quoteQuality") or "ok")
        q_reason = str(q.get("quoteQualityReason") or "")
        src_trade_ms = q.get("sourceTradeMs")
        fetched_ms = q.get("fetchedAtMs") or q.get("quoteTimeMs") or state_ts_ms
        oi_fetched_ms = q.get("oiFetchedAtMs")

        tot_oi_coin += oi_c
        tot_oi_usd += oi_u
        tot_vol += vol
        w = max(vol, 1.0)
        vwap_num += last_px * w
        vwap_den += w

        venue_rows.append(
            {
                "venue": vid,
                "name": VENUE_NAMES.get(vid, vid),
                "code": str(q.get("code") or ""),
                "last": last_px,
                "mark_price": mark_px or None,
                "index_price": idx_px or None,
                "quote_source": q.get("quoteSource", "exchange"),
                "source_trade_ms": src_trade_ms,
                "fetched_at_ms": fetched_ms,
                "oi_fetched_at_ms": oi_fetched_ms,
                "quote_time_ms": src_trade_ms or fetched_ms,
                "has_real_bbo": bool(q.get("hasRealBbo", True)),
                "quote_quality": q_qual,
                "quote_quality_reason": q_reason,
                "basis_eligible": q_qual == "ok",
                "oi_status": oi_st,
                "oi_reason": oi_rsn,
                "oi_last_valid_coin": round(_f(oi_last_c), 2) if oi_last_c is not None else None,
                "oi_last_valid_usd": round(_f(oi_last_u), 2) if oi_last_u is not None else None,
                "oi_coin_estimated": bool(q.get("oiCoinEstimated")) or oi_st == "stale" or (_f(q.get("oiCoin")) <= 0 and oi_u > 0),
                "oi_methodology": VENUE_OI_META.get(vid, {}),
                "implied_price": imp_px,
                "same_venue_spot": compatible_spot_by_venue.get(vid) or None,
                "vs_spot_bps": None,
                "vs_index_bps": round((last_px - idx_px) / idx_px * 10000.0, 1) if idx_px > 0 else None,
                "oi_coin": round(oi_c, 2),
                "oi_usd": round(oi_u, 2),
                "vol_24h_usd": round(vol, 2),
                "funding_pct": fp,
                "funding_interval_h": fi or None,
                "funding_daily_pct": round(fp * 24.0 / fi, 3) if (fp is not None and fi > 0) else None,
                "next_funding_ms": next_ms,
                "chg_24h_pct": round(_f(q.get("chgPct")), 2),
                "has_hist_oi_api": vid in HIST_OI_VENUES,
            }
        )

    dt_oi_has_stale = bool(dt_oi_stale)
    dt_oi_partial_missing = bool(dt_oi_missing)

    # M1: Unified basis computation with dw_venues_map — 100% consistent with get_oi_overview()
    dw_for_basis = dw_by_venue_live or dw_bulk_map
    basis_res = compute_basis_metrics(venue_rows, spot_rows, is_stock_rwa=is_stock_rwa_pre, dw_venues_map=dw_for_basis)
    ref_spot_min = basis_res["ref_spot_min"]
    ref_spot_avg = basis_res["ref_spot_avg"]
    ref_spot_consensus = basis_res["ref_spot_consensus"]
    max_basis_bps = basis_res["max_basis_bps"]
    basis_mode = basis_res["basis_mode"]
    basis_desc = basis_res["basis_desc"]
    basis_ref_only = bool(basis_res.get("basis_reference_only"))
    pos_basis = basis_res["pos_basis"]
    neg_basis = basis_res["neg_basis"]
    basis_trigger = basis_res["basis_trigger"]
    same_venue_basis = basis_res.get("same_venue_basis")
    same_venue_basis_list = basis_res.get("same_venue_basis_list") or []
    island_spots = basis_res.get("island_spots") or []
    island_by_venue = {x["venue"]: x for x in island_spots}

    fair_px = (vwap_num / vwap_den) if vwap_den > 0 else (ref_spot_consensus or ref_spot_avg)
    venue_rows.sort(key=lambda x: -x["oi_usd"])
    trig_p_ven = (basis_trigger or {}).get("perp_venue")
    trig_r_ven = (basis_trigger or {}).get("ref_venue")
    trig_r_type = (basis_trigger or {}).get("ref_type")
    for vr in venue_rows:
        vr["oi_share_pct"] = round(vr["oi_usd"] / tot_oi_usd * 100.0, 1) if tot_oi_usd > 0 else 0.0
        vr["vs_fair_bps"] = round((vr["last"] - fair_px) / fair_px * 10000.0, 1) if fair_px > 0 else 0.0
        sp_cmp = vr["same_venue_spot"] or ref_spot_consensus or ref_spot_min
        vr["vs_spot_bps"] = round((vr["last"] - sp_cmp) / sp_cmp * 10000.0, 1) if (sp_cmp and sp_cmp > 0) else None
        vr["is_basis_trigger"] = bool(
            vr["venue"] == trig_p_ven or (trig_r_type == "perp" and vr["venue"] == trig_r_ven)
        )
    for sr in spot_rows:
        is_cl_s, dw_r_s = _classify_spot_dw(sr["venue"], dw_for_basis)
        sr["dw_transferable"] = not is_cl_s
        sr["dw_closed_reason"] = dw_r_s
        isl_s = island_by_venue.get(sr["venue"])
        sr["is_island_spot"] = bool(isl_s)
        sr["island_label"] = isl_s["label"] if isl_s else ""
        sr["is_basis_trigger"] = bool(trig_r_type == "spot" and sr["venue"] == trig_r_ven)

    # Resolve effective supply (incorporating user's chain exclusions or custom override)
    dw_live_map: dict[str, list[dict[str, Any]]] = {}
    for dr in dw_status.get("routes") or []:
        dv = str(dr.get("venue") or "").lower()
        if dv:
            dw_live_map.setdefault(dv, []).append(dr)
    sup_row, had_collision = _match_supply_candidate(sym_u, fair_px, sup_map, dw_venues_map=dw_live_map or dw_bulk_map, active_venues=active_vset)
    identity_conflict = _detect_dw_identity_conflict(dw_live_map or dw_bulk_map, smap)
    if identity_conflict:
        had_collision = True
    ov = overrides.get(sym_u) or {}
    is_stock_rwa = is_non_crypto_rwa(sym_u, sup_row)
    # M8: Exempt PAXG/XAUT (TRANSFERABLE_RWA_TOKENS) from stock/Pre-IPO supply hiding!
    if is_stock_rwa and sym_u not in TRANSFERABLE_RWA_TOKENS and not ov:
        eff_circ, circ_src = 0.0, "股票 / Pre-IPO 类（无链上流通量）"
    elif had_collision and not ov:
        eff_circ, circ_src = 0.0, ("同名待核实（已隔离跨所流通率）" if identity_conflict else "项目身份待核实")
    else:
        eff_circ, circ_src = _resolve_effective_supply(sym_u, sup_row, ov, chain_meta)
    oi_to_circ_pct: float | None = None
    oi_to_circ_partial_pct: float | None = None
    if eff_circ > 0 and tot_oi_coin > 0:
        raw_dt_ratio = round(tot_oi_coin / eff_circ * 100.0, 2)
        if dt_oi_partial_missing:
            oi_to_circ_partial_pct = raw_dt_ratio
        else:
            oi_to_circ_pct = raw_dt_ratio
    supply_ref_ratios = (
        _build_supply_ref_ratios(sym_u, tot_oi_coin, sup_row, chain_meta)
        if (not dt_oi_partial_missing and (not is_stock_rwa or sym_u in TRANSFERABLE_RWA_TOKENS) and not had_collision)
        else []
    )

    if (is_stock_rwa and sym_u not in TRANSFERABLE_RWA_TOKENS) or identity_conflict:
        dw_status = dict(dw_status)
        if is_stock_rwa:
            dw_status["is_stock_rwa"] = True
        if identity_conflict:
            dw_status["asset_identity_conflict"] = True
        if not dw_status.get("routes") or identity_conflict:
            dw_status["summary"] = _summarize_dw_rows([])

    oi_chgs = get_recent_oi_changes().get(sym_u) or {}

    def _enrich_dt_chg(m_obj: dict[str, Any] | None) -> dict[str, Any] | None:
        if not isinstance(m_obj, dict):
            return None
        mc = dict(m_obj)
        mc["excluded_major_names"] = [VENUE_NAMES.get(v, v) for v in (mc.get("excluded_major_venues") or [])]
        mc["excluded_names"] = [VENUE_NAMES.get(v, v) for v in (mc.get("excluded_venues") or [])]
        return mc

    try:
        onchain_rows = get_coin_onchain_quotes(sym_u, fair_px, chain_meta)
    except Exception:
        onchain_rows = []

    chain_meta_annotated = _annotate_chain_supply_integrity(chain_meta, dw_status, fair_px)
    dt_chains_map: dict[str, str] = {}
    if not ((is_stock_rwa and sym_u not in TRANSFERABLE_RWA_TOKENS) or identity_conflict):
        for r_dw in ((dw_status or {}).get("routes") or []):
            ch_c = str(r_dw.get("chain") or _dw_chain(r_dw)).strip()
            if ch_c and ch_c.upper() not in _DW_IGNORED_NATIVE_CHAINS:
                dt_chains_map.setdefault(ch_c.upper(), ch_c)
        for c_obj in ((chain_meta_annotated or {}).get("chains") or []):
            cid = str(c_obj.get("chain_id") or "").lower().strip()
            ch_p = _CHAIN_ID_TO_DW_CANON.get(cid) or str(c_obj.get("label") or "").strip()
            if ch_p and ch_p.upper() not in _DW_IGNORED_NATIVE_CHAINS:
                dt_chains_map.setdefault(ch_p.upper(), ch_p)
    dt_chains = sorted(dt_chains_map.values())
    spec = ASSET_IDENTITY_SPECS.get(sym_u) or {}
    merged_aliases = list((state.get("canon_aliases") or {}).get(sym_u) or [])
    alert_cfg = load_alert_config()
    return {
        "ts_utc_ms": state_ts_ms,
        "oi_basis_mode": "single_sided",
        "oi_warmup": state.get("oi_warmup") or {"warming_up": False, "message": ""},
        "sym": sym_u,
        "display_ticker": str(spec.get("display_ticker") or sym_u),
        "name": spec.get("friendly_name") or TRADFI_FRIENDLY_NAMES.get(sym_u) or chain_meta_annotated.get("name") or sup_row.get("name") or sym_u,
        "merged_aliases": merged_aliases,
        "chains": dt_chains,
        "chain_count": len(dt_chains),
        "is_multi_chain": len(dt_chains) >= 2,
        "is_stock_rwa": is_stock_rwa,
        "is_transferable_rwa": sym_u in TRANSFERABLE_RWA_TOKENS,
        "asset_identity_conflict": identity_conflict,
        "is_high_freq": is_hf,
        "fair_price": fair_px,
        "implied_price": (tot_oi_usd / tot_oi_coin) if (tot_oi_coin > 0 and tot_oi_usd > 0) else fair_px,
        "ref_spot_min": ref_spot_min,
        "ref_spot_avg": ref_spot_avg,
        "ref_spot_consensus": ref_spot_consensus,
        "max_basis_bps": max_basis_bps,
        "basis_mode": basis_mode,
        "basis_desc": basis_desc,
        "basis_reference_only": basis_ref_only,
        "transferable_spot_count": basis_res.get("transferable_spot_count", 0),
        "same_venue_basis": same_venue_basis,
        "same_venue_basis_list": same_venue_basis_list,
        "island_spots": island_spots,
        "pos_basis": pos_basis,
        "neg_basis": neg_basis,
        "basis_trigger": basis_trigger,
        "pos_premium_pos_funding": basis_res["pos_premium_pos_funding"],
        "total_oi_coin": round(tot_oi_coin, 2),
        "total_oi_usd": round(tot_oi_usd, 2),
        "total_vol_24h_usd": round(tot_vol, 2),
        "effective_circ_supply": round(eff_circ, 2) if eff_circ > 0 else None,
        "circ_source": circ_src,
        "market_cap_usd": round(eff_circ * fair_px, 2) if (eff_circ > 0 and fair_px > 0) else None,
        "oi_to_circ_pct": oi_to_circ_pct,
        "oi_to_circ_partial_pct": oi_to_circ_partial_pct,
        "supply_ref_ratios": supply_ref_ratios,
        "oi_chg_15m_pct": oi_chgs.get("oi_chg_15m_pct"),
        "oi_chg_1h_pct": oi_chgs.get("oi_chg_1h_pct"),
        "oi_chg_4h_pct": oi_chgs.get("oi_chg_4h_pct"),
        "oi_chg_15m_meta": _enrich_dt_chg(oi_chgs.get("oi_chg_15m_meta")),
        "oi_chg_1h_meta": _enrich_dt_chg(oi_chgs.get("oi_chg_1h_meta")),
        "oi_chg_4h_meta": _enrich_dt_chg(oi_chgs.get("oi_chg_4h_meta")),
        "override": ov,
        "chain_supply": chain_meta_annotated,
        "venues_perp": venue_rows,
        "oi_valid_venues": dt_oi_valid,
        "oi_stale_venues": dt_oi_stale,
        "oi_expected_venues": dt_oi_expected,
        "oi_missing_venues": dt_oi_missing,
        "oi_missing_venue_names": [VENUE_NAMES.get(v, v) for v in dt_oi_missing],
        "oi_stale_venue_names": [VENUE_NAMES.get(v, v) for v in dt_oi_stale],
        "oi_has_stale": dt_oi_has_stale,
        "oi_partial_missing": dt_oi_partial_missing,
        "excluded_perp_venues": excluded_perps,
        "unavailable_venue_feeds": [
            VENUE_NAMES.get(vid, vid)
            for vid in (("binance", "bybit", "gate", "mexc", "kucoin", "bitget") if sym_u == "EVAA" else ("binance", "bybit"))
            if (sym_u == "EVAA" and not any(r["venue"] == vid and r["oi_usd"] > 0 for r in venue_rows))
            or not ((state.get("venue_totals") or {}).get(vid) or {}).get("pairs")
        ],
        "venues_spot": spot_rows,
        "cex_wallet_holdings": cex_wallets,
        "venues_onchain": onchain_rows,
        "index_constituents": constituents,
        "venue_oi_meta": VENUE_OI_META,
        "dw_status": dw_status,
        "history": hist_data,
        "oi_alert_enabled": bool((alert_cfg.get("oi_anomaly") or {}).get("enabled", True)),
        "global_alert_enabled": bool(alert_cfg.get("enabled", True)),
        "alert_channel_configured": bool(
            alert_cfg.get("feishu_webhook_url")
            or (alert_cfg.get("feishu_app_id") and alert_cfg.get("feishu_app_secret") and alert_cfg.get("feishu_receive_id"))
        ),
        "alert_last_delivery": get_alert_delivery_status(),
        "storage_status": get_storage_status(),
    }


# ---------------------------------------------------------------------------
# Multi-Exchange Perp K-Line (Minute-K & Daily-K) + CoinGlass-Style OI Overlay
# ---------------------------------------------------------------------------

_KLINE_INTERVAL_SEC: dict[str, int] = {
    "1m": 60,
    "5m": 300,
    "15m": 900,
    "1h": 3600,
    "4h": 14400,
    "1d": 86400,
}

_KLINE_CACHE_TTL: dict[str, float] = {
    "1m": 4.0,
    "5m": 10.0,
    "15m": 15.0,
    "1h": 30.0,
    "4h": 45.0,
    "1d": 60.0,
}


def _kline_code_mult(venue: str, code: str) -> float:
    from quant_hub.api.live_radar import _split_symbol_mult

    raw = code
    if venue in ("binance", "bybit", "bitget", "aster") and raw.endswith("USDT"):
        raw = raw[:-4]
    elif venue == "okx" and raw.endswith("-USDT-SWAP"):
        raw = raw[:-10]
    elif venue in ("gate", "mexc") and raw.endswith("_USDT"):
        raw = raw[:-5]
    elif venue == "kucoin" and raw.endswith("USDTM"):
        raw = raw[:-5]
    elif venue == "hyperliquid" and raw.endswith("-USDC"):
        raw = raw[:-5]
    _, mult = _split_symbol_mult(raw)
    return mult


def _fetch_venue_klines(
    client: httpx.Client,
    venue: str,
    code: str,
    interval: str,
    limit: int,
    before_sec: int | None = None,
) -> list[dict[str, Any]]:
    """Fetch normalized OHLCV candles [{time(sec), open, high, low, close, volume, quote_volume}] from one exchange.

    Supports exchange-native maximum page depths (up to 1500 bars on Binance/Aster/MEXC/Hyperliquid,
    1000-1500 on Bybit/Gate, and multi-page backfill on OKX/Bitget/KuCoin) plus backward pagination via `before_sec`.
    """
    mult = _kline_code_mult(venue, code)
    sec = _KLINE_INTERVAL_SEC[interval]
    now_ms = int(time.time() * 1000)
    end_sec = int(before_sec) if (before_sec is not None and int(before_sec) > 0) else None
    out: list[dict[str, Any]] = []

    if venue in ("binance", "aster"):
        base_url = (
            "https://fapi.binance.com/fapi/v1/klines"
            if venue == "binance"
            else "https://fapi.asterdex.com/fapi/v1/klines"
        )
        url = f"{base_url}?symbol={code}&interval={interval}&limit={min(limit, 1500)}"
        if end_sec is not None:
            url += f"&endTime={end_sec * 1000}"
        r = client.get(url, timeout=7.5)
        if r.status_code != 200:
            return []
        for row in r.json() or []:
            if not isinstance(row, list) or len(row) < 8:
                continue
            ts = int(_f(row[0])) // 1000
            o, h, l, c_px = _f(row[1]) / mult, _f(row[2]) / mult, _f(row[3]) / mult, _f(row[4]) / mult
            vol, qvol = _f(row[5]) * mult, _f(row[7])
            if ts > 0 and c_px > 0:
                out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})

    elif venue == "bybit":
        iv_map = {"1m": "1", "5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"}
        cursor_ms = end_sec * 1000 if end_sec is not None else None
        max_pages = 2 if limit > 1000 else 1
        seen_ts: set[int] = set()
        for _ in range(max_pages):
            remain = max(1, min(1000, limit - len(seen_ts)))
            url = f"https://api.bybit.com/v5/market/kline?category=linear&symbol={code}&interval={iv_map[interval]}&limit={remain}"
            if cursor_ms is not None:
                url += f"&end={cursor_ms}"
            r = client.get(url, timeout=7.0)
            if r.status_code != 200:
                break
            arr = ((r.json() or {}).get("result") or {}).get("list") or []
            if not arr:
                break
            oldest_ms: int | None = None
            for row in reversed(arr):
                if not isinstance(row, list) or len(row) < 7:
                    continue
                ts_ms = int(_f(row[0]))
                ts = ts_ms // 1000
                o, h, l, c_px = _f(row[1]) / mult, _f(row[2]) / mult, _f(row[3]) / mult, _f(row[4]) / mult
                vol, qvol = _f(row[5]) * mult, _f(row[6])
                if ts > 0 and c_px > 0:
                    seen_ts.add(ts)
                    out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                    if oldest_ms is None or ts_ms < oldest_ms:
                        oldest_ms = ts_ms
            if len(arr) < remain or oldest_ms is None or len(seen_ts) >= limit:
                break
            cursor_ms = oldest_ms - 1000

    elif venue == "okx":
        iv_map = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"}
        cursor_ms: int | None = (end_sec + 1) * 1000 if end_sec is not None else None
        max_pages = min(4, max(1, (limit + 299) // 300))
        seen_ts: set[int] = set()
        for pg in range(max_pages):
            remain = max(1, min(300, limit - len(seen_ts)))
            if pg == 0 and cursor_ms is None:
                urls = [f"https://www.okx.com/api/v5/market/candles?instId={code}&bar={iv_map[interval]}&limit={remain}"]
            else:
                urls = [
                    f"https://www.okx.com/api/v5/market/history-candles?instId={code}&bar={iv_map[interval]}&limit={remain}&after={cursor_ms}",
                    f"https://www.okx.com/api/v5/market/candles?instId={code}&bar={iv_map[interval]}&limit={remain}&after={cursor_ms}",
                ]
            arr: list[Any] = []
            for url in urls:
                r = client.get(url, timeout=6.5)
                if r.status_code == 200:
                    arr = (r.json() or {}).get("data") or []
                    if arr:
                        break
            if not arr:
                break
            oldest_ms: int | None = None
            for row in reversed(arr):
                if not isinstance(row, list) or len(row) < 8:
                    continue
                ts_ms = int(_f(row[0]))
                ts = ts_ms // 1000
                o, h, l, c_px = _f(row[1]) / mult, _f(row[2]) / mult, _f(row[3]) / mult, _f(row[4]) / mult
                vol, qvol = _f(row[6]) * mult, _f(row[7])
                if ts > 0 and c_px > 0:
                    seen_ts.add(ts)
                    out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                    if oldest_ms is None or ts_ms < oldest_ms:
                        oldest_ms = ts_ms
            if len(arr) < min(remain, 250) or oldest_ms is None or (cursor_ms is not None and oldest_ms >= cursor_ms) or len(seen_ts) >= limit:
                break
            cursor_ms = oldest_ms

    elif venue == "gate":
        # Gate forbids passing `limit` together with `from`/`to`.
        def _parse_gate(items: list[Any]) -> int | None:
            oldest: int | None = None
            for it in items:
                if not isinstance(it, dict):
                    continue
                ts = int(_f(it.get("t")))
                o, h, l, c_px = _f(it.get("o")) / mult, _f(it.get("h")) / mult, _f(it.get("l")) / mult, _f(it.get("c")) / mult
                qvol = _f(it.get("sum"))
                vol = (qvol / c_px) if (qvol > 0 and c_px > 0) else (_f(it.get("v")) * mult)
                if ts > 0 and c_px > 0:
                    out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                    if oldest is None or ts < oldest:
                        oldest = ts
            return oldest

        if end_sec is None:
            r = client.get(
                f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={code}&interval={interval}&limit={min(limit, 1000)}",
                timeout=7.0,
            )
            if r.status_code == 200:
                items = r.json() or []
                oldest_s = _parse_gate(items)
                if limit > 1000 and oldest_s and len(items) >= 950:
                    extra = min(900, limit - len(items))
                    to_s = oldest_s - 1
                    from_s = max(0, to_s - sec * extra)
                    r2 = client.get(
                        f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={code}&interval={interval}&from={from_s}&to={to_s}",
                        timeout=7.0,
                    )
                    if r2.status_code == 200:
                        _parse_gate(r2.json() or [])
        else:
            to_s = end_sec
            span = min(limit, 950)
            from_s = max(0, to_s - sec * span)
            r = client.get(
                f"https://api.gateio.ws/api/v4/futures/usdt/candlesticks?contract={code}&interval={interval}&from={from_s}&to={to_s}",
                timeout=7.0,
            )
            if r.status_code == 200:
                _parse_gate(r.json() or [])

    elif venue == "bitget":
        iv_map = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"}

        def _parse_bitget(rows: list[Any]) -> int | None:
            oldest: int | None = None
            for row in rows:
                if not isinstance(row, list) or len(row) < 7:
                    continue
                ts_ms = int(_f(row[0]))
                ts = ts_ms // 1000
                o, h, l, c_px = _f(row[1]) / mult, _f(row[2]) / mult, _f(row[3]) / mult, _f(row[4]) / mult
                vol, qvol = _f(row[5]) * mult, _f(row[6])
                if ts > 0 and c_px > 0:
                    out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                    if oldest is None or ts_ms < oldest:
                        oldest = ts_ms
            return oldest

        if end_sec is None:
            r = client.get(
                f"https://api.bitget.com/api/v2/mix/market/candles?productType=USDT-FUTURES&symbol={code}&granularity={iv_map[interval]}&limit={min(limit, 1000)}",
                timeout=7.0,
            )
            if r.status_code == 200:
                _parse_bitget((r.json() or {}).get("data") or [])
        else:
            cursor_ms = end_sec * 1000
            max_pages = min(5, max(1, (limit + 199) // 200))
            for _ in range(max_pages):
                r = client.get(
                    f"https://api.bitget.com/api/v2/mix/market/history-candles?productType=USDT-FUTURES&symbol={code}&granularity={iv_map[interval]}&limit=200&endTime={cursor_ms}",
                    timeout=6.5,
                )
                if r.status_code != 200:
                    break
                rows = (r.json() or {}).get("data") or []
                if not rows:
                    break
                oldest_ms = _parse_bitget(rows)
                if len(rows) < 180 or oldest_ms is None or oldest_ms >= cursor_ms or len(out) >= limit:
                    break
                cursor_ms = oldest_ms - 1000

    elif venue == "mexc":
        iv_map = {"1m": "Min1", "5m": "Min5", "15m": "Min15", "1h": "Min60", "4h": "Hour4", "1d": "Day1"}
        e_s = end_sec if end_sec is not None else int(time.time())
        start_s = max(0, e_s - sec * min(limit + 2, 1500))
        for dom in ("https://contract.mexc.fm", "https://contract.mexc.co", "https://contract.mexc.com"):
            try:
                r = client.get(
                    f"{dom}/api/v1/contract/kline/{code}?interval={iv_map[interval]}&start={start_s}&end={e_s}",
                    timeout=7.0,
                )
                if r.status_code != 200:
                    continue
                d = (r.json() or {}).get("data") or {}
                ts_arr = d.get("time") or []
                o_arr, h_arr, l_arr, c_arr = d.get("open") or [], d.get("high") or [], d.get("low") or [], d.get("close") or []
                a_arr, v_arr = d.get("amount") or [], d.get("vol") or []
                for i in range(min(len(ts_arr), len(o_arr), len(h_arr), len(l_arr), len(c_arr))):
                    ts = int(_f(ts_arr[i]))
                    o, h, l, c_px = _f(o_arr[i]) / mult, _f(h_arr[i]) / mult, _f(l_arr[i]) / mult, _f(c_arr[i]) / mult
                    qvol = _f(a_arr[i]) if i < len(a_arr) else 0.0
                    vol = (qvol / c_px) if (qvol > 0 and c_px > 0) else (_f(v_arr[i]) * mult if i < len(v_arr) else 0.0)
                    if ts > 0 and c_px > 0:
                        out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                if out:
                    break
            except Exception:
                continue

    elif venue == "kucoin":
        iv_map = {"1m": 1, "5m": 5, "15m": 15, "1h": 60, "4h": 240, "1d": 1440}
        to_ms = end_sec * 1000 if end_sec is not None else now_ms
        max_pages = min(5, max(1, (limit + 199) // 200))
        for _ in range(max_pages):
            from_ms = max(0, to_ms - sec * 200 * 1000)
            r = client.get(
                f"https://api-futures.kucoin.com/api/v1/kline/query?symbol={code}&granularity={iv_map[interval]}&from={from_ms}&to={to_ms}",
                timeout=6.5,
            )
            if r.status_code != 200:
                break
            rows = (r.json() or {}).get("data") or []
            if not rows:
                break
            oldest_ms: int | None = None
            for row in rows:
                if not isinstance(row, list) or len(row) < 6:
                    continue
                ts_ms = int(_f(row[0]))
                ts = ts_ms // 1000
                o, h, l, c_px = _f(row[1]) / mult, _f(row[2]) / mult, _f(row[3]) / mult, _f(row[4]) / mult
                vol = _f(row[5]) * mult
                qvol = _f(row[6]) if len(row) >= 7 else (vol * c_px)
                if ts > 0 and c_px > 0:
                    out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": qvol})
                    if oldest_ms is None or ts_ms < oldest_ms:
                        oldest_ms = ts_ms
            if len(rows) < 180 or oldest_ms is None or oldest_ms >= to_ms or len(out) >= limit:
                break
            to_ms = oldest_ms - 1000

    elif venue == "hyperliquid":
        raw_coin = code[:-5] if code.endswith("-USDC") else code
        to_ms = end_sec * 1000 if end_sec is not None else now_ms
        start_ms = max(0, to_ms - sec * min(limit + 2, 1500) * 1000)
        r = client.post(
            "https://api.hyperliquid.xyz/info",
            json={"type": "candleSnapshot", "req": {"coin": raw_coin, "interval": interval, "startTime": start_ms, "endTime": to_ms}},
            timeout=7.5,
        )
        if r.status_code != 200:
            return []
        for it in r.json() or []:
            if not isinstance(it, dict):
                continue
            ts = int(_f(it.get("t"))) // 1000
            o, h, l, c_px = _f(it.get("o")) / mult, _f(it.get("h")) / mult, _f(it.get("l")) / mult, _f(it.get("c")) / mult
            vol = _f(it.get("v")) * mult
            if ts > 0 and c_px > 0:
                out.append({"time": ts, "open": o, "high": h, "low": l, "close": c_px, "volume": vol, "quote_volume": vol * c_px})

    # Deduplicate by timestamp, respect before_sec bound, and ensure strict ascending order (required by Lightweight Charts)
    dedup: dict[int, dict[str, Any]] = {}
    for bar in out:
        t = bar["time"]
        if end_sec is not None and t > end_sec:
            continue
        dedup[t] = bar
    sorted_bars = [dedup[t] for t in sorted(dedup.keys())]
    return sorted_bars[-limit:]


_NATIVE_HIST_OI_VENUES: tuple[str, ...] = ("binance", "bybit", "okx", "gate", "htx", "bitget")
_DEEP_NATIVE_HIST_OI_VENUES: tuple[str, ...] = ("binance", "bybit", "okx", "gate", "htx")


def _fetch_aligned_oi_series(
    client: httpx.Client,
    sym_u: str,
    venue: str,
    code: str,
    interval: str,
    limit: int,
    allowed_venues: set[str] | None = None,
    before_sec: int | None = None,
    live_quote: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Fetch CoinGlass-style OI time series aligned to the K-line timeframe [{time, oi_coin, oi_usd}].

    Paginates native exchange OI APIs (Binance 1000, Bybit 1000, Gate 1000, OKX 600, Bitget V3, HTX 200),
    supplements gaps / no-native-API venues (MEXC, KuCoin, Aster, Hyperliquid) from interval-matched Parquet
    (including left-panning via before_sec), and appends the live active candle OI point when unpaged.
    """
    mult = _kline_code_mult(venue, code)
    end_sec = int(before_sec) if (before_sec is not None and int(before_sec) > 0) else None
    sec = _KLINE_INTERVAL_SEC[interval]
    target_lim = max(30, min(1000, int(limit)))
    pts: dict[int, dict[str, Any]] = {}
    try:
        if venue == "binance" and interval in ("5m", "15m", "1h", "4h", "1d"):
            cur_end_ms = end_sec * 1000 if end_sec is not None else None
            pages = 2 if target_lim > 500 else 1
            for _ in range(pages):
                remain = min(500, target_lim - len(pts))
                if remain <= 0:
                    break
                url = f"https://fapi.binance.com/futures/data/openInterestHist?symbol={code}&period={interval}&limit={remain}"
                if cur_end_ms is not None:
                    url += f"&endTime={cur_end_ms}"
                r = client.get(url, timeout=5.5)
                if r.status_code != 200:
                    break
                arr = r.json() or []
                if not arr:
                    break
                oldest_ms: int | None = None
                for it in arr:
                    ts_ms = int(_f(it.get("timestamp")))
                    ts = ts_ms // 1000
                    oc = _f(it.get("sumOpenInterest")) * mult
                    ou = _f(it.get("sumOpenInterestValue"))
                    if ts > 0 and oc > 0:
                        pts[ts] = {"time": ts, "oi_coin": round(oc, 2), "oi_usd": round(ou, 2)}
                    if ts_ms > 0 and (oldest_ms is None or ts_ms < oldest_ms):
                        oldest_ms = ts_ms
                if len(arr) < remain or oldest_ms is None:
                    break
                cur_end_ms = oldest_ms - 1
        elif venue == "bybit" and interval in ("5m", "15m", "1h", "4h", "1d"):
            iv_map = {"5m": "5min", "15m": "15min", "1h": "1h", "4h": "4h", "1d": "1d"}
            cursor = ""
            pages = min(5, max(1, (target_lim + 199) // 200))
            for _ in range(pages):
                url = f"https://api.bybit.com/v5/market/open-interest?category=linear&symbol={code}&intervalTime={iv_map[interval]}&limit=200"
                if end_sec is not None:
                    url += f"&endTime={end_sec * 1000}"
                if cursor:
                    url += f"&cursor={cursor}"
                r = client.get(url, timeout=5.0)
                if r.status_code != 200:
                    break
                res_obj = (r.json() or {}).get("result") or {}
                batch = res_obj.get("list") or []
                if not batch:
                    break
                for it in batch:
                    ts = int(_f(it.get("timestamp"))) // 1000
                    # P0-1: Single-sided OI for Bybit K-line OI sub-chart
                    raw_s = _f(it.get("singleOpenInterest"))
                    oc = (raw_s if raw_s > 0 else (_f(it.get("openInterest")) * 0.5)) * mult
                    if ts > 0 and oc > 0:
                        pts[ts] = {"time": ts, "oi_coin": round(oc, 2), "oi_usd": 0.0}
                cursor = str(res_obj.get("nextPageCursor") or "")
                if not cursor:
                    break
        elif venue == "okx" and interval in ("5m", "15m", "1h", "4h", "1d"):
            iv_map = {"5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1Dutc"}
            cur_end_ms = end_sec * 1000 if end_sec is not None else None
            pages = min(6, max(1, (target_lim + 99) // 100))
            for _ in range(pages):
                url = f"https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-history?instId={code}&period={iv_map[interval]}&limit=100"
                if cur_end_ms is not None:
                    url += f"&end={cur_end_ms}"
                r = client.get(url, timeout=5.0)
                if r.status_code != 200:
                    break
                arr = (r.json() or {}).get("data") or []
                if not arr:
                    break
                oldest_ms = None
                for it in arr:
                    if isinstance(it, list) and len(it) >= 4:
                        ts_ms = int(_f(it[0]))
                        ts = ts_ms // 1000
                        oc, ou = _f(it[2]) * mult, _f(it[3])
                        if ts > 0 and oc > 0:
                            pts[ts] = {"time": ts, "oi_coin": round(oc, 2), "oi_usd": round(ou, 2)}
                        if ts_ms > 0 and (oldest_ms is None or ts_ms < oldest_ms):
                            oldest_ms = ts_ms
                if len(arr) < 95 or oldest_ms is None or (cur_end_ms is not None and oldest_ms >= cur_end_ms):
                    break
                cur_end_ms = oldest_ms
        elif venue == "gate" and interval in ("5m", "15m", "1h", "4h", "1d"):
            gate_lim = min(target_lim, 1000)
            if end_sec is None:
                url = f"https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract={code}&interval={interval}&limit={gate_lim}"
            else:
                from_s = max(0, end_sec - sec * gate_lim)
                url = f"https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract={code}&interval={interval}&from={from_s}&to={end_sec}"
            r = client.get(url, timeout=5.5)
            if r.status_code == 200:
                for it in r.json() or []:
                    ts = int(_f(it.get("time")))
                    if ts > 10_000_000_000:
                        ts //= 1000
                    # P0-1: Single-sided OI for Gate K-line OI sub-chart
                    ou = _f(it.get("open_interest_usd")) * 0.5
                    mk = _f(it.get("mark_price"))
                    if ts > 0 and ou > 0 and mk > 0:
                        pts[ts] = {"time": ts, "oi_coin": round(ou / (mk / mult), 2), "oi_usd": round(ou, 2)}
        elif venue == "bitget" and interval in ("5m", "15m", "1h", "4h", "1d"):
            # Public Bitget V3 open-interest-history (keep unit aligned with live V2 holdingAmount / Parquet)
            url = f"https://api.bitget.com/api/v3/market/open-interest-history?category=USDT-FUTURES&symbol={code}&period={interval}&limit=200"
            if end_sec is not None:
                url += f"&endTime={end_sec * 1000}"
            r = client.get(url, timeout=5.0)
            if r.status_code == 200:
                lst = ((r.json() or {}).get("data") or {}).get("list") or []
                for it in lst:
                    ts = int(_f(it.get("timestamp"))) // 1000
                    oc = _f(it.get("openInterest")) * mult
                    ou = _f(it.get("openInterestValue"))
                    if ts > 0 and oc > 0:
                        pts[ts] = {"time": ts, "oi_coin": round(oc, 2), "oi_usd": round(ou, 2)}
        elif venue == "htx" and interval in ("5m", "15m", "1h", "4h", "1d") and end_sec is None:
            iv_map = {"5m": "5min", "15m": "15min", "1h": "60min", "4h": "4hour", "1d": "1day"}
            r = client.get(
                f"https://api.hbdm.com/linear-swap-api/v1/swap_his_open_interest?contract_code={code}&period={iv_map[interval]}&amount_type=2&size=200",
                timeout=5.0,
            )
            if r.status_code == 200:
                for it in ((r.json() or {}).get("data") or {}).get("tick") or []:
                    ts = int(_f(it.get("ts"))) // 1000
                    oc, ou = _f(it.get("volume")), _f(it.get("value"))
                    if ts > 0 and oc > 0:
                        pts[ts] = {"time": ts, "oi_coin": round(oc, 2), "oi_usd": round(ou, 2)}
    except Exception:
        pass

    # Supplement from local Parquet OI history when native OI is absent or covers <60% of requested bars
    # (handles MEXC/KuCoin/Aster/Hyperliquid, Bitget 5m/15m deeper Parquet, 1m, AND left-panning via before_sec).
    # IMPORTANT: Only read this exact venue's OI (never mix multi-venue totals into a single-venue line!).
    need_parquet = (not pts) or (len(pts) < int(min(target_lim, 400) * 0.6))
    if need_parquet:
        try:
            now_s = int(time.time())
            ref_end_s = end_sec if end_sec is not None else now_s
            want_start_s = max(0, ref_end_s - sec * target_lim)
            hours = max(4, min(720, int((now_s - want_start_s) / 3600) + 2))
            gran = interval if interval in ("1m", "5m", "15m", "1h", "4h") else "4h"
            h = query_coin_oi_history(sym_u, hours=hours, granularity=gran, allowed_venues={venue})
            for p in h.get("points") or []:
                vd = (p.get("venues") or {}).get(venue)
                if not vd:
                    continue
                b_ts = (int(p["ts"]) // (sec * 1000)) * sec
                if end_sec is not None and b_ts > end_sec:
                    continue
                if b_ts in pts:
                    continue
                oc = _f(vd.get("oi_coin"))
                ou = _f(vd.get("oi_usd"))
                if b_ts > 0 and oc > 0:
                    pts[b_ts] = {"time": b_ts, "oi_coin": round(oc, 2), "oi_usd": round(ou, 2)}
        except Exception:
            pass

    # For 1m K-line on Binance/Bybit/OKX/Gate: supplement left-tail, right-tail (if 1m stopped), and gaps with 5m OI (N16)
    if interval == "1m" and venue in ("binance", "bybit", "okx", "gate"):
        ref_end = end_sec if end_sec is not None else int(time.time())
        target_start = ref_end - sec * limit
        earliest_1m = min(pts.keys()) if pts else (ref_end + 60)
        latest_1m = max(pts.keys()) if pts else 0
        if earliest_1m > target_start + 300 or latest_1m < ref_end - 360:
            try:
                import bisect

                need_5m = max(120, min(500, (limit // 5) + 20))
                supp_5m = _fetch_aligned_oi_series(
                    client, sym_u, venue, code, "5m", need_5m, allowed_venues, before_sec=end_sec
                )
                existing_1m = sorted(pts.keys())
                for op in supp_5m:
                    ot = int(op["time"])
                    if ot in pts:
                        continue
                    idx = bisect.bisect_left(existing_1m, ot)
                    near = (idx < len(existing_1m) and abs(existing_1m[idx] - ot) <= 300) or (
                        idx > 0 and abs(existing_1m[idx - 1] - ot) <= 300
                    )
                    if not near:
                        pts[ot] = op
            except Exception:
                pass

    # Append live real-time OI quote to the active rightmost candle bucket when unpaged so tail never lags 5m Parquet flush
    if end_sec is None and live_quote:
        live_oc = _f(live_quote.get("oiCoin"))
        live_ou = _f(live_quote.get("oiU"))
        live_px = _f(live_quote.get("last"))
        if live_oc <= 0 and live_ou > 0 and live_px > 0:
            live_oc = live_ou / live_px
        if live_ou <= 0 and live_oc > 0 and live_px > 0:
            live_ou = live_oc * live_px
        if live_oc > 0:
            cur_bucket = (int(time.time()) // sec) * sec
            pts[cur_bucket] = {"time": cur_bucket, "oi_coin": round(live_oc, 2), "oi_usd": round(live_ou, 2)}

    if end_sec is not None:
        pts = {t: v for t, v in pts.items() if t <= end_sec}

    return [pts[t] for t in sorted(pts.keys())]


def _fetch_aggregated_oi_series(
    client: httpx.Client,
    sym_u: str,
    clean_pmap: dict[str, dict[str, Any]],
    interval: str,
    limit: int,
    before_sec: int | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Fetch CoinGlass-style consistent multi-exchange aggregated OI aligned to K-line interval.

    Sums a consistent cohort of venues that expose deep native OI history (Binance/Bybit/OKX/Gate/HTX,
    plus Bitget V3 on 4h/1d) so there are zero step-jump artifacts when a venue lacks deep history.
    Returns (series, cohort_venue_ids).
    """
    sec = _KLINE_INTERVAL_SEC[interval]
    cand_vids = list(_DEEP_NATIVE_HIST_OI_VENUES)
    if interval in ("4h", "1d"):
        cand_vids.append("bitget")
    targets: list[tuple[str, str, dict[str, Any]]] = []
    for vid in cand_vids:
        q = clean_pmap.get(vid)
        if q and _f(q.get("last")) > 0 and q.get("code") and (_f(q.get("oiU")) > 0 or _f(q.get("oiCoin")) > 0):
            targets.append((vid, str(q["code"]), q))
    if not targets:
        return [], []

    per_venue: dict[str, dict[int, tuple[float, float]]] = {}
    allowed_set = set(clean_pmap.keys())
    with ThreadPoolExecutor(max_workers=min(5, len(targets))) as pool:
        futs = {
            pool.submit(
                _fetch_aligned_oi_series,
                client,
                sym_u,
                vid,
                code,
                interval,
                limit,
                allowed_set,
                before_sec,
                q,
            ): vid
            for vid, code, q in targets
        }
        for fut, vid in futs.items():
            try:
                ser = fut.result() or []
                if len(ser) >= 5:
                    bmap: dict[int, tuple[float, float]] = {}
                    for op in ser:
                        bt = (int(op["time"]) // sec) * sec
                        oc = _f(op.get("oi_coin"))
                        ou = _f(op.get("oi_usd"))
                        if bt > 0 and oc > 0:
                            bmap[bt] = (oc, ou)
                    if len(bmap) >= 5:
                        per_venue[vid] = bmap
            except Exception:
                pass

    if not per_venue:
        return [], []

    # Drop any venue whose history is notably shorter (<75% of max cohort count) so a 200-bar feed (e.g. HTX) never truncates a 1000-bar cohort
    max_cnt = max(len(m) for m in per_venue.values())
    cohort_vids = [vid for vid, m in per_venue.items() if len(m) >= max(5, int(max_cnt * 0.75))]
    if not cohort_vids:
        cohort_vids = list(per_venue.keys())

    # Union timeline across cohort; fill single-bucket jitter gaps from prev bucket within 2*sec
    all_ts = sorted({t for vid in cohort_vids for t in per_venue[vid].keys()})
    last_seen: dict[str, tuple[int, float, float]] = {}
    out: list[dict[str, Any]] = []
    max_stale = max(sec * 2, 900)
    for t in all_ts:
        tot_oc = 0.0
        tot_ou = 0.0
        ok = True
        for vid in cohort_vids:
            hit = per_venue[vid].get(t)
            if hit is not None:
                last_seen[vid] = (t, hit[0], hit[1])
                tot_oc += hit[0]
                tot_ou += hit[1]
            else:
                prev = last_seen.get(vid)
                if prev and (t - prev[0]) <= max_stale:
                    tot_oc += prev[1]
                    tot_ou += prev[2]
                else:
                    ok = False
                    break
        if ok and tot_oc > 0:
            out.append({"time": t, "oi_coin": round(tot_oc, 2), "oi_usd": round(tot_ou, 2)})

    # Sort cohort by live OI descending for clean display
    cohort_vids.sort(key=lambda v: -_f((clean_pmap.get(v) or {}).get("oiU")))
    return out, cohort_vids


def get_coin_klines(
    sym: str,
    interval: str = "15m",
    venue: str = "auto",
    limit: int = 1000,
    before: int | None = None,
    oi_scope: str = "venue",
) -> dict[str, Any]:
    """Fetch Exchange / CoinGlass-style perpetual OHLCV K-lines (minute-K & daily-K) + aligned OI series."""
    raw_sym = normalize_sym(sym)
    if not raw_sym or not is_valid_sym(raw_sym):
        raise LookupError(f"Unknown perpetual symbol: {sym}")
    sym_u = resolve_canonical_sym(raw_sym) or raw_sym
    iv = interval if interval in _KLINE_INTERVAL_SEC else "15m"
    iv_sec = _KLINE_INTERVAL_SEC[iv]
    lim = max(30, min(1500, int(limit)))
    fetch_lim = next((b for b in (120, 300, 1000, 1500) if b >= lim), 1500)
    kline_venues_supported = ("binance", "bybit", "okx", "gate", "bitget", "mexc", "kucoin", "hyperliquid", "aster")
    req_venue = (venue or "auto").lower().strip()
    if req_venue != "auto" and req_venue not in kline_venues_supported:
        raise ValueError(f"Unsupported venue: {req_venue[:24]}")
    eff_oi_scope = "all" if str(oi_scope or "venue").lower().strip() == "all" else "venue"
    before_s = (int(before) // iv_sec) * iv_sec if (before is not None and int(before) > 0) else None

    state = get_full_live_state(focus_sym=sym_u)
    sym_u = resolve_canonical_sym(sym_u) or sym_u
    all_perp = state.get("perp") or {}
    if all_perp and sym_u not in all_perp:
        raise LookupError(f"Unknown perpetual symbol: {sym_u}")

    cache_key = (sym_u, req_venue, iv, fetch_lim, before_s or 0, eff_oi_scope)
    now = time.time()
    ttl = 300.0 if before_s is not None else _KLINE_CACHE_TTL.get(iv, 15.0)
    cached = _KLINE_CACHE.get_entry(cache_key)
    if cached and (now - cached[0]) < ttl:
        res_c = cached[1]
        if lim < len(res_c.get("candles") or []):
            out_c = dict(res_c)
            sliced = res_c["candles"][-lim:]
            lo_t, hi_t = sliced[0]["time"], sliced[-1]["time"]
            out_c["candles"] = sliced
            out_c["oi_series"] = [op for op in (res_c.get("oi_series") or []) if lo_t <= op["time"] <= hi_t]
            out_c["count"] = len(sliced)
            out_c["earliest_ts"] = lo_t
            out_c["latest_ts"] = hi_t
            return out_c
        return res_c

    raw_pmap = dict(all_perp.get(sym_u) or {})
    clean_pmap, _ = filter_consistent_perp_venues(raw_pmap, OI_VENUES)

    avail: list[dict[str, Any]] = []
    for vid in kline_venues_supported:
        q = clean_pmap.get(vid)
        if q and _f(q.get("last")) > 0 and q.get("code"):
            avail.append(
                {
                    "venue": vid,
                    "name": VENUE_NAMES.get(vid, vid),
                    "code": str(q.get("code")),
                    "oi_usd": round(_f(q.get("oiU")), 2),
                    "vol_24h_usd": round(_f(q.get("vol24hU")), 2),
                    "last": _f(q.get("last")),
                    "has_native_oi_hist": vid in _NATIVE_HIST_OI_VENUES,
                }
            )
    avail.sort(key=lambda x: (-x["oi_usd"], -x["vol_24h_usd"]))

    # Never silently switch to another venue when caller explicitly selected req_venue (N14)
    if req_venue != "auto":
        try_order = [x for x in avail if x["venue"] == req_venue]
    else:
        try_order = list(avail)

    # Also support direct symbol fallback ONLY for auto mode if coin isn't in current snapshot yet
    if not try_order and req_venue == "auto":
        try_order = [
            {"venue": "binance", "name": "Binance", "code": f"{sym_u}USDT", "oi_usd": 0.0, "has_native_oi_hist": True},
            {"venue": "bybit", "name": "Bybit", "code": f"{sym_u}USDT", "oi_usd": 0.0, "has_native_oi_hist": True},
            {"venue": "gate", "name": "Gate", "code": f"{sym_u}_USDT", "oi_usd": 0.0, "has_native_oi_hist": True},
            {"venue": "mexc", "name": "MEXC", "code": f"{sym_u}_USDT", "oi_usd": 0.0, "has_native_oi_hist": False},
        ]

    proxy_url = get_settings().crypto_proxy_url
    chosen: dict[str, Any] | None = None
    candles: list[dict[str, Any]] = []
    oi_series: list[dict[str, Any]] = []
    oi_cohort_vids: list[str] = []
    actual_oi_scope = eff_oi_scope
    allowed_set = set(clean_pmap.keys()) if clean_pmap else None
    fetch_error = False
    venue_unavailable = (req_venue != "auto") and not try_order

    if try_order:
        with _make_client(proxy_url, timeout=8.5) as client:
            for cand in try_order:
                try:
                    bars = _fetch_venue_klines(client, cand["venue"], cand["code"], iv, fetch_lim, before_sec=before_s)
                    if bars:
                        chosen = cand
                        candles = bars
                        if eff_oi_scope == "all" and clean_pmap:
                            agg_ser, agg_vids = _fetch_aggregated_oi_series(
                                client, sym_u, clean_pmap, iv, fetch_lim, before_sec=before_s
                            )
                            if len(agg_ser) >= 2:
                                oi_series = agg_ser
                                oi_cohort_vids = agg_vids
                                actual_oi_scope = "all"
                            else:
                                oi_series = _fetch_aligned_oi_series(
                                    client, sym_u, cand["venue"], cand["code"], iv, fetch_lim, allowed_set,
                                    before_sec=before_s, live_quote=clean_pmap.get(cand["venue"]),
                                )
                                oi_cohort_vids = [cand["venue"]]
                                actual_oi_scope = "venue"
                        else:
                            oi_series = _fetch_aligned_oi_series(
                                client, sym_u, cand["venue"], cand["code"], iv, fetch_lim, allowed_set,
                                before_sec=before_s, live_quote=clean_pmap.get(cand["venue"]),
                            )
                            oi_cohort_vids = [cand["venue"]]
                            actual_oi_scope = "venue"
                        fetch_error = False
                        break
                except Exception as exc:
                    fetch_error = True
                    logger.debug("Kline fetch err (%s %s %s): %s", sym_u, cand["venue"], iv, exc)
                    continue
        if not candles and req_venue != "auto":
            venue_unavailable = True

    # Trim oi_series strictly to candle time window & fill missing oi_usd from close (N16)
    if candles and oi_series:
        c_lo, c_hi = candles[0]["time"], candles[-1]["time"]
        oi_series = [op for op in oi_series if c_lo <= op["time"] <= c_hi]
        c_by_t = {b["time"]: b["close"] for b in candles}
        for op in oi_series:
            if op.get("oi_usd", 0) <= 0 and op["time"] in c_by_t:
                op["oi_usd"] = round(op["oi_coin"] * c_by_t[op["time"]], 2)

    chosen_vid = chosen["venue"] if chosen else (req_venue if req_venue != "auto" else "")
    deep_hist_venues = [v["venue"] for v in avail if v["venue"] in ("binance", "bybit", "okx", "gate")]
    native_hist_venues = deep_hist_venues + [v["venue"] for v in avail if v.get("has_native_oi_hist") and v["venue"] not in deep_hist_venues]
    venue_has_native = chosen_vid in _NATIVE_HIST_OI_VENUES
    cohort_names = [VENUE_NAMES.get(v, v) for v in oi_cohort_vids]

    def _build_oi_meta(c_list: list[dict[str, Any]], o_list: list[dict[str, Any]]) -> dict[str, Any]:
        c_pct = round(min(100.0, (len(o_list) / len(c_list)) * 100.0), 1) if c_list else 0.0
        c_hrs = round((o_list[-1]["time"] - o_list[0]["time"]) / 3600.0, 1) if len(o_list) >= 2 else 0.0
        if actual_oi_scope == "all" and cohort_names:
            note = f"多所一致聚合 ({'+'.join(cohort_names)}) · 覆盖 {c_pct:.0f}%"
        elif venue_has_native:
            note = f"官方历史 OI · 覆盖 {c_pct:.0f}%"
        else:
            v_nm = VENUE_NAMES.get(chosen_vid, chosen_vid.upper())
            hint = "，可点「多所聚合」或切 " + "/".join(VENUE_NAMES.get(v, v) for v in native_hist_venues[:2]) + " 看完整历史" if native_hist_venues else ""
            note = f"本地录制 {c_hrs:.0f}h（{v_nm} 无公开历史OI接口{hint}）"
        return {
            "scope": actual_oi_scope,
            "requested_scope": eff_oi_scope,
            "venue_has_native_hist": venue_has_native,
            "native_hist_venues": native_hist_venues,
            "cohort_venues": oi_cohort_vids,
            "cohort_names": cohort_names,
            "coverage_pct": c_pct,
            "covered_hours": c_hrs,
            "source_note": note,
        }

    oi_meta = _build_oi_meta(candles, oi_series)

    # Estimate whether earlier bars still exist on the chosen venue (N15)
    venue_cap = {
        "binance": min(fetch_lim, 1500),
        "aster": min(fetch_lim, 1500),
        "bybit": min(fetch_lim, 1500),
        "gate": min(fetch_lim, 950 if before_s is not None else 1500),
        "bitget": min(fetch_lim, 1000),
        "okx": min(fetch_lim, 1200),
        "mexc": min(fetch_lim, 1500),
        "kucoin": min(fetch_lim, 1000),
        "hyperliquid": min(fetch_lim, 1500),
    }
    expected_min = max(30, int(venue_cap.get(chosen_vid, min(fetch_lim, 200)) * 0.80))
    has_more = (
        bool(candles)
        and not fetch_error
        and not venue_unavailable
        and (len(candles) >= expected_min)
        and (before_s is None or candles[0]["time"] < before_s)
    )

    res = {
        "sym": sym_u,
        "interval": iv,
        "venue": chosen_vid,
        "venue_name": chosen["name"] if chosen else (VENUE_NAMES.get(req_venue, req_venue) if req_venue != "auto" else ""),
        "code": chosen["code"] if chosen else "",
        "available_venues": avail,
        "count": len(candles),
        "earliest_ts": candles[0]["time"] if candles else None,
        "latest_ts": candles[-1]["time"] if candles else None,
        "has_more": has_more,
        "fetch_error": fetch_error,
        "venue_unavailable": venue_unavailable,
        "before": before_s,
        "candles": candles,
        "oi_series": oi_series,
        "oi_meta": oi_meta,
        "ts_utc_ms": int(time.time() * 1000),
    }
    if candles and not fetch_error and not venue_unavailable:
        _KLINE_CACHE.set(cache_key, res, ttl=ttl, ts=now)
    if lim < len(candles):
        out_res = dict(res)
        sliced = candles[-lim:]
        lo_t, hi_t = sliced[0]["time"], sliced[-1]["time"]
        sliced_oi = [op for op in oi_series if lo_t <= op["time"] <= hi_t]
        out_res["candles"] = sliced
        out_res["oi_series"] = sliced_oi
        out_res["oi_meta"] = _build_oi_meta(sliced, sliced_oi)
        out_res["count"] = len(sliced)
        out_res["earliest_ts"] = lo_t
        out_res["latest_ts"] = hi_t
        return out_res
    return res
