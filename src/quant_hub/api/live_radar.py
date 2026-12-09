"""Real-Time Multi-Exchange Quote, Spread, Watchlist & Single-Coin Quant Dossier Engine.

Capabilities:
1. Default Core View (`/v1/live/radar`):
   Streams only the compact 25 core coins + user's custom Watchlist + on-demand searched coins
   so the browser never bloats with 700+ rows by default.
2. Full-Market In-Memory Live Index (`750+` coins across 12 CEX & DEX venues):
   Refreshed in the background every 2.5s so searching ANY coin in the crypto universe loads
   live multi-venue Bid1/Ask1/OI/Vol/Funding in < 2ms on-demand.
3. Custom Watchlist & Single-Coin All-Dimension Quant Dossier (`/v1/live/universe`, `/v1/live/watchlist`, `/v1/live/dossier`):
   Combines live 12-venue execution & OI concentration with NAS Data Lake Parquet history:
   - Genesis date, ATH & ATH drawdown %, 52-week high/low & percentile bar
   - 7D / 30D / 90D returns, 30D annualized realized volatility (RV30), same-venue RVOL multiple
   - Binance 5m Top-Trader Position L/S, Global Retail Account L/S, Taker Buy/Sell ratio
   - 30D average funding rate & 90D cumulative funding carry %
   - 2025-10-11 Flash Crash real 1m max drawdown %, wick low & 24h recovery %
   - Per-exchange Data Lake 1d / 1m / Crash-L2 inventory & 30-day daily OHLCV sparkline.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor, as_completed, wait as cf_wait
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pyarrow.compute as pc
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.api.alert_engine import (
    MAJORS,
    STABLE_FEE_BPS,
    build_feishu_card,
    compute_perp_roundtrip_net,
    evaluate_market_alerts,
    get_active_alerts,
    load_alert_config,
    public_alert_config,
    save_alert_config,
    send_feishu_card,
)

logger = logging.getLogger("live_radar")

CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
MANIFEST_PATH = Path(__file__).resolve().parents[1] / "collectors" / "crypto_universe_manifest.json"

CORE_COINS: list[dict[str, Any]] = [
    {"sym": "BTC", "dec": 2},
    {"sym": "ETH", "dec": 2},
    {"sym": "SOL", "dec": 3},
    {"sym": "XRP", "dec": 4},
    {"sym": "BNB", "dec": 2},
    {"sym": "DOGE", "dec": 5},
    {"sym": "SUI", "dec": 4},
    {"sym": "HYPE", "dec": 3},
    {"sym": "PEPE", "dec": 8, "mult1000": True},
    {"sym": "ADA", "dec": 4},
    {"sym": "LINK", "dec": 3},
    {"sym": "AVAX", "dec": 3},
    {"sym": "TAO", "dec": 2},
    {"sym": "UNI", "dec": 3},
    {"sym": "AAVE", "dec": 2},
    {"sym": "NEAR", "dec": 4},
    {"sym": "LTC", "dec": 2},
    {"sym": "BCH", "dec": 2},
    {"sym": "ENA", "dec": 4},
    {"sym": "ONDO", "dec": 4},
    {"sym": "ARB", "dec": 4},
    {"sym": "JUP", "dec": 4},
    {"sym": "WIF", "dec": 4},
    {"sym": "BONK", "dec": 8, "mult1000": True},
    {"sym": "SHIB", "dec": 8, "mult1000": True},
]

CORE_COIN_MAP = {c["sym"]: c for c in CORE_COINS}
MULT1000_BASES = {"PEPE", "BONK", "SHIB", "FLOKI", "LUNC", "XEC", "SATS", "RATS", "CAT", "CHEEMS", "MOG", "WHY"}
DEFAULT_WATCHLIST = ["BTC", "ETH", "SOL", "HYPE", "PEPE"]

VENUE_META: list[dict[str, Any]] = [
    {"id": "binance", "name": "Binance", "kind": "CEX永续", "feeBps": 4.0, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "okx", "name": "OKX", "kind": "CEX永续", "feeBps": 5.0, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "bitget", "name": "Bitget", "kind": "CEX永续", "feeBps": 6.0, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "mexc", "name": "MEXC", "kind": "CEX永续", "feeBps": 2.0, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "bybit", "name": "Bybit", "kind": "CEX永续", "feeBps": 5.5, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "hyperliquid", "name": "Hyperliquid", "kind": "链上永续", "feeBps": 3.5, "core": True, "hasOi": True, "quoteCcy": "USDC"},
    {"id": "aster", "name": "Aster", "kind": "链上永续", "feeBps": 3.5, "core": True, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "gate", "name": "Gate", "kind": "CEX永续", "feeBps": 5.0, "core": False, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "kucoin", "name": "KuCoin", "kind": "CEX永续", "feeBps": 6.0, "core": False, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "bingx", "name": "BingX", "kind": "CEX永续", "feeBps": 5.0, "core": False, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "htx", "name": "HTX", "kind": "CEX永续", "feeBps": 5.0, "core": False, "hasOi": True, "quoteCcy": "USDT"},
    {"id": "coinbase", "name": "Coinbase", "kind": "CEX美金现货", "feeBps": 6.0, "core": False, "hasOi": False, "quoteCcy": "USD"},
    {"id": "deribit", "name": "Deribit", "kind": "期权/永续", "feeBps": 5.0, "core": False, "hasOi": True, "quoteCcy": "USDC"},
    {"id": "dydx", "name": "dYdX v4", "kind": "链上订单簿", "feeBps": 5.0, "core": False, "hasOi": True, "quoteCcy": "USDC"},
    {"id": "uniswap", "name": "Uniswap", "kind": "EVM池子", "feeBps": 5.0, "core": False, "hasOi": False, "quoteCcy": "USD"},
    {"id": "pancake", "name": "PancakeSwap", "kind": "BSC池子", "feeBps": 5.0, "core": False, "hasOi": False, "quoteCcy": "USDT"},
    {"id": "solana", "name": "Solana DEX", "kind": "Solana池子", "feeBps": 4.0, "core": False, "hasOi": False, "quoteCcy": "USDC"},
]

STABLECOIN_META: dict[str, dict[str, Any]] = {
    "USDT": {"name": "Tether USD", "rank": 3, "featured": True},
    "USDC": {"name": "USD Coin", "rank": 5, "featured": True},
    "USD1": {"name": "World Liberty USD", "rank": 35, "featured": True},
    "USDGO": {"name": "OSL / Anchorage USDGO", "rank": 90, "featured": True},
    "FDUSD": {"name": "First Digital USD", "rank": 44, "featured": True},
    "RLUSD": {"name": "Ripple USD", "rank": 72, "featured": True},
    "USDE": {"name": "Ethena USDe", "rank": 20, "featured": True},
    "USDG": {"name": "Global Dollar", "rank": 85, "featured": False},
    "PYUSD": {"name": "PayPal USD", "rank": 68, "featured": False},
    "USDS": {"name": "Sky USDS", "rank": 25, "featured": False},
    "DAI": {"name": "Maker DAI", "rank": 30, "featured": False},
    "TUSD": {"name": "TrueUSD", "rank": 150, "featured": False},
    "USDD": {"name": "USDD", "rank": 155, "featured": False},
    "BFUSD": {"name": "Binance BFUSD", "rank": 160, "featured": False},
    "U": {"name": "United Stables U", "rank": 165, "featured": False},
}
_FEISHU_LAST_SENT: dict[str, float] = {}

_CACHE_LOCK = threading.Lock()
_FULL_STATE: dict[str, Any] = {
    "ts_utc_ms": 0,
    "perp": {},          # {SYM: {venue_id: quote_dict}} across ALL 750+ market coins!
    "spot": {},          # {SYM: {venue_id: quote_dict}} across ALL 750+ market coins!
    "venue_totals": {},
    "stable_monitor": [],
    "active_alerts": [],
}
_DEX_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_STATIC_MULT_CACHE: dict[str, Any] = {
    "ts": 0.0,
    "okx_ctval": {},
    "mexc_csize": {},
    "binance_oi": {},
    "binance_oi_ts": 0.0,
    "binance_oi_cursor": 0,
    "binance_funding_interval": {},
    "binance_funding_info_ts": 0.0,
    "binance_ban_until": 0.0,
    "binance_market_ts": 0.0,
    "binance_bt_map": {},
    "binance_t24_list": [],
    "binance_pi_map": {},
    "binance_spot_ts": 0.0,
    "binance_spot": {},
    "binance_tradfi_ts": 0.0,
    "binance_tradfi_syms": set(),
    "gate_contracts_ts": 0.0,
    "gate_funding_interval": {},
    "bitget_funding_ts": 0.0,
    "bitget_funding_interval": {},
    "bitget_next_funding": {},
    "mexc_funding_ts": 0.0,
    "mexc_funding_interval": {},
    "mexc_next_funding": {},
    "okx_funding_ts": 0.0,
    "okx_funding_map": {},
    "aster_funding_ts": 0.0,
    "aster_funding_interval": {},
    "htx_contract_ts": 0.0,
    "htx_funding_interval": {},
    "htx_contract_size": {},
    "binance_sweep_rounds": 0,
    "binance_expected_oi_cnt": 0,
    "bingx_oi": {},
    "bingx_oi_ts": 0.0,
    "bingx_oi_cursor": 0,
    "bingx_sweep_rounds": 0,
    "bingx_expected_oi_cnt": 0,
    "bingx_market_ts": 0.0,
    "bingx_tk_list": [],
    "bingx_pm_map": {},
    "htx_cache_ts": 0.0,
    "htx_cache": None,
    "aster_oi": {},
    "aster_oi_ts": 0.0,
    "aster_oi_cursor": 0,
    "aster_sweep_rounds": 0,
    "aster_expected_oi_cnt": 0,
    "aster_market_ts": 0.0,
    "aster_t24_list": [],
    "aster_pm_map": {},
    "aster_bt_map": {},
    "rank_map": {},
}
_WATCHLIST_LOCK = threading.Lock()
_POLLING_OI_PERSIST_LOCK = threading.Lock()
_POLLING_OI_PERSIST_TS = 0.0
_POLLING_OI_WARMED_FROM_DISK = False
_PROCESS_START_MONO = time.monotonic()
_PREV_ALIAS_MAP: dict[str, str] = {}

# Standardized per-venue OI methodology registry (all venues normalized to standard single-sided OI)
VENUE_OI_META: dict[str, dict[str, Any]] = {
    "binance": {"raw_field": "openInterest", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "markPrice", "hist_api": True},
    "okx": {"raw_field": "oiCcy / oiUsd", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "markPx", "hist_api": True},
    "bybit": {"raw_field": "singleOpenInterest / singleOpenInterestValue", "raw_sidedness": "single (fallback openInterest*0.5)", "normalized": "single", "unit": "coin * mult", "price_ref": "markPrice", "hist_api": True},
    "gate": {"raw_field": "total_size * 0.5 (== contracts.position_size)", "raw_sidedness": "double -> single (x0.5)", "normalized": "single", "unit": "contracts * quanto_multiplier * 0.5", "price_ref": "mark_price", "hist_api": True},
    "bitget": {"raw_field": "holdingAmount", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "markPrice", "hist_api": False},
    "kucoin": {"raw_field": "openInterest * multiplier", "raw_sidedness": "single", "normalized": "single", "unit": "contracts * multiplier", "price_ref": "markPrice", "hist_api": False},
    "mexc": {"raw_field": "holdVol * contractSize", "raw_sidedness": "single", "normalized": "single", "unit": "contracts * contractSize", "price_ref": "fairPrice", "hist_api": False},
    "htx": {"raw_field": "swap_open_interest.amount / value", "raw_sidedness": "single", "normalized": "single", "unit": "coin / usd", "price_ref": "implied_price", "hist_api": True},
    "bingx": {"raw_field": "openInterest (USD)", "raw_sidedness": "single", "normalized": "single", "unit": "usd / markPrice", "price_ref": "markPrice", "hist_api": False},
    "aster": {"raw_field": "openInterest", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "markPrice", "hist_api": False},
    "hyperliquid": {"raw_field": "openInterest", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "oraclePx", "hist_api": False},
    "deribit": {"raw_field": "open_interest", "raw_sidedness": "single", "normalized": "single", "unit": "usd / coin", "price_ref": "last", "hist_api": False},
    "dydx": {"raw_field": "openInterest", "raw_sidedness": "single", "normalized": "single", "unit": "coin * mult", "price_ref": "oraclePrice", "hist_api": False},
}

# Explicit venue+contract identity overrides to isolate colliding same-ticker assets (P0-2)
VENUE_ASSET_IDENTITY_MAP: dict[tuple[str, str], str] = {
    # Gensyn (ticker AI on OKX/Bitget/MEXC/KuCoin) vs Sleepless AI (ticker AI on Binance/Gate/HTX)
    ("okx", "AI-USDT-SWAP"): "AIGENSYN",
    ("okx", "AI-USDT"): "AIGENSYN",
    ("bitget", "AIUSDT"): "AIGENSYN",
    ("mexc", "AIUSDT"): "AIGENSYN",
    ("kucoin", "AI-USDT"): "AIGENSYN",
    # Hyperliquid native meme token PURR (~$0.05) vs NASDAQ stock PURR (~$7.2 on OKX/Bybit/Bitget/Gate/KuCoin/HTX/BingX)
    ("hyperliquid", "PURR-USDC"): "PURRHL",
    # Gate lists Caterpillar stock under CAT_USDT (~$566) without 1000CAT crypto collision
    ("gate", "CAT_USDT"): "CATSTK",
    # Definitive (EDGE on Coinbase/Gate Base ~$0.063) vs edgeX (EDGE on Binance/OKX/Bybit/Bitget/MEXC/KuCoin ~$0.154)
    ("coinbase", "EDGE-USD"): "EDGEDEFINITIVE",
    ("gate", "EDGE_USDT"): "EDGEDEFINITIVE",
    # Superform/other Base UP (~$0.034 on Coinbase/KuCoin) vs Unitas UP (~$0.156 on OKX/Gate/MEXC/Binance Alpha BSC)
    ("coinbase", "UP-USD"): "UPSUPERFORM",
    ("kucoin", "UP-USDT"): "UPSUPERFORM",
    # Verified cross-asset collisions between crypto perps and tokenized stocks (2026-12-08 audit)
    # OKX BB-USDT-SWAP is BlackBerry equity perp (~$10.3) vs BounceBit crypto (~$0.0047)
    ("okx", "BB-USDT-SWAP"): "BBX",
    # OKX/Bybit ON perps are ON Semiconductor equity (~$64.7) vs Orochi crypto (~$0.075)
    ("okx", "ON-USDT-SWAP"): "ONSTK",
    ("bybit", "ONUSDT"): "ONSTK",
    # Bitget BPUSDT perp is BP plc equity (~$44.3) vs crypto BP (~$0.64)
    ("bitget", "BPUSDT"): "BPSTK",
}
# Spot-only overrides so identical perp codes on Bitget are never affected if Bitget lists the main perp asset
VENUE_SPOT_IDENTITY_MAP: dict[tuple[str, str], str] = {
    ("bitget", "UPUSDT"): "UPSUPERFORM",
    ("bitget", "RONUSDT"): "RONBITGET",
    ("bitget", "RTUSDT"): "RTBITGET",
    # Gate/Bybit ELON is Aptos Echelon (~$0.020) vs MEXC Dogelon Mars (~$1.35e-8)
    ("gate", "ELON_USDT"): "ELONECHELON",
    ("bybit", "ELONUSDT"): "ELONECHELON",
    # Bitget/KuCoin/MEXC ACN spot (~$0.0022 crypto) vs Accenture stock ACN perps (~$248)
    ("bitget", "ACNUSDT"): "ACNCRYPTO",
    ("kucoin", "ACN-USDT"): "ACNCRYPTO",
    ("mexc", "ACNUSDT"): "ACNCRYPTO",
}
VENUE_DW_IDENTITY_MAP: dict[tuple[str, str], str] = {
    ("okx", "AI"): "AIGENSYN",
    ("bitget", "AI"): "AIGENSYN",
    ("mexc", "AI"): "AIGENSYN",
    ("kucoin", "AI"): "AIGENSYN",
    ("gate", "EDGE"): "EDGEDEFINITIVE",
    ("gate", "EDGEX"): "EDGE",
    ("bitget", "UP"): "UPSUPERFORM",
    ("kucoin", "UP"): "UPSUPERFORM",
    ("htx", "UP"): "UPSUPERFORM",
    ("binance", "RON"): "RONFIAT",
    ("binance", "RONIN"): "RON",
    ("bitget", "RON"): "RONBITGET",
    ("bitget", "RONIN"): "RON",
    ("kucoin", "RONIN"): "RON",
    ("bitget", "RT"): "RTBITGET",
    ("gate", "ELON"): "ELONECHELON",
    ("bybit", "ELON"): "ELONECHELON",
    ("bitget", "ACN"): "ACNCRYPTO",
    ("kucoin", "ACN"): "ACNCRYPTO",
    ("mexc", "ACN"): "ACNCRYPTO",
}
ASSET_IDENTITY_SPECS: dict[str, dict[str, Any]] = {
    "AIGENSYN": {
        "display_ticker": "AI",
        "friendly_name": "Gensyn (AI)",
        "expected_name_tokens": ("gensyn",),
        "expected_chains": ("gensyn", "ethereum"),
    },
    "AI": {
        "display_ticker": "AI",
        "friendly_name": "Sleepless AI",
        "expected_name_tokens": ("sleepless",),
        "expected_chains": ("bsc",),
    },
    "PURRHL": {
        "display_ticker": "PURR",
        "friendly_name": "Purr (Hyperliquid)",
        "expected_name_tokens": ("purr",),
        "expected_chains": ("hyperliquid",),
    },
    "EDGE": {
        "display_ticker": "EDGE",
        "friendly_name": "edgeX (EDGE)",
        "expected_name_tokens": ("edgex",),
        "expected_chains": ("ethereum", "bsc"),
    },
    "UP": {
        "display_ticker": "UP",
        "friendly_name": "Unitas (UP)",
        "expected_name_tokens": ("unitas",),
        "expected_chains": ("bsc",),
    },
    "ACE": {
        "display_ticker": "ACE",
        "friendly_name": "Fusionist (ACE)",
        "expected_name_tokens": ("fusionist", "ace"),
        "expected_chains": ("endurance", "bsc"),
    },
}


def normalize_sym(sym: str, max_len: int = 24) -> str:
    """Unicode-safe symbol normalizer preserving ASCII & CJK/Unicode tickers (e.g. 币安人生, EVAA, AIGENSYN)."""
    raw = str(sym or "").strip().upper()
    if not raw:
        return ""
    return "".join(ch for ch in raw if ch.isalnum())[:max_len]


def is_valid_sym(sym: str, max_len: int = 24) -> bool:
    s = str(sym or "").strip()
    return bool(s) and len(s) <= max_len and all(ch.isalnum() for ch in s)


def resolve_venue_asset_key(venue: str, code: str, base_sym: str, market: str = "perp") -> str:
    """Map (venue, contract/pair code) to isolated canonical asset key when exchanges list different assets under one ticker."""
    vid = str(venue or "").lower().strip()
    c_u = str(code or "").upper().strip()
    if market == "spot" and (vid, c_u) in VENUE_SPOT_IDENTITY_MAP:
        return VENUE_SPOT_IDENTITY_MAP[(vid, c_u)]
    if (vid, c_u) in VENUE_ASSET_IDENTITY_MAP:
        return VENUE_ASSET_IDENTITY_MAP[(vid, c_u)]
    return normalize_sym(base_sym)


def resolve_dw_asset_key(venue: str, raw_sym: str) -> str:
    vid = str(venue or "").lower().strip()
    s_u = normalize_sym(raw_sym)
    if (vid, s_u) in VENUE_DW_IDENTITY_MAP:
        return VENUE_DW_IDENTITY_MAP[(vid, s_u)]
    if s_u in _VERIFIED_CJK_SYMBOL_ALIASES:
        return _VERIFIED_CJK_SYMBOL_ALIASES[s_u]
    return s_u


def resolve_venue_dw_query_ticker(venue: str, canonical_sym: str, raw_ticker: str = "") -> str:
    """Return the exchange-specific DW currency code that resolves to canonical_sym, or '' if venue holds a different asset."""
    vid = str(venue or "").lower().strip()
    c_u = normalize_sym(canonical_sym)
    if not vid or not c_u:
        return ""
    for (m_vid, m_raw), m_canon in VENUE_DW_IDENTITY_MAP.items():
        if m_vid == vid and m_canon == c_u:
            return m_raw
    # Check live venue state first: if the venue already lists this canonical sym under a specific ticker, use its own code stem
    with _CACHE_LOCK:
        live_p = ((_FULL_STATE.get("perp") or {}).get(c_u) or {}).get(vid)
        live_s = ((_FULL_STATE.get("spot") or {}).get(c_u) or {}).get(vid)
    for live_q in (live_s, live_p):
        if isinstance(live_q, dict) and live_q.get("code"):
            raw_code = str(live_q["code"]).upper()
            for suf in ("-USDT-SWAP", "-USD-SWAP", "_USDT", "-USDT", "USDTM", "USDT"):
                if raw_code.endswith(suf) and len(raw_code) > len(suf):
                    stem = raw_code[: -len(suf)]
                    stem_base, _ = _split_symbol_mult(stem)
                    if stem_base and resolve_dw_asset_key(vid, stem_base) == c_u:
                        return stem_base
                    break
    r_u = normalize_sym(raw_ticker) if raw_ticker else c_u
    if r_u and resolve_dw_asset_key(vid, r_u) == c_u:
        return r_u
    if resolve_dw_asset_key(vid, c_u) == c_u:
        return c_u
    return ""


def update_cached_funding_interval(venue: str, code: str, interval_h: float | None, next_ms: int = 0) -> None:
    """Share funding interval discoveries from single-coin detail calls into the global overview/radar cache (M2)."""
    vid = str(venue or "").lower().strip()
    c_s = str(code or "").strip()
    if not vid or not c_s or interval_h is None:
        return
    try:
        iv = float(interval_h)
    except Exception:
        return
    if not (math.isfinite(iv) and 0.0 < iv <= 24.0):
        return
    if vid == "bitget":
        _STATIC_MULT_CACHE["bitget_funding_interval"][c_s] = iv
        if next_ms > 0:
            _STATIC_MULT_CACHE["bitget_next_funding"][c_s] = int(next_ms)
    elif vid == "mexc":
        _STATIC_MULT_CACHE["mexc_funding_interval"][c_s] = iv
        if next_ms > 0:
            _STATIC_MULT_CACHE["mexc_next_funding"][c_s] = int(next_ms)
    elif vid == "gate":
        _STATIC_MULT_CACHE["gate_funding_interval"][c_s] = iv
    elif vid == "binance":
        _STATIC_MULT_CACHE["binance_funding_interval"][c_s] = iv
    elif vid == "aster":
        _STATIC_MULT_CACHE["aster_funding_interval"][c_s] = iv
    elif vid == "htx":
        _STATIC_MULT_CACHE["htx_funding_interval"][c_s] = iv
    elif vid == "bingx":
        _STATIC_MULT_CACHE.setdefault("bingx_funding_interval", {})[c_s] = iv
    elif vid == "okx":
        cur = _STATIC_MULT_CACHE["okx_funding_map"].get(c_s)
        if isinstance(cur, dict):
            cur["fundingIntervalH"] = iv
            if next_ms > 0:
                cur["nextFundingMs"] = int(next_ms)


def _polling_oi_cache_path() -> Path:
    return get_settings().meta_dir / "polling_oi_cache.json"


def _load_persisted_polling_oi_cache() -> int:
    """Warm-start polling OI caches (Binance/BingX/Aster) from disk while preserving original timestamps (M5)."""
    global _POLLING_OI_WARMED_FROM_DISK
    if _POLLING_OI_WARMED_FROM_DISK:
        return 0
    with _POLLING_OI_PERSIST_LOCK:
        if _POLLING_OI_WARMED_FROM_DISK:
            return 0
        _POLLING_OI_WARMED_FROM_DISK = True
        p = _polling_oi_cache_path()
        if not p.exists():
            return 0
        try:
            raw = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            return 0
        if not isinstance(raw, dict):
            return 0
        now = time.time()
        loaded = 0
        for key in ("binance_oi", "bingx_oi", "aster_oi"):
            src = raw.get(key)
            if not isinstance(src, dict):
                continue
            dst = _STATIC_MULT_CACHE[key]
            for sym_code, ent in src.items():
                if not isinstance(ent, dict):
                    continue
                ts = _f(ent.get("ts"))
                val = ent.get("val")
                if val is None or ts <= 0 or (now - ts) > 3600.0 or (now - ts) < -60.0:
                    continue
                try:
                    vf = float(val)
                except Exception:
                    continue
                if not (math.isfinite(vf) and vf >= 0.0):
                    continue
                if sym_code not in dst:
                    dst[str(sym_code)] = {"val": vf, "ts": ts, "status": "ok", "reason": ""}
                    loaded += 1
        if loaded:
            logger.info("Warm-loaded %d polling OI cache entries from disk", loaded)
        return loaded


def _persist_polling_oi_cache_if_due(now: float) -> None:
    """Persist fresh polling OI observations every 60s so restarts keep continuity without fabricating freshness (M5)."""
    global _POLLING_OI_PERSIST_TS
    if (now - _POLLING_OI_PERSIST_TS) < 60.0:
        return
    with _POLLING_OI_PERSIST_LOCK:
        if (now - _POLLING_OI_PERSIST_TS) < 60.0:
            return
        _POLLING_OI_PERSIST_TS = now
        payload: dict[str, Any] = {"saved_at": now}
        total = 0
        for key in ("binance_oi", "bingx_oi", "aster_oi"):
            src = _STATIC_MULT_CACHE.get(key) or {}
            slim: dict[str, dict[str, float]] = {}
            for sym_code, ent in list(src.items()):
                if not isinstance(ent, dict):
                    continue
                ts = _f(ent.get("ts"))
                val = ent.get("val")
                if val is not None and ts > 0 and (now - ts) <= 3600.0:
                    try:
                        vf = float(val)
                        if math.isfinite(vf) and vf >= 0.0:
                            slim[str(sym_code)] = {"val": vf, "ts": ts}
                    except Exception:
                        continue
                if len(slim) >= 1200:
                    break
            payload[key] = slim
            total += len(slim)
        if total == 0:
            return
        try:
            p = _polling_oi_cache_path()
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.parent / f"{p.name}.tmp.{os.getpid()}.{threading.get_ident()}"
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, p)
        except Exception as exc:
            logger.debug("Polling OI cache persist skipped: %s", exc)


def get_oi_warmup_status(now: float | None = None) -> dict[str, Any]:
    """Report polling-venue warmup readiness so overview shows '数据预热中' before initial sweeps cover the market (M5)."""
    now_t = time.time() if now is None else float(now)
    uptime = max(0.0, time.monotonic() - _PROCESS_START_MONO)
    venues_info: dict[str, dict[str, Any]] = {}
    any_pending = _FULL_STATE.get("ts_utc_ms", 0) == 0
    total_exp = 0
    total_ready = 0
    pending_names: list[str] = []
    name_map = {"binance": "Binance", "bingx": "BingX", "aster": "Aster"}
    for vid, ckey, ekey, rkey in (
        ("binance", "binance_oi", "binance_expected_oi_cnt", "binance_sweep_rounds"),
        ("bingx", "bingx_oi", "bingx_expected_oi_cnt", "bingx_sweep_rounds"),
        ("aster", "aster_oi", "aster_expected_oi_cnt", "aster_sweep_rounds"),
    ):
        cmap = _STATIC_MULT_CACHE.get(ckey) or {}
        ready = 0
        for ent in list(cmap.values()):
            if isinstance(ent, dict) and ent.get("val") is not None and _f(ent.get("ts")) > 0 and (now_t - _f(ent.get("ts"))) <= 3600.0:
                ready += 1
        exp = int(_STATIC_MULT_CACHE.get(ekey) or 0)
        rounds = int(_STATIC_MULT_CACHE.get(rkey) or 0)
        missing = max(0, exp - ready) if exp > 0 else 0
        total_exp += exp
        total_ready += min(ready, exp) if exp > 0 else ready
        # A polling venue is warming up until at least one sweep ran AND (full sweep wrapped or >=90% ready or uptime > 900s)
        venue_warming = (
            (exp == 0 and uptime < 120.0)
            or (rounds == 0 and exp > 0 and ready < int(exp * 0.90) and uptime < 900.0)
        )
        if venue_warming:
            any_pending = True
            pending_names.append(name_map[vid])
        venues_info[vid] = {
            "expected": exp,
            "ready": min(ready, exp) if exp > 0 else ready,
            "missing": missing,
            "sweep_rounds": rounds,
            "warming_up": venue_warming,
        }
    msg = ""
    if any_pending:
        p_txt = "/".join(pending_names) if pending_names else "Binance/BingX/Aster"
        cov_txt = f"（已覆盖 {total_ready}/{total_exp}）" if total_exp > 0 else ""
        msg = f"数据预热中：{p_txt} 持仓首轮轮询尚未完成{cov_txt}，缺报币种已标记「缺 X 所」且暂不在残缺合计上计算 OI/流通"
    return {
        "warming_up": any_pending,
        "uptime_sec": int(uptime),
        "total_expected": total_exp,
        "total_ready": total_ready,
        "polling_venues": venues_info,
        "message": msg,
    }
_LAKE_PROFILE_CACHE: OrderedDict[str, tuple[float, dict[str, Any]]] = OrderedDict()
_ON_DEMAND_OI_SYMS: OrderedDict[str, float] = OrderedDict((s, 0.0) for s in DEFAULT_WATCHLIST)
_HIGH_FREQ_OI_SYMS: set[str] = {"EVAA"}
_BG_STARTED = False
_LAST_VIEWER_TS = 0.0
_WAKE_EVENT = threading.Event()


def _add_on_demand_oi_sym(sym: str) -> None:
    s_u = normalize_sym(sym)
    if not s_u:
        return
    with _CACHE_LOCK:
        perps = _FULL_STATE.get("perp") or {}
        if perps and s_u not in perps and s_u not in DEFAULT_WATCHLIST:
            return
        _ON_DEMAND_OI_SYMS[s_u] = time.monotonic()
        _ON_DEMAND_OI_SYMS.move_to_end(s_u)
        while len(_ON_DEMAND_OI_SYMS) > 128:
            oldest_k = next((k for k in _ON_DEMAND_OI_SYMS if k not in DEFAULT_WATCHLIST), None)
            if oldest_k is None:
                break
            _ON_DEMAND_OI_SYMS.pop(oldest_k, None)


def set_high_freq_oi_syms(syms: set[str] | list[str]) -> None:
    cleaned = {normalize_sym(s) for s in syms if normalize_sym(s)}
    with _CACHE_LOCK:
        _HIGH_FREQ_OI_SYMS.clear()
        _HIGH_FREQ_OI_SYMS.update(cleaned)


_RECENT_OI_VIEWS: dict[str, float] = {}


def get_full_live_state(focus_sym: str = "", touch_viewer: bool = True) -> dict[str, Any]:
    """Zero-duplication access to the full 750+ coin live multi-exchange snapshot."""
    focus_clean = normalize_sym(focus_sym)
    if focus_clean:
        with _CACHE_LOCK:
            perps = _FULL_STATE.get("perp") or {}
            if not perps or focus_clean in perps:
                _RECENT_OI_VIEWS[focus_clean] = time.monotonic()
                if len(_RECENT_OI_VIEWS) > 64:
                    del _RECENT_OI_VIEWS[min(_RECENT_OI_VIEWS, key=_RECENT_OI_VIEWS.get)]
    ensure_radar_bg_started(touch_viewer=touch_viewer)
    if _FULL_STATE["ts_utc_ms"] == 0:
        _ensure_radar_initialized()
    with _CACHE_LOCK:
        return {
            "ts_utc_ms": _FULL_STATE["ts_utc_ms"],
            "perp": _FULL_STATE["perp"],
            "spot": _FULL_STATE["spot"],
            "venue_totals": _FULL_STATE["venue_totals"],
            "active_alerts": list(_FULL_STATE.get("active_alerts") or []),
            "alias_map": dict(_FULL_STATE.get("alias_map") or {}),
            "canon_aliases": dict(_FULL_STATE.get("canon_aliases") or {}),
            "tradfi_syms": set(_FULL_STATE.get("tradfi_syms") or ()),
            "merge_excluded": dict(_FULL_STATE.get("merge_excluded") or {}),
            "oi_warmup": get_oi_warmup_status(),
        }


# Cross-exchange canonical symbol alias map (all merges are strictly price-verified!)
CANONICAL_SYMBOL_ALIASES: dict[str, str] = {
    # Tokenized Stocks / Pre-IPO / Regional Codes / Company Full-Name Aliases
    "SANDK": "SNDK",
    "SNDKSTOCK": "SNDK",
    "SKHYNIXSTOCK": "SKHYNIX",
    "SKHYNIXSTOCT": "SKHYNIX",
    "NVIDIA": "NVDA",
    "TESLA": "TSLA",
    "APPLE": "AAPL",
    "AMAZON": "AMZN",
    "GOOGLE": "GOOGL",
    "MICROSOFT": "MSFT",
    "COINBASE": "COIN",
    "ROBINHOOD": "HOOD",
    "NOKIA": "NOK",
    "TSMU": "TSM",
    "IBMR": "IBM",
    "LGELE": "LGELECTRONICS",
    "SPACEX": "SPCX",
    "ANTHROPIC": "ANT",
    "GIGADEVICE": "GIGADEV",
    "STXSTOCK": "STXX",
    "CATSTOCK": "CATSTK",
    "BBSTOCK": "BBX",
    "QNTSTOCK": "QNTX",
    "USDESTOCK": "USDEX",
    # Asian local shares (distinct from US ADRs where share ratio differs; price-verified!)
    "TSMCSTOCK": "TWTSM",
    "DELTAELECSTOCK": "TWDELTA",
    "UMCSTOCK": "TWUMC",
    "TWASX": "ASE",
    "FASTRETAILSTOCK": "FASTRETAILING",
    "NANYATECHSTOCK": "NANYA",
    "KBFINSTOCK": "KBFG",
    "HK0700": "TENCENTHKD",
    "HK1810": "XIAOMIHKD",
    "HK0992": "LENOVOHKD",
    "HK1888": "KBHKD",
    # Commodities / Indices / Forex
    "SILVER": "XAG",
    "GOLD": "XAU",
    "PALLADIUM": "XPD",
    "XCU": "COPPER",
    "NGAS": "NATGAS",
    "ALUMINIUM": "ALUMINUM",
    "USOIL": "CL",
    "WTI": "CL",
    "WTIOIL": "CL",
    "OILWTI": "CL",
    "CRUDEOIL": "CL",
    "BRENT": "BZ",
    "BRENTOIL": "BZ",
    "OILBRENT": "BZ",
    "UKOIL": "BZ",
    "NIKKEI": "JP225",
    "NIKKEI225": "JP225",
    "SP500": "SPX500",
    "US500": "SPX500",
    "NASDAQ100": "NAS100",
    "NDX100": "NAS100",
    "DOWJONES": "US30",
    "KOSPI": "KR200",
    "RUSSELL2000": "US2000",
    "HSI": "HK50",
    "EUR": "EURUSD",
    "GBP": "GBPUSD",
    # Crypto exchange naming aliases (price-verified <= 1.18x)
    "BEAMX": "BEAM",
    "MONAD": "MON",
    "SKYAI1": "SKYAI",
    "EDGEX": "EDGE",
    "DODOX": "DODO",
    "RONIN": "RON",
    "LUNA2": "LUNA",
    "LUNANEW": "LUNA",
    "TONCOIN": "TON",
    "RNDR": "RENDER",
    "XBT": "BTC",
    "XDG": "DOGE",
    "PUMPFUN": "PUMP",
    "FILECOIN": "FIL",
    "RAYSOL": "RAY",
    "RAYDIUM": "RAY",
    "TRUMPOFFICIAL": "TRUMP",
    "TRUMPSOL": "TRUMP",
    "OPENLEDGER": "OPEN",
    "REDSTONE": "RED",
    "HYPERLANE": "HYPER",
    "SOLAYER": "LAYER",
    "GENSYN": "AIGENSYN",
    "FIGHTID": "FIGHT",
    "GRAMTON": "GRAM",
    "SOONNETWORK": "SOON",
    "METEORA": "MET",
    "SPACECOIN": "SPACE",
    "OPENEDEN": "EDEN",
    "NOMINA": "NOM",
    "MIRANETWORK": "MIRA",
    "ARCSOL": "ARC",
    "ACTSOL": "ACT",
    "PLAYSOUT": "PLAY",
    "TSTBSC": "TST",
    "BASED1": "BASED",
    "AEON1": "AEON",
    "NESA": "NES",
    "NEIROCTO": "NEIRO",
    "BROCCOLI714": "BROCCOLI",
    "DATAIP": "DATA",
    "DATANETWORK": "DATA",
    # Verified CJK / Pinyin / English same-contract meme coin aliases (BSC contract & official listing verified 2026-12-08)
    "LONGXIA": "龙虾",
    "NIULAI": "牛来",
    "HAJIMI": "哈基米",
    "NIUBI": "牛逼",
    "WOTAMALAILE": "我踏马来了",
    "BIANRENSHENG": "币安人生",
    "BINANCELIFE": "币安人生",
}

_VERIFIED_CJK_SYMBOL_ALIASES: dict[str, str] = {
    "LONGXIA": "龙虾",
    "NIULAI": "牛来",
    "HAJIMI": "哈基米",
    "NIUBI": "牛逼",
    "WOTAMALAILE": "我踏马来了",
    "BIANRENSHENG": "币安人生",
    "BINANCELIFE": "币安人生",
}

TRADFI_FRIENDLY_NAMES: dict[str, str] = {
    "SNDK": "SanDisk 闪迪",
    "MU": "Micron 美光",
    "NVDA": "NVIDIA 英伟达",
    "TSLA": "Tesla 特斯拉",
    "AAPL": "Apple 苹果",
    "MSFT": "Microsoft 微软",
    "AMZN": "Amazon 亚马逊",
    "GOOGL": "Alphabet 谷歌",
    "META": "Meta",
    "AVGO": "Broadcom 博通",
    "AMD": "AMD",
    "INTC": "Intel 英特尔",
    "MSTR": "Strategy (MSTR)",
    "QQQ": "Nasdaq-100 ETF (QQQ)",
    "TQQQ": "3x Nasdaq-100 ETF (TQQQ)",
    "SQQQ": "3x 反向纳指 ETF (SQQQ)",
    "SPY": "S&P 500 ETF (SPY)",
    "SOXL": "3x 半导体 ETF (SOXL)",
    "SOXS": "3x 反向半导体 ETF (SOXS)",
    "SPCX": "SpaceX (Pre-IPO)",
    "ANT": "Anthropic (Pre-IPO)",
    "OPENAI": "OpenAI (Pre-IPO)",
    "CRCL": "Circle (CRCL)",
    "COIN": "Coinbase (COIN)",
    "HOOD": "Robinhood (HOOD)",
    "PLTR": "Palantir (PLTR)",
    "NFLX": "Netflix 奈飞",
    "BX": "Blackstone 黑石",
    "LRCX": "Lam Research 泛林",
    "FLEX": "Flextronics 伟创力",
    "VRTX": "Vertex 福泰制药",
    "VKTX": "Viking Therapeutics",
    "RTX": "RTX 雷神",
    "SBUX": "Starbucks 星巴克",
    "TJX": "TJX Companies",
    "PCVX": "Vaxcyte (PCVX)",
    "CSX": "CSX Corp",
    "FCX": "Freeport-McMoRan",
    "MINIMAX": "MiniMax (稀宇科技)",
    "SKHYNIX": "SK Hynix 海力士",
    "SKHY": "SK Hynix 海力士 (ADR)",
    "SAMSUNG": "Samsung 三星",
    "LGELECTRONICS": "LG Electronics",
    "SOFTBANK": "SoftBank 软银",
    "SONY": "Sony 索尼",
    "MUFG": "MUFG 三菱日联",
    "FASTRETAILING": "Fast Retailing 迅销/优衣库",
    "KBFG": "KB Financial KB金融",
    "NANYA": "Nanya Tech 南亚科",
    "TWTSM": "TSMC 台积电 (2330.TW)",
    "TWDELTA": "Delta 台达电 (2308.TW)",
    "TWUMC": "UMC 联电 (2303.TW)",
    "ASE": "ASE 日月光 (3711.TW)",
    "TENCENTHKD": "腾讯控股 (0700.HK)",
    "XIAOMIHKD": "小米集团 (1810.HK)",
    "LENOVOHKD": "联想集团 (0992.HK)",
    "KBHKD": "建滔积层板 (1888.HK)",
    "WDC": "Western Digital 西部数据",
    "KIOXIA": "Kioxia 铠侠",
    "STXX": "Seagate 希捷 (STX)",
    "CATSTK": "Caterpillar 卡特彼勒 (CAT)",
    "CSTOCK": "Citigroup 花旗 (C)",
    "CVXSTOCK": "Chevron 雪佛龙 (CVX)",
    "ONSTOCK": "ON Semiconductor 安森美 (ON)",
    "BBX": "BlackBerry 黑莓 (BB)",
    "QNTX": "QNT Stock (QNTX)",
    "USDEX": "USDE Stock (USDEX)",
    "PURR": "Hyperliquid Strategies (PURR)",
    "XAU": "Gold 黄金",
    "XAG": "Silver 白银",
    "XPT": "Platinum 铂金",
    "XPD": "Palladium 钯金",
    "COPPER": "Copper 铜",
    "NATGAS": "Natural Gas 天然气",
    "CL": "WTI 原油",
    "BZ": "Brent 布伦特原油",
    "SPX500": "S&P 500 标普500指数",
    "NAS100": "Nasdaq 100 纳指100",
    "US30": "Dow Jones 道指30",
    "US2000": "Russell 2000 罗素2000",
    "JP225": "Nikkei 225 日经225指数",
    "JPN225": "日经 225 ETF (Gate)",
    "KR200": "KOSPI 200 韩国200指数",
    "HK50": "Hang Seng 恒生指数",
    "EURUSD": "EUR/USD 欧元兑美元",
    "GBPUSD": "GBP/USD 英镑兑美元",
    "USDJPY": "USD/JPY 美元兑日元",
    "USDBRL": "USD/BRL 美元兑雷亚尔",
}

_STATIC_TRADFI_ALIASES: set[str] = {
    "SNDK", "MU", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "AVGO",
    "AMD", "INTC", "MSTR", "QQQ", "TQQQ", "SQQQ", "SPY", "SOXL", "SOXS", "SPCX",
    "ANT", "ANTD", "OPENAI", "CRCL", "COIN", "HOOD", "PLTR", "NFLX", "BX", "LRCX",
    "FLEX", "VRTX", "VKTX", "RTX", "SBUX", "TJX", "PCVX", "CSX", "FCX", "FIX",
    "MINIMAX", "SKHYNIX", "SKHY", "SAMSUNG", "LGELECTRONICS", "SOFTBANK", "SONY", "MUFG",
    "FASTRETAILING", "KBFG", "NANYA", "TWTSM", "TWDELTA", "TWUMC", "ASE",
    "TENCENTHKD", "XIAOMIHKD", "LENOVOHKD", "KBHKD", "WDC", "KIOXIA",
    "STXX", "QNTX", "BBX", "USDEX", "PURR", "CATSTK", "CSTOCK", "CVXSTOCK", "ONSTOCK",
    "XAU", "XAG", "XPT", "XPD", "COPPER", "NATGAS", "ALUMINUM", "LEAD", "ZINC",
    "CL", "BZ", "SPX500", "NAS100", "US30", "US2000", "JP225", "JPN225", "KR200", "HK50",
    "DXY", "EURUSD", "GBPUSD", "USDJPY", "USDBRL", "AUD", "JPY",
    "LITE", "CRDO", "NBIS", "CRWV", "ZHIPU", "AXTI", "AAOI", "ORCL", "GIGADEV", "FUTU",
    "DRAM", "CBRS", "BMNR", "SNXX", "SKDD", "SKUU", "MVLL", "ANDD", "NVD", "KORU", "MUU",
    "AMDL", "FRHC", "TOKYOEL",
}

_STOCK_SUFFIXES: tuple[str, ...] = ("STOCKT", "STOCK", "STOCT", "STK")


def _stock_stem_candidates(sym: str) -> list[str]:
    """Generate ordered merge targets for *STOCK/*STOCT/*XSTOCK/*STK symbols.

    Strips STOCK/STOCT BEFORE XSTOCK so tickers naturally ending in 'X'
    (SKHYNIX, SPCX, NFLX, BX, LRCX, FLEX, MINIMAX, VRTX, VKTX, RTX, SBUX, TJX, PCVX, CSX, FCX, FIX)
    never lose their final 'X' to a greedy XSTOCK regex.
    """
    out: list[str] = []

    def _add(cand: str | None) -> None:
        if cand and cand != sym and cand not in out:
            out.append(cand)

    if sym in CANONICAL_SYMBOL_ALIASES:
        _add(CANONICAL_SYMBOL_ALIASES[sym])

    base = ""
    for suf in _STOCK_SUFFIXES:
        min_base = 1 if suf in ("STOCK", "STOCT", "STOCKT") else 2
        if sym.endswith(suf) and len(sym) >= len(suf) + min_base:
            base = sym[:-len(suf)]
            break
    if not base:
        return out

    _add(CANONICAL_SYMBOL_ALIASES.get(base))
    _add(base)
    # Only try stripping XSTOCK (6 chars) AFTER trying STOCK (5 chars) so genuine Backed xStocks still match
    if sym.endswith("XSTOCK") and len(sym) > 7:
        xbase = sym[:-6]
        _add(CANONICAL_SYMBOL_ALIASES.get(xbase))
        _add(xbase)
    # Stock-disambiguated targets when raw ticker collides with a crypto token (e.g. BB->BBX, QNT->QNTX, CAT->CATSTK)
    if len(base) >= 2:
        _add(f"{base}X")
        _add(f"{base}STK")
    return out


def _nc_tradfi_candidates(sym: str) -> tuple[str, list[str]]:
    """Parse BingX NC* TradFi contract codes (NCSK stock, NCSI index, NCCO commodity, NCFX forex).

    Returns (kind, ordered_candidate_targets).
    """
    out: list[str] = []

    def _add(cand: str | None) -> None:
        if cand and cand != sym and cand not in out:
            out.append(cand)

    if sym in CANONICAL_SYMBOL_ALIASES:
        _add(CANONICAL_SYMBOL_ALIASES[sym])

    if sym.startswith("NCSK") and len(sym) > 7:
        raw_stem = re.sub(r"(12USD|2USD|2JPY|2HKD|2KRW|2TWD|USDT|USD)$", "", sym[4:])
        if raw_stem:
            _add(CANONICAL_SYMBOL_ALIASES.get(raw_stem))
            _add(raw_stem)
            _add(f"{raw_stem}X")
            _add(f"{raw_stem}STK")
            _add(f"{raw_stem}STOCK")
        return "NCSK", out

    if sym.startswith("NCCO") and len(sym) > 7:
        raw_stem = re.sub(r"(2USD|USD)$", "", sym[4:])
        raw_stem = re.sub(r"^(7241|724|1)", "", raw_stem)
        if raw_stem:
            _add(CANONICAL_SYMBOL_ALIASES.get(raw_stem))
            _add(raw_stem)
        return "NCCO", out

    if sym.startswith("NCSI") and len(sym) > 7:
        raw_stem = re.sub(r"(2USD|USD)$", "", sym[4:])
        if raw_stem:
            _add(CANONICAL_SYMBOL_ALIASES.get(raw_stem))
            _add(raw_stem)
        return "NCSI", out

    if sym.startswith("NCFX") and len(sym) > 8:
        body = sym[4:]
        if body.endswith("2USD") and len(body) == 10:
            # e.g. NCFXUSDBRL2USD -> USDBRL
            pair = body[:-4]
            _add(CANONICAL_SYMBOL_ALIASES.get(pair))
            _add(pair)
        elif "2" in body:
            parts = body.split("2", 1)
            if len(parts[0]) == 3 and len(parts[1]) == 3:
                pair = parts[0] + parts[1]
                _add(CANONICAL_SYMBOL_ALIASES.get(pair))
                _add(pair)
                if parts[1] == "USD":
                    _add(CANONICAL_SYMBOL_ALIASES.get(parts[0]))
                    _add(parts[0])
        return "NCFX", out

    return "", out


def resolve_canonical_sym(sym: str) -> str:
    """Resolve any cross-exchange variant ticker (e.g. SKHYNIXSTOCK / SKHYNIXSTOCT / NCSKSKHYNIX2USD / HK0700) to canonical symbol.

    Checks active alias_map first, then returns exact existing symbols in live perp state before suffix heuristics
    so split colliding symbols like CATSTK never get misrouted back to crypto CAT (N30).
    """
    s = normalize_sym(sym)
    if not s:
        return ""
    with _CACHE_LOCK:
        amap = _FULL_STATE.get("alias_map") or {}
        if s in amap:
            return amap[s]
        all_p = _FULL_STATE.get("perp") or {}
        if s in all_p:
            return s
    if s in CANONICAL_SYMBOL_ALIASES:
        dst = CANONICAL_SYMBOL_ALIASES[s]
        if dst in all_p or s not in all_p:
            return dst
    kind, nc_cands = _nc_tradfi_candidates(s)
    if kind:
        for cand in nc_cands:
            if cand in all_p:
                return cand
        if nc_cands and not all_p:
            return nc_cands[0]
    if s.endswith(_STOCK_SUFFIXES) and len(s) >= 5:
        for cand in _stock_stem_candidates(s):
            if cand in all_p:
                return cand
        # Fallback even before live state is warm (e.g. SKHYNIXSTOCT -> SKHYNIX)
        cands = _stock_stem_candidates(s)
        if cands and not all_p:
            return cands[0]
    return s


def get_tradfi_syms() -> set[str]:
    """Return auto-detected TradFi / Stock / ETF / Commodity / Index symbols (Binance TRADIFI + merged STOCK/NC*)."""
    with _CACHE_LOCK:
        s = set(_FULL_STATE.get("tradfi_syms") or ())
    s |= set(_STATIC_TRADFI_ALIASES)
    s |= set(_STATIC_MULT_CACHE.get("binance_tradfi_syms") or ())
    return s


def _dominant_quote_px(vmap: dict[str, dict[str, Any]]) -> float:
    """Return the OI/volume-dominant price cluster median (immune to $0-OI 10x-unit outlier contracts)."""
    items = [(_f(q.get("oiU")), _f(q.get("vol24hU")), _f(q.get("last"))) for q in vmap.values() if _f(q.get("last")) > 0]
    if not items:
        return 0.0
    if len(items) <= 2:
        items.sort(key=lambda x: (-x[0], -x[1]))
        return items[0][2]
    # Anchor on the highest-(OI, vol) contract's cluster (within 1.5x) so $0-OI 10x contracts can't skew the price
    anchor_px = max(items, key=lambda x: (x[0], x[1]))[2]
    cluster = sorted(px for _, _, px in items if 0.65 <= (px / anchor_px) <= 1.55)
    return cluster[len(cluster) // 2] if cluster else anchor_px


def _unify_cross_exchange_aliases(
    all_perp: dict[str, dict[str, Any]],
    all_spot: dict[str, dict[str, Any]],
) -> tuple[dict[str, str], dict[str, list[str]], set[str], dict[str, list[dict[str, Any]]]]:
    """Merge cross-exchange naming fragments of the exact same underlying asset (strictly price-verified + hysteresis, N30)."""
    global _PREV_ALIAS_MAP
    alias_to_canon: dict[str, str] = {}
    canon_aliases: dict[str, list[str]] = {}
    merge_excluded: dict[str, list[dict[str, Any]]] = {}
    tradfi_syms: set[str] = set(_STATIC_TRADFI_ALIASES) | set(_STATIC_MULT_CACHE.get("binance_tradfi_syms") or ())
    prev_map = dict(_PREV_ALIAS_MAP)

    def _can_merge(src: str, dst: str, tol: float = 1.18, keep_tol: float | None = None) -> bool:
        if src == dst or src not in all_perp or dst not in all_perp:
            return False
        p_src = _dominant_quote_px(all_perp[src])
        p_dst = _dominant_quote_px(all_perp[dst])
        if p_src <= 0 or p_dst <= 0:
            return False
        eff_tol = (keep_tol if keep_tol is not None else tol + 0.08) if prev_map.get(src) == dst else tol
        return (max(p_src, p_dst) / min(p_src, p_dst)) <= eff_tol

    def _do_merge(src: str, dst: str, is_tradfi: bool = False) -> None:
        src_p = all_perp.pop(src, None)
        if not src_p:
            return
        dst_p = all_perp.setdefault(dst, {})
        ref_px = _dominant_quote_px(dst_p) or _dominant_quote_px(src_p)
        for vid, q in src_p.items():
            qp = _f(q.get("last"))
            # Track outlier unit-mismatch contracts instead of silently discarding (N30)
            if ref_px > 0 and qp > 0 and (max(qp, ref_px) / min(qp, ref_px)) > 1.35:
                oi_u = _f(q.get("oiU"))
                oi_c = _f(q.get("oiCoin")) or ((oi_u / qp) if (oi_u > 0 and qp > 0) else 0.0)
                merge_excluded.setdefault(dst, []).append(
                    {
                        "venue": vid,
                        "code": str(q.get("code") or src),
                        "last": qp,
                        "oi_coin": round(oi_c, 2),
                        "oi_usd": round(oi_u, 2),
                        "consensus_price": ref_px,
                        "price_ratio": round(qp / ref_px, 4) if ref_px > 0 else 0.0,
                        "reason": "别名合并价差超限(>1.35x)",
                    }
                )
                continue
            cur = dst_p.get(vid)
            if cur is None or (_f(q.get("oiU")), _f(q.get("vol24hU"))) > (_f(cur.get("oiU")), _f(cur.get("vol24hU"))):
                dst_p[vid] = q
        src_s = all_spot.pop(src, None)
        if src_s:
            dst_s = all_spot.setdefault(dst, {})
            for vid, sq in src_s.items():
                sp = _f(sq.get("last"))
                if vid not in dst_s and (ref_px <= 0 or (sp > 0 and max(sp, ref_px) / min(sp, ref_px) <= 1.25)):
                    dst_s[vid] = sq
        # Flatten chained aliases (e.g. A -> B -> C becomes A -> C, B -> C)
        prev_children = canon_aliases.pop(src, [])
        al = canon_aliases.setdefault(dst, [])
        for old_a in [src, *prev_children]:
            if old_a != dst:
                alias_to_canon[old_a] = dst
                if old_a not in al:
                    al.append(old_a)
        if is_tradfi:
            tradfi_syms.add(dst)
            tradfi_syms.add(src)

    # Pass 1: BingX TradFi prefixes (NCSK stocks, NCCO commodities, NCSI indices, NCFX forex)
    for sym in list(all_perp.keys()):
        kind, cands = _nc_tradfi_candidates(sym)
        if not kind:
            continue
        tradfi_syms.add(sym)
        tol = 1.06 if kind == "NCFX" else 1.18
        ktol = 1.12 if kind == "NCFX" else 1.28
        merged = False
        for cand in cands:
            if cand in all_perp and _can_merge(sym, cand, tol=tol, keep_tol=ktol):
                _do_merge(sym, cand, is_tradfi=True)
                merged = True
                break
        if not merged and kind == "NCSK" and cands:
            # Only rename NCSK<TICKER>2USD -> <TICKER> if target does not collide with an existing crypto symbol
            primary = cands[0]
            if primary and primary not in all_perp:
                _do_merge(sym, primary, is_tradfi=True)

    # Pass 2: MEXC / Bybit / Bitget / HTX <TICKER>(STOCKT|STOCK|STOCT|XSTOCK|STK)
    canonical_targets = set(CANONICAL_SYMBOL_ALIASES.values())
    for sym in list(all_perp.keys()):
        if sym in canonical_targets:
            continue
        if sym.endswith(_STOCK_SUFFIXES) and len(sym) >= 5:
            tradfi_syms.add(sym)
            for cand in _stock_stem_candidates(sym):
                if cand in all_perp and _can_merge(sym, cand, tol=1.18, keep_tol=1.28):
                    _do_merge(sym, cand, is_tradfi=True)
                    break

    # Pass 3: Explicit cross-exchange alias table (strictly price-verified when target exists!)
    for src, dst in CANONICAL_SYMBOL_ALIASES.items():
        if src not in all_perp:
            if src in all_spot and src in _VERIFIED_CJK_SYMBOL_ALIASES and dst in all_perp:
                src_s = all_spot.pop(src, None) or {}
                dst_s = all_spot.setdefault(dst, {})
                ref_px = _dominant_quote_px(all_perp[dst])
                for vid, sq in src_s.items():
                    sp = _f(sq.get("last"))
                    if vid not in dst_s and (ref_px <= 0 or (sp > 0 and max(sp, ref_px) / min(sp, ref_px) <= 1.25)):
                        dst_s[vid] = sq
                al = canon_aliases.setdefault(dst, [])
                alias_to_canon[src] = dst
                if src not in al:
                    al.append(src)
            continue
        is_tf = dst in tradfi_syms or src in tradfi_syms
        if dst in all_perp:
            if _can_merge(src, dst, tol=1.18, keep_tol=1.28):
                _do_merge(src, dst, is_tradfi=is_tf)
        elif src in ("SANDK",) or src in _VERIFIED_CJK_SYMBOL_ALIASES:
            _do_merge(src, dst, is_tradfi=is_tf or (src == "SANDK"))

    # Pass 3b: Regional JP/TW prefix duplicates when canonical stem exists at matching price (e.g. JPSONY->SONY, JPMUFG->MUFG)
    for sym in list(all_perp.keys()):
        if len(sym) >= 5 and sym.startswith(("JP", "TW")):
            raw_stem = sym[2:]
            if len(raw_stem) < 3:
                continue
            stem = CANONICAL_SYMBOL_ALIASES.get(raw_stem, raw_stem)
            if stem in tradfi_syms and stem in all_perp and _can_merge(sym, stem, tol=1.05, keep_tol=1.10):
                _do_merge(sym, stem, is_tradfi=True)

    # Pass 4: TradFi-only tokenized-stock suffix merge (*ON, *X -> known tradfi stem only; never arbitrary crypto pairs! N30)
    for sym in list(all_perp.keys()):
        for suf in ("ON", "X"):
            if len(sym) <= len(suf) + 2 or not sym.endswith(suf):
                continue
            raw_stem = sym[:-len(suf)]
            if len(raw_stem) < 3 and raw_stem not in ("MU", "CL", "BZ"):
                continue
            stem = CANONICAL_SYMBOL_ALIASES.get(raw_stem, raw_stem)
            if stem in tradfi_syms and stem in all_perp and _can_merge(sym, stem, tol=1.06, keep_tol=1.14):
                _do_merge(sym, stem, is_tradfi=True)
                break

    for dst in canon_aliases:
        canon_aliases[dst].sort()
    _PREV_ALIAS_MAP = dict(alias_to_canon)
    return alias_to_canon, canon_aliases, tradfi_syms, merge_excluded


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
    if raw_base.startswith("k") and len(raw_base) > 2 and raw_base[1:].isupper():
        return raw_base[1:].upper(), 1000.0
    return b, 1.0


def _put_perp(
    perp: dict[str, dict[str, Any]],
    base: str,
    quote: dict[str, Any],
    mult: float = 1.0,
) -> None:
    """Insert a perpetual quote into `perp[base]` without clobbering a different-asset collision.

    Example: Binance and Bitget list BOTH `CATUSDT` ($577 Caterpillar stock perp, mult=1)
    and `1000CATUSDT` ($0.00000118 Simon's Cat crypto perp, mult=1000). When prices diverge
    by >= 5x on the same exchange, keep the lower-priced/crypto contract on `base` and move
    the colliding high-priced stock contract to `f"{base}STK"`.
    """
    existing = perp.get(base)
    if existing is None:
        perp[base] = quote
        return
    p_old = _f(existing.get("last"))
    p_new = _f(quote.get("last"))
    if p_old > 0 and p_new > 0 and (max(p_old, p_new) / min(p_old, p_new)) >= 5.0:
        # Separate colliding assets: keep lower-unit-price (crypto / 1000x) contract on `base`
        alt_key = f"{base}STK"
        if p_new < p_old:
            perp[alt_key] = existing
            perp[base] = quote
        else:
            perp[alt_key] = quote
        return
    # Same underlying asset (e.g., multiple quote currencies on same exchange): keep higher OI/vol
    if (_f(quote.get("oiU")), _f(quote.get("vol24hU"))) >= (_f(existing.get("oiU")), _f(existing.get("vol24hU"))):
        perp[base] = quote


def filter_consistent_perp_venues(
    pmap: dict[str, dict[str, Any]],
    oi_venues: tuple[str, ...],
    ratio_tol: float = 1.80,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Filter per-exchange perpetual quotes for one ticker so only same-underlying/same-unit contracts aggregate.

    Prevents cross-exchange ticker collisions (e.g. Bitget CAT stock $575 vs crypto CAT $1.18e-6,
    OKX BB stock $10.7 vs BounceBit $0.0038, OKX QNT $54 vs Quant $120, OKX OPENAI 0.1-share $123 vs $1235,
    OKX/Bybit ON stock $64.6 vs crypto ON $0.073, Hyperliquid PURR $0.061 vs stock PURR $7.48) from
    polluting total OI, fair price, or history charts.
    """
    valid: list[tuple[str, dict[str, Any], float]] = []
    for vid in oi_venues:
        q = pmap.get(vid)
        if not q:
            continue
        px = _f(q.get("last"))
        if px > 0:
            valid.append((vid, q, px))
    if len(valid) <= 1:
        return {vid: q for vid, q, _ in valid}, []

    # Greedy price-band clustering (sorted by price; splits whenever price jumps > ratio_tol)
    valid.sort(key=lambda x: x[2])
    clusters: list[list[tuple[str, dict[str, Any], float]]] = []
    for item in valid:
        if not clusters:
            clusters.append([item])
            continue
        anchor_px = clusters[-1][0][2]
        if anchor_px > 0 and (item[2] / anchor_px) <= ratio_tol:
            clusters[-1].append(item)
        else:
            clusters.append([item])

    if len(clusters) == 1:
        return {vid: q for vid, q, _ in valid}, []

    # Primary cluster: majority of exchanges first, tie-broken by total OI USD, then 24h volume
    primary = max(
        clusters,
        key=lambda cl: (
            len(cl),
            sum(_f(q.get("oiU")) for _, q, _ in cl),
            sum(_f(q.get("vol24hU")) for _, q, _ in cl),
        ),
    )
    primary_vids = {vid for vid, _, _ in primary}
    primary_pxs = sorted(px for _, _, px in primary)
    consensus_px = primary_pxs[len(primary_pxs) // 2]

    kept = {vid: q for vid, q, _ in primary}
    excluded: list[dict[str, Any]] = []
    for vid, q, px in valid:
        if vid in primary_vids:
            continue
        oi_u = _f(q.get("oiU"))
        oi_c = _f(q.get("oiCoin"))
        if oi_c <= 0 and oi_u > 0 and px > 0:
            oi_c = oi_u / px
        excluded.append(
            {
                "venue": vid,
                "code": str(q.get("code") or ""),
                "last": px,
                "oi_coin": round(oi_c, 2),
                "oi_usd": round(oi_u, 2),
                "consensus_price": consensus_px,
                "price_ratio": round(px / consensus_px, 4) if consensus_px > 0 else 0.0,
            }
        )
    excluded.sort(key=lambda x: -x["oi_usd"])
    return kept, excluded


def filter_consistent_spot_venues(
    smap: dict[str, dict[str, Any]],
    ref_perp_px: float = 0.0,
    ratio_tol: float = 1.55,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Filter per-exchange spot quotes for one ticker so same-ticker different-asset collisions cannot pair."""
    valid: list[tuple[str, dict[str, Any], float]] = []
    for vid, q in (smap or {}).items():
        if not q:
            continue
        px = _f(q.get("last"))
        if px > 0:
            valid.append((vid, q, px))
    if not valid:
        return {}, []

    if ref_perp_px > 0:
        kept: dict[str, dict[str, Any]] = {}
        excluded: list[dict[str, Any]] = []
        for vid, q, px in valid:
            ratio = max(px, ref_perp_px) / min(px, ref_perp_px)
            if ratio <= ratio_tol:
                kept[vid] = q
            else:
                excluded.append(
                    {
                        "venue": vid,
                        "code": str(q.get("code") or ""),
                        "last": px,
                        "consensus_price": ref_perp_px,
                        "price_ratio": round(px / ref_perp_px, 4),
                    }
                )
        if kept or len(valid) == 1:
            return kept, excluded

    if len(valid) <= 1:
        return {vid: q for vid, q, _ in valid}, []

    valid.sort(key=lambda x: x[2])
    clusters: list[list[tuple[str, dict[str, Any], float]]] = []
    for item in valid:
        if not clusters:
            clusters.append([item])
            continue
        anchor_px = clusters[-1][0][2]
        if anchor_px > 0 and (item[2] / anchor_px) <= ratio_tol:
            clusters[-1].append(item)
        else:
            clusters.append([item])

    if len(clusters) == 1:
        return {vid: q for vid, q, _ in valid}, []

    primary = max(
        clusters,
        key=lambda cl: (
            len(cl),
            sum(_f(q.get("vol24hU")) for _, q, _ in cl),
        ),
    )
    primary_vids = {vid for vid, _, _ in primary}
    primary_pxs = sorted(px for _, _, px in primary)
    consensus_px = primary_pxs[len(primary_pxs) // 2]
    kept = {vid: q for vid, q, _ in primary}
    excluded = [
        {
            "venue": vid,
            "code": str(q.get("code") or ""),
            "last": px,
            "consensus_price": consensus_px,
            "price_ratio": round(px / consensus_px, 4) if consensus_px > 0 else 0.0,
        }
        for vid, q, px in valid
        if vid not in primary_vids
    ]
    return kept, excluded


def _infer_decimals(px: float) -> int:
    if px <= 0:
        return 4
    if px >= 1000:
        return 2
    if px >= 10:
        return 3
    if px >= 0.5:
        return 4
    if px >= 0.01:
        return 5
    if px >= 0.0005:
        return 6
    return 8


def _coin_meta_for(sym: str, sample_px: float = 0.0) -> dict[str, Any]:
    if sym in STABLECOIN_META:
        return {
            "sym": sym,
            "dec": 5,
            "mult1000": False,
            "isStable": True,
            "dynamic": sym not in CORE_COIN_MAP,
        }
    if sym in CORE_COIN_MAP:
        return CORE_COIN_MAP[sym]
    return {
        "sym": sym,
        "dec": _infer_decimals(sample_px),
        "mult1000": sym in MULT1000_BASES,
        "dynamic": True,
    }


def _f(v: Any, default: float = 0.0) -> float:
    try:
        if v is None or v == "":
            return default
        val = float(v)
        return val if math.isfinite(val) else default
    except Exception:
        return default


def _load_rank_map() -> dict[str, int]:
    if _STATIC_MULT_CACHE["rank_map"]:
        return _STATIC_MULT_CACHE["rank_map"]
    rmap: dict[str, int] = {}
    if MANIFEST_PATH.exists():
        try:
            mf = json.loads(MANIFEST_PATH.read_text())
            for sec in ("binance_um_perp", "binance_spot_usdt"):
                for it in mf.get(sec, []):
                    b, _ = _split_symbol_mult(str(it.get("base") or ""))
                    rk = int(it.get("rank") or 9999)
                    if b and (b not in rmap or rk < rmap[b]):
                        rmap[b] = rk
        except Exception:
            pass
    for sb_sym, sb_info in STABLECOIN_META.items():
        rmap.setdefault(sb_sym, sb_info["rank"])
    _STATIC_MULT_CACHE["rank_map"] = rmap
    return rmap


def _watchlist_path() -> Path:
    return get_settings().meta_dir / "radar_watchlist.json"


def _norm_watchlist_sym(raw: str) -> str:
    """Unicode-safe watchlist symbol normalizer supporting CJK tickers (e.g. 龙虾) and pinyin aliases (R8)."""
    s = str(raw or "").strip()
    if not s:
        return ""
    return resolve_canonical_sym(s) or normalize_sym(s)


def get_watchlist() -> list[str]:
    p = _watchlist_path()
    if p.exists():
        try:
            arr = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(arr, list) and arr:
                clean: list[str] = []
                for x in arr:
                    xc = _norm_watchlist_sym(str(x))
                    if xc and xc not in clean:
                        clean.append(xc)
                if clean:
                    return clean[:50]
        except Exception:
            pass
    return list(DEFAULT_WATCHLIST)


def update_watchlist(action: str, sym: str = "", syms: list[str] | None = None) -> list[str]:
    with _WATCHLIST_LOCK:
        cur = get_watchlist()
        s_clean = _norm_watchlist_sym(sym)
        if action == "add" and s_clean:
            if s_clean not in cur:
                cur.insert(0, s_clean)
            _add_on_demand_oi_sym(s_clean)
        elif action == "remove" and s_clean:
            cur = [x for x in cur if x != s_clean]
        elif action == "set" and syms is not None:
            cur = []
            for x in syms:
                xc = _norm_watchlist_sym(str(x))
                if xc and xc not in cur:
                    cur.append(xc)
                    _add_on_demand_oi_sym(xc)
        cur = cur[:50]
        p = _watchlist_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.parent / f"{p.name}.tmp.{os.getpid()}.{threading.get_ident()}"
        tmp.write_text(json.dumps(cur, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, p)
        return cur


_HTTP_POOL_LOCK = threading.Lock()
_HTTP_CLIENT_POOL: dict[tuple[str, float], httpx.Client] = {}
_BG_OI_SWEEP_LOCK = threading.Lock()
_BG_OI_SWEEP_RUNNING: set[str] = set()


class _PooledClientCtx:
    """Context-manager wrapper keeping persistent Keep-Alive TLS sockets alive across 1s ticks."""

    def __init__(self, client: httpx.Client) -> None:
        self._client = client

    def __enter__(self) -> httpx.Client:
        return self._client

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False


def _make_client(proxy_url: str | None, timeout: float = 6.5) -> Any:
    key = (str(proxy_url or ""), round(float(timeout), 1))
    with _HTTP_POOL_LOCK:
        cli = _HTTP_CLIENT_POOL.get(key)
        if cli is None or cli.is_closed:
            if len(_HTTP_CLIENT_POOL) >= 12:
                _, old_cli = _HTTP_CLIENT_POOL.popitem()
                try:
                    old_cli.close()
                except Exception:
                    pass
            kw: dict[str, Any] = {
                "timeout": timeout,
                "follow_redirects": True,
                "headers": {"User-Agent": CHROME_UA, "Accept": "application/json"},
                "limits": httpx.Limits(max_keepalive_connections=24, max_connections=48, keepalive_expiry=45.0),
            }
            if proxy_url:
                kw["proxy"] = proxy_url
            cli = httpx.Client(**kw)
            _HTTP_CLIENT_POOL[key] = cli
    return _PooledClientCtx(cli)


def _spawn_async_oi_sweep(tag: str, fn: Any) -> None:
    """Run slow multi-symbol /openInterest polling off the critical price hot-path (single-flight)."""
    with _BG_OI_SWEEP_LOCK:
        if tag in _BG_OI_SWEEP_RUNNING:
            return
        _BG_OI_SWEEP_RUNNING.add(tag)

    def _runner() -> None:
        try:
            fn()
        except Exception as exc:
            logger.debug("Async OI sweep error (%s): %s", tag, exc)
        finally:
            with _BG_OI_SWEEP_LOCK:
                _BG_OI_SWEEP_RUNNING.discard(tag)

    threading.Thread(target=_runner, daemon=True, name=f"oi-sweep-{tag}").start()


def _write_oi_cache(
    cache_map: dict[str, Any],
    key: str,
    val: float | None,
    now: float,
    ok: bool,
    reason: str = "",
) -> None:
    """Record polling OI result while preserving last valid observation on transient error/timeout."""
    if ok and val is not None and math.isfinite(val) and val >= 0.0:
        cache_map[key] = {"val": float(val), "ts": float(now), "status": "ok", "reason": ""}
        return
    prev = cache_map.get(key)
    err_tag = reason or "fetch_failed"
    if isinstance(prev, dict) and prev.get("val") is not None and _f(prev.get("ts")) > 0:
        # Preserve previous valid value & timestamp; record last error without fabricating zero
        prev["last_err"] = err_tag
        prev["last_err_ts"] = float(now)
    elif isinstance(prev, tuple) and len(prev) >= 2:
        cache_map[key] = {
            "val": _f(prev[0]),
            "ts": _f(prev[1]),
            "status": "ok",
            "reason": "",
            "last_err": err_tag,
            "last_err_ts": float(now),
        }
    else:
        cache_map[key] = {"val": None, "ts": 0.0, "status": "missing", "reason": err_tag}


def _read_oi_cache_state(
    cache_map: dict[str, Any],
    key: str,
    now: float,
    fresh_age_sec: float = 720.0,
    max_retain_sec: float = 3600.0,
) -> tuple[float | None, int, str, str]:
    """Read cached OI with explicit freshness status ('ok' | 'stale' | 'missing') instead of zeroing stale values."""
    entry = cache_map.get(key)
    if entry is None:
        return None, 0, "missing", "not_fetched"
    if isinstance(entry, dict):
        raw_v = entry.get("val")
        ts = _f(entry.get("ts"))
        err_r = str(entry.get("last_err") or entry.get("reason") or "")
        if raw_v is None or ts <= 0:
            return None, 0, "missing", err_r or "missing"
        age = max(0.0, now - ts)
        if age <= fresh_age_sec:
            return _f(raw_v), int(ts * 1000), "ok", ""
        if age <= max_retain_sec:
            return _f(raw_v), int(ts * 1000), "stale", err_r or f"cache_stale_{int(age)}s"
        cache_map.pop(key, None)
        return None, 0, "missing", err_r or f"cache_expired_{int(age)}s"
    if isinstance(entry, tuple):
        val, ts = _f(entry[0]), _f(entry[1])
        age = max(0.0, now - ts)
        if age <= fresh_age_sec:
            return val, int(ts * 1000), "ok", ""
        if age <= max_retain_sec:
            return val, int(ts * 1000), "stale", f"cache_stale_{int(age)}s"
        cache_map.pop(key, None)
        return None, 0, "missing", f"cache_expired_{int(age)}s"
    return _f(entry), 0, "ok", ""


def _read_oi_cache(cache_map: dict[str, Any], key: str, now: float, max_age_sec: float) -> float:
    """Read OI value from per-coin cache; returns 0.0 only when valid 0 or non-ok (prefer _read_oi_cache_state)."""
    val, _, status, _ = _read_oi_cache_state(cache_map, key, now, fresh_age_sec=max_age_sec)
    return _f(val) if (status == "ok" and val is not None) else 0.0


def _read_oi_cache_with_ts(cache_map: dict[str, Any], key: str, now: float, max_age_sec: float = 600.0) -> tuple[float, int]:
    val, ts_ms, status, _ = _read_oi_cache_state(cache_map, key, now, fresh_age_sec=max_age_sec)
    if status == "ok" and val is not None:
        return _f(val), ts_ms
    return 0.0, ts_ms


def _evaluate_quote_quality(
    *,
    vol_24h_u: float,
    has_real_bbo: bool,
    require_bbo: bool,
    source_trade_ms: int,
    now_ms: int,
    trade_count: int | None = None,
    stale_ms: int = 900_000,
) -> tuple[str, str]:
    """Classify quote tradability so stale/zero-volume/empty-book quotes stay visible but exit basis alerts (P1-5)."""
    if vol_24h_u <= 0 or (trade_count is not None and trade_count <= 0):
        return "zero_vol", "24h零成交"
    if require_bbo and not has_real_bbo:
        return "no_bbo", "无买一卖一盘口"
    if source_trade_ms > 0 and (now_ms - source_trade_ms) > stale_ms:
        age_m = max(1, int((now_ms - source_trade_ms) // 60_000))
        return "stale", f"成交陈旧({age_m}m)"
    return "ok", ""


def _refresh_static_mults(client: httpx.Client) -> None:
    """Refresh OKX ctVal & MEXC contractSize with independent per-source timestamps (retry failed source in 30s, N31)."""
    now = time.time()
    okx_ts = float(_STATIC_MULT_CACHE.get("okx_ctval_ts", 0.0))
    mexc_ts = float(_STATIC_MULT_CACHE.get("mexc_csize_ts", 0.0))
    okx_ttl = 1800.0 if _STATIC_MULT_CACHE.get("okx_ctval") else 30.0
    mexc_ttl = 1800.0 if _STATIC_MULT_CACHE.get("mexc_csize") else 30.0

    if (now - okx_ts) >= okx_ttl:
        _STATIC_MULT_CACHE["okx_ctval_ts"] = now
        try:
            r_ok = client.get("https://www.okx.com/api/v5/public/instruments?instType=SWAP", timeout=3.5).json()
            ct_map = {}
            for it in r_ok.get("data", []):
                iid = str(it.get("instId") or "")
                if iid.endswith("-USDT-SWAP"):
                    ct_map[iid] = _f(it.get("ctVal"), 1.0)
            if ct_map:
                _STATIC_MULT_CACHE["okx_ctval"] = ct_map
        except Exception as exc:
            logger.warning("OKX ctVal refresh failed: %s", exc)

    if (now - mexc_ts) >= mexc_ttl:
        _STATIC_MULT_CACHE["mexc_csize_ts"] = now
        for dom in ("https://contract.mexc.fm", "https://contract.mexc.co", "https://contract.mexc.com"):
            try:
                r_mx = client.get(f"{dom}/api/v1/contract/detail", timeout=4.5).json()
                cs_map = {}
                for it in r_mx.get("data", []) or []:
                    sym = str(it.get("symbol") or "")
                    if sym.endswith("_USDT"):
                        cs_map[sym] = _f(it.get("contractSize"))
                if cs_map:
                    _STATIC_MULT_CACHE["mexc_csize"] = cs_map
                    break
            except Exception:
                continue
    _STATIC_MULT_CACHE["ts"] = now


# ---------------------------------------------------------------------------
# Full-Market Batch Venue Fetchers (indexes ALL active coins in memory)
# ---------------------------------------------------------------------------

def _note_binance_rate_limit(resp: httpx.Response) -> bool:
    if resp.status_code not in (418, 429):
        return False
    now = time.time()
    ban_until = now + 120.0
    m = re.search(r"banned until\s+(\d{10,16})", resp.text or "")
    if m:
        try:
            ts = int(m.group(1))
            ban_until = max(ban_until, (ts / 1000.0 if ts > 10_000_000_000 else float(ts)) + 5.0)
        except Exception:
            pass
    _STATIC_MULT_CACHE["binance_ban_until"] = max(_STATIC_MULT_CACHE.get("binance_ban_until", 0.0), ban_until)
    logger.warning("Binance rate-limited (HTTP %s); pausing direct Binance calls for %.0fs", resp.status_code, ban_until - now)
    return True


def _fetch_binance(proxy_url: str | None) -> dict[str, Any]:
    now = time.time()
    if now < _STATIC_MULT_CACHE.get("binance_ban_until", 0.0):
        return {"venue": "binance", "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    with _make_client(proxy_url, timeout=4.5) as c:
        need_heavy = (now - _STATIC_MULT_CACHE.get("binance_market_ts", 0.0)) > 10.0 or not _STATIC_MULT_CACHE.get("binance_t24_list")
        need_bbo = need_heavy or (now - _STATIC_MULT_CACHE.get("binance_bt_ts", 0.0)) >= 0.55 or not _STATIC_MULT_CACHE.get("binance_bt_map")
        if need_bbo:
            r_bt = c.get("https://fapi.binance.com/fapi/v1/ticker/bookTicker", timeout=2.5)
            if _note_binance_rate_limit(r_bt) or r_bt.status_code != 200:
                if not _STATIC_MULT_CACHE.get("binance_t24_list"):
                    return {"venue": "binance", "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}
            else:
                bt_json = r_bt.json() or []
                if isinstance(bt_json, list) and bt_json:
                    _STATIC_MULT_CACHE["binance_bt_map"] = {
                        x["symbol"]: x for x in bt_json if isinstance(x, dict) and str(x.get("symbol", "")).endswith("USDT")
                    }
                    _STATIC_MULT_CACHE["binance_bt_ts"] = time.time()
        if need_heavy:
            r_24 = c.get("https://fapi.binance.com/fapi/v1/ticker/24hr", timeout=4.0)
            if not _note_binance_rate_limit(r_24) and r_24.status_code == 200:
                t24_json = r_24.json() or []
                if isinstance(t24_json, list) and t24_json:
                    _STATIC_MULT_CACHE["binance_t24_list"] = t24_json
                    _STATIC_MULT_CACHE["binance_market_ts"] = time.time()
            r_pi = c.get("https://fapi.binance.com/fapi/v1/premiumIndex", timeout=3.5)
            if not _note_binance_rate_limit(r_pi) and r_pi.status_code == 200:
                pi_json = r_pi.json() or []
                if isinstance(pi_json, list) and pi_json:
                    _STATIC_MULT_CACHE["binance_pi_map"] = {x["symbol"]: x for x in pi_json if isinstance(x, dict) and "symbol" in x}

        bt_map = _STATIC_MULT_CACHE.get("binance_bt_map") or {}
        t24_list = _STATIC_MULT_CACHE.get("binance_t24_list") or []
        pi_map = _STATIC_MULT_CACHE.get("binance_pi_map") or {}
        if not t24_list:
            return {"venue": "binance", "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}

        # Refresh Binance funding intervals (1h / 4h / 8h) every 10 minutes
        if now - _STATIC_MULT_CACHE["binance_funding_info_ts"] > 600:
            _STATIC_MULT_CACHE["binance_funding_info_ts"] = now
            try:
                r_fi = c.get("https://fapi.binance.com/fapi/v1/fundingInfo", timeout=3.5)
                if not _note_binance_rate_limit(r_fi) and r_fi.status_code == 200:
                    fi_list = r_fi.json() or []
                    if isinstance(fi_list, list):
                        for fi in fi_list:
                            fsym = str(fi.get("symbol") or "")
                            if fsym:
                                _STATIC_MULT_CACHE["binance_funding_interval"][fsym] = _f(fi.get("fundingIntervalHours"), 8.0)
            except Exception:
                pass

        # Refresh Binance TRADIFI_PERPETUAL symbol set once per hour (tiny set[str], auto-tags all 270+ stock/commodity perps)
        if now - _STATIC_MULT_CACHE.get("binance_tradfi_ts", 0.0) > 3600:
            _STATIC_MULT_CACHE["binance_tradfi_ts"] = now
            try:
                r_ei = c.get("https://fapi.binance.com/fapi/v1/exchangeInfo", timeout=4.5)
                if not _note_binance_rate_limit(r_ei) and r_ei.status_code == 200:
                    ei_data = r_ei.json() or {}
                    tf_set: set[str] = set()
                    for s_it in ei_data.get("symbols") or []:
                        ctype = str(s_it.get("contractType") or "").upper()
                        subs = [str(x).upper() for x in (s_it.get("underlyingSubType") or [])]
                        if "TRADIFI" in ctype or "TRADFI" in ctype or any(k in sub for sub in subs for k in ("TRADFI", "STOCK", "EQUITY", "COMMODITY")):
                            ba = re.sub(r"[^A-Z0-9]", "", str(s_it.get("baseAsset") or "").upper())
                            if ba:
                                tf_set.add(ba)
                    if tf_set:
                        _STATIC_MULT_CACHE["binance_tradfi_syms"] = tf_set
                    del ei_data
            except Exception:
                pass

        if now - _STATIC_MULT_CACHE["binance_oi_ts"] > 45:
            _STATIC_MULT_CACHE["binance_oi_ts"] = now
            # Priority tier: Core + Watchlist + High-Freq OI Watch + Recent Views + Top 30 Volume + Top 15 Movers
            t24_usdt = [x for x in t24_list if str(x.get("symbol") or "").endswith("USDT") and _f(x.get("quoteVolume")) > 1000]
            top_vol_syms = [
                str(x["symbol"])
                for x in sorted(t24_usdt, key=lambda r: _f(r.get("quoteVolume")), reverse=True)[:30]
            ]
            top_mov_syms = [
                str(x["symbol"])
                for x in sorted(t24_usdt, key=lambda r: abs(_f(r.get("priceChangePercent"))), reverse=True)[:15]
            ]
            with _CACHE_LOCK:
                recent_views = {sym for sym, seen in _RECENT_OI_VIEWS.items() if time.monotonic() - seen < 300}
                hf_snap = set(_HIGH_FREQ_OI_SYMS)
            prio_bases = (
                {c_it["sym"] for c_it in CORE_COINS}
                | set(get_watchlist())
                | set(_ON_DEMAND_OI_SYMS)
                | hf_snap
                | recent_views
            )
            raw_targets: list[str] = []
            seen_rt: set[str] = set()
            for bsym in prio_bases:
                for cand in (f"1000{bsym}USDT", f"1M{bsym}USDT", f"1000000{bsym}USDT", f"{bsym}USDT"):
                    if cand in bt_map and cand not in seen_rt:
                        seen_rt.add(cand)
                        raw_targets.append(cand)
            for rs_k in top_vol_syms + top_mov_syms:
                if rs_k in bt_map and rs_k not in seen_rt:
                    seen_rt.add(rs_k)
                    raw_targets.append(rs_k)

            # Rolling long-tail tier: sweep 40 remaining liquid symbols per cycle within 6.5s deadline
            all_usdt_syms = sorted(
                str(x["symbol"]) for x in t24_usdt
                if str(x["symbol"]) in bt_map and str(x["symbol"]) not in seen_rt and _f(x.get("quoteVolume")) >= 20_000
            )
            _STATIC_MULT_CACHE["binance_expected_oi_cnt"] = len(seen_rt) + len(all_usdt_syms)
            wrapped_bn = False
            if all_usdt_syms:
                cur_idx = int(_STATIC_MULT_CACHE.get("binance_oi_cursor", 0)) % len(all_usdt_syms)
                tail_slice = all_usdt_syms[cur_idx : cur_idx + 40]
                if len(tail_slice) < 40 and len(all_usdt_syms) > 40:
                    tail_slice += all_usdt_syms[: 40 - len(tail_slice)]
                next_idx = cur_idx + 40
                if next_idx >= len(all_usdt_syms):
                    wrapped_bn = True
                _STATIC_MULT_CACHE["binance_oi_cursor"] = next_idx % len(all_usdt_syms)
                raw_targets.extend(tail_slice)
            else:
                wrapped_bn = True

            def _run_bn_oi_bg(targets_snap: list[str] = list(raw_targets), wrap_snap: bool = wrapped_bn) -> None:
                stop_flag = threading.Event()
                bn_deadline = time.monotonic() + 6.5

                def _one_oi(rs: str) -> tuple[str, float | None, bool, str]:
                    if stop_flag.is_set():
                        return rs, None, False, "rate_limited"
                    if time.monotonic() >= bn_deadline:
                        return rs, None, False, "__skip__"
                    try:
                        with _make_client(proxy_url, timeout=2.2) as oc:
                            resp = oc.get(f"https://fapi.binance.com/fapi/v1/openInterest?symbol={rs}", timeout=2.0)
                        if _note_binance_rate_limit(resp):
                            stop_flag.set()
                            return rs, None, False, f"http_{resp.status_code}"
                        if resp.status_code != 200:
                            return rs, None, False, f"http_{resp.status_code}"
                        roi = resp.json() or {}
                        if roi.get("openInterest") is None:
                            return rs, None, False, "empty_field"
                        return rs, _f(roi.get("openInterest")), True, ""
                    except Exception as exc:
                        return rs, None, False, type(exc).__name__

                ts_oi = time.time()
                with ThreadPoolExecutor(max_workers=4) as oi_pool:
                    for rs_k, oi_v, oi_ok, oi_err in oi_pool.map(_one_oi, targets_snap):
                        if oi_err != "__skip__":
                            _write_oi_cache(_STATIC_MULT_CACHE["binance_oi"], rs_k, oi_v, ts_oi, oi_ok, oi_err)
                if wrap_snap and not stop_flag.is_set():
                    _STATIC_MULT_CACHE["binance_sweep_rounds"] = int(_STATIC_MULT_CACHE.get("binance_sweep_rounds", 0)) + 1

            _spawn_async_oi_sweep("binance", _run_bn_oi_bg)

        fi_map = _STATIC_MULT_CACHE["binance_funding_interval"]
        bt_fresh_ts = float(_STATIC_MULT_CACHE.get("binance_bt_ts", 0.0))
        mkt_ts = float(_STATIC_MULT_CACHE.get("binance_market_ts", now))
        bn_fetched_ms = int(max(bt_fresh_ts, mkt_ts) * 1000)
        bbo_newer = bt_fresh_ts > mkt_ts
        now_ms = int(time.time() * 1000)
        for it in t24_list:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            qv = _f(it.get("quoteVolume"))
            last_t24 = _f(it.get("lastPrice"))
            if last_t24 <= 0 or qv <= 1000:
                continue
            tot_vol += qv
            pairs += 1
            base, mult = _split_symbol_mult(sym[:-4])
            bt = bt_map.get(sym, {})
            pi = pi_map.get(sym, {})
            bid_raw_orig = _f(bt.get("bidPrice"))
            ask_raw_orig = _f(bt.get("askPrice"))
            has_real_bbo = bid_raw_orig > 0 and ask_raw_orig > 0 and bid_raw_orig <= ask_raw_orig * 1.05
            last_raw = ((bid_raw_orig + ask_raw_orig) * 0.5) if (bbo_newer and has_real_bbo) else last_t24
            bid_raw = bid_raw_orig if bid_raw_orig > 0 else last_raw
            ask_raw = ask_raw_orig if ask_raw_orig > 0 else last_raw
            mark_raw = _f(pi.get("markPrice"), last_raw)
            idx_raw = _f(pi.get("indexPrice"), last_raw)
            raw_oi_opt, oi_ts_ms, oi_status, oi_reason = _read_oi_cache_state(
                _STATIC_MULT_CACHE["binance_oi"], sym, now, fresh_age_sec=720.0, max_retain_sec=3600.0
            )
            px_ref = mark_raw if mark_raw > 0 else last_raw
            if oi_status == "ok" and raw_oi_opt is not None:
                oi_coin = raw_oi_opt * mult
                oi_u = raw_oi_opt * px_ref
                oi_last_c = oi_coin
                oi_last_u = oi_u
            else:
                oi_coin = 0.0
                oi_u = 0.0
                oi_last_c = (raw_oi_opt * mult) if raw_oi_opt is not None else 0.0
                oi_last_u = (raw_oi_opt * px_ref) if raw_oi_opt is not None else 0.0
            tot_oi += oi_u
            src_trade_ms = int(_f(it.get("closeTime")))
            t_cnt = int(_f(it.get("count"))) if it.get("count") is not None else None
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=bool(bt),
                source_trade_ms=src_trade_ms, now_ms=now_ms, trade_count=t_cnt,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": sym,
                    "last": last_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": idx_raw / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(bt.get("bidQty")) * bid_raw,
                    "askDepthU": _f(bt.get("askQty")) * ask_raw,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status,
                    "oiReason": oi_reason,
                    "oiLastValidCoin": oi_last_c if oi_status == "stale" else None,
                    "oiLastValidU": oi_last_u if oi_status == "stale" else None,
                    "fundingPct": round(_f(pi.get("lastFundingRate")) * 100.0, 4),
                    "fundingIntervalH": fi_map.get(sym, 8.0),
                    "nextFundingMs": int(_f(pi.get("nextFundingTime"))),
                    "chgPct": _f(it.get("priceChangePercent")),
                    "sourceTradeMs": src_trade_ms or None,
                    "fetchedAtMs": bn_fetched_ms,
                    "oiFetchedAtMs": oi_ts_ms or None,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )

        if (now - _STATIC_MULT_CACHE.get("binance_spot_ts", 0.0)) > 15.0 or not _STATIC_MULT_CACHE.get("binance_spot"):
            try:
                sp_bt, sp_24 = {}, []
                for sp_host in ("https://data-api.binance.vision", "https://api.binance.com"):
                    try:
                        sp_bt = {x["symbol"]: x for x in (c.get(f"{sp_host}/api/v3/ticker/bookTicker", timeout=4.0).json() or []) if isinstance(x, dict) and str(x.get("symbol", "")).endswith("USDT")}
                        sp_24 = c.get(f"{sp_host}/api/v3/ticker/24hr", timeout=4.5).json() or []
                        if isinstance(sp_24, list) and sp_24:
                            break
                    except Exception:
                        continue
                now_ms = int(time.time() * 1000)
                fresh_spot: dict[str, dict[str, Any]] = {}
                for it in sp_24:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT"):
                        continue
                    last_raw = _f(it.get("lastPrice"))
                    qv = _f(it.get("quoteVolume"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    # Skip delisted/frozen Binance spot pairs (e.g. old LITUSDT: bid=0, ask=0, closeTime weeks old)
                    close_ms = int(_f(it.get("closeTime")))
                    if close_ms > 0 and (now_ms - close_ms) > 6 * 3_600_000:
                        continue
                    if int(_f(it.get("count"))) <= 0:
                        continue
                    bt = sp_bt.get(sym, {})
                    bid = _f(bt.get("bidPrice"))
                    ask = _f(bt.get("askPrice"))
                    if bt and (bid <= 0 or ask <= 0):
                        continue
                    base = sym[:-4].upper()
                    fresh_spot[base] = {
                        "code": sym,
                        "last": last_raw,
                        "bid": bid if bid > 0 else last_raw,
                        "ask": ask if ask > 0 else last_raw,
                        "bidDepthU": _f(bt.get("bidQty")) * (bid if bid > 0 else last_raw),
                        "askDepthU": _f(bt.get("askQty")) * (ask if ask > 0 else last_raw),
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": _f(it.get("priceChangePercent")),
                        "sourceTradeMs": close_ms or None,
                        "fetchedAtMs": now_ms,
                        "hasRealBbo": bid > 0 and ask > 0,
                        "quoteQuality": "ok",
                        "quoteQualityReason": "",
                    }
                if fresh_spot:
                    _STATIC_MULT_CACHE["binance_spot"] = fresh_spot
                    _STATIC_MULT_CACHE["binance_spot_ts"] = now
            except Exception:
                pass
        elif (now - _STATIC_MULT_CACHE.get("binance_spot_bt_ts", 0.0)) >= 1.8 and _STATIC_MULT_CACHE.get("binance_spot"):
            # Fast 1.8s Spot BBO overlay without fetching heavy 24hr payload
            try:
                for sp_host in ("https://data-api.binance.vision", "https://api.binance.com"):
                    try:
                        sp_bt_fast = c.get(f"{sp_host}/api/v3/ticker/bookTicker", timeout=2.5).json() or []
                        if isinstance(sp_bt_fast, list) and sp_bt_fast:
                            bt_now_ms = int(time.time() * 1000)
                            cached_sp = _STATIC_MULT_CACHE["binance_spot"]
                            for x in sp_bt_fast:
                                sym_s = str(x.get("symbol") or "")
                                if not sym_s.endswith("USDT"):
                                    continue
                                base_s = sym_s[:-4].upper()
                                row_s = cached_sp.get(base_s)
                                if not row_s:
                                    continue
                                b_s, a_s = _f(x.get("bidPrice")), _f(x.get("askPrice"))
                                if b_s > 0 and a_s > 0:
                                    row_s["bid"] = b_s
                                    row_s["ask"] = a_s
                                    row_s["last"] = (b_s + a_s) * 0.5
                                    row_s["bidDepthU"] = _f(x.get("bidQty")) * b_s
                                    row_s["askDepthU"] = _f(x.get("askQty")) * a_s
                                    row_s["fetchedAtMs"] = bt_now_ms
                                    row_s["hasRealBbo"] = True
                            _STATIC_MULT_CACHE["binance_spot_bt_ts"] = time.time()
                            break
                    except Exception:
                        continue
            except Exception:
                pass
        # Enforce 60s max-age on local Binance spot cache so stale quotes yield to grace/expiry (N31)
        spot = dict(_STATIC_MULT_CACHE.get("binance_spot") or {}) if (now - _STATIC_MULT_CACHE.get("binance_spot_ts", 0.0)) <= 60.0 else {}
    return {"venue": "binance", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_okx(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    with _make_client(proxy_url, timeout=5.0) as c:
        _refresh_static_mults(c)
        ct_map = _STATIC_MULT_CACHE["okx_ctval"]
        sw_list = (c.get("https://www.okx.com/api/v5/market/tickers?instType=SWAP", timeout=2.5).json() or {}).get("data", [])
        perp_fetched_ms = int(time.time() * 1000)

        # M6: Explicitly verify OKX bulk OI status (throttled to 6s off 1s price hot-path) so rate-limit/timeout NEVER masquerades as genuine 0 OI
        need_okx_oi_mk = (now - float(_STATIC_MULT_CACHE.get("okx_oi_mk_ts", 0.0))) >= 6.0 or not _STATIC_MULT_CACHE.get("okx_oi_state")
        if need_okx_oi_mk:
            oi_fetch_ok = False
            oi_err_reason = ""
            oi_map: dict[str, float] = {}
            oi_ccy_map: dict[str, float] = {}
            try:
                r_oi = c.get("https://www.okx.com/api/v5/public/open-interest?instType=SWAP", timeout=4.0)
                if r_oi.status_code != 200:
                    oi_err_reason = f"http_{r_oi.status_code}"
                else:
                    j_oi = r_oi.json() or {}
                    code_oi = str(j_oi.get("code") or "")
                    oi_list = j_oi.get("data")
                    if code_oi != "0" or not isinstance(oi_list, list) or not oi_list:
                        oi_err_reason = f"api_code_{code_oi or 'empty'}"
                    else:
                        for x in oi_list:
                            if not isinstance(x, dict):
                                continue
                            iid_x = str(x.get("instId") or "")
                            if not iid_x.endswith("-USDT-SWAP"):
                                continue
                            if x.get("oiUsd") is None and x.get("oiCcy") is None:
                                continue
                            oi_map[iid_x] = _f(x.get("oiUsd"))
                            oi_ccy_map[iid_x] = _f(x.get("oiCcy"))
                        oi_fetch_ok = bool(oi_map)
                        if not oi_fetch_ok:
                            oi_err_reason = "empty_usdt_swap_oi"
            except Exception as exc:
                oi_err_reason = type(exc).__name__

            mk_map: dict[str, float] = dict(_STATIC_MULT_CACHE.get("okx_mk_map") or {})
            try:
                mk_list = (c.get("https://www.okx.com/api/v5/public/mark-price?instType=SWAP", timeout=3.5).json() or {}).get("data", [])
                if mk_list:
                    mk_map = {str(x.get("instId") or ""): _f(x.get("markPx")) for x in mk_list if _f(x.get("markPx")) > 0}
                    _STATIC_MULT_CACHE["okx_mk_map"] = mk_map
            except Exception:
                pass

            prev_oi_state = _STATIC_MULT_CACHE.get("okx_oi_state")
            if oi_fetch_ok or not prev_oi_state:
                _STATIC_MULT_CACHE["okx_oi_state"] = {
                    "ok": oi_fetch_ok,
                    "err": oi_err_reason,
                    "oi_map": oi_map,
                    "oi_ccy_map": oi_ccy_map,
                    "ts_ms": int(time.time() * 1000) if oi_fetch_ok else None,
                }
            _STATIC_MULT_CACHE["okx_oi_mk_ts"] = time.time()

        oi_state = _STATIC_MULT_CACHE.get("okx_oi_state") or {}
        oi_fetch_ok = bool(oi_state.get("ok"))
        oi_err_reason = str(oi_state.get("err") or "")
        oi_map = oi_state.get("oi_map") or {}
        oi_ccy_map = oi_state.get("oi_ccy_map") or {}
        oi_fetched_ms_cached = oi_state.get("ts_ms")
        mk_map = _STATIC_MULT_CACHE.get("okx_mk_map") or {}

        # M2: Bulk OKX live funding rates & real settlement intervals via instId=ANY (cached 60s / retry 30s on empty)
        okx_f_ttl = 60.0 if _STATIC_MULT_CACHE.get("okx_funding_map") else 30.0
        if (now - float(_STATIC_MULT_CACHE.get("okx_funding_ts", 0.0))) >= okx_f_ttl:
            _STATIC_MULT_CACHE["okx_funding_ts"] = now
            try:
                r_fr = c.get("https://www.okx.com/api/v5/public/funding-rate?instId=ANY", timeout=4.5)
                if r_fr.status_code == 200:
                    j_fr = r_fr.json() or {}
                    fr_list = j_fr.get("data") or []
                    if str(j_fr.get("code") or "") == "0" and isinstance(fr_list, list) and fr_list:
                        new_okx_f: dict[str, dict[str, Any]] = {}
                        for fit in fr_list:
                            fiid = str(fit.get("instId") or "")
                            if not fiid.endswith("-USDT-SWAP"):
                                continue
                            raw_fr = fit.get("fundingRate")
                            fp_val: float | None = None
                            if raw_fr is not None and str(raw_fr).strip() != "":
                                try:
                                    fpf = float(raw_fr) * 100.0
                                    if math.isfinite(fpf):
                                        fp_val = round(fpf, 4)
                                except Exception:
                                    fp_val = None
                            ft = int(_f(fit.get("fundingTime")))
                            nft = int(_f(fit.get("nextFundingTime")))
                            pft = int(_f(fit.get("prevFundingTime")))
                            int_h: float | None = None
                            if nft > ft > 0:
                                cand_h = round((nft - ft) / 3_600_000.0, 2)
                                if 0.0 < cand_h <= 24.0:
                                    int_h = cand_h
                            elif ft > pft > 0:
                                cand_h = round((ft - pft) / 3_600_000.0, 2)
                                if 0.0 < cand_h <= 24.0:
                                    int_h = cand_h
                            new_okx_f[fiid] = {
                                "fundingPct": fp_val,
                                "fundingIntervalH": int_h,
                                "nextFundingMs": ft,
                            }
                        if new_okx_f:
                            _STATIC_MULT_CACHE["okx_funding_map"] = new_okx_f
            except Exception:
                pass
        okx_f_map = _STATIC_MULT_CACHE.get("okx_funding_map") or {}
        tot_oi = sum(oi_map.values())

        now_ms = perp_fetched_ms
        for it in sw_list:
            iid = str(it.get("instId") or "")
            if not iid.endswith("-USDT-SWAP"):
                continue
            last_raw = _f(it.get("last"))
            qv = _f(it.get("volCcy24h")) * last_raw
            if last_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            tot_vol += qv
            ct_val = ct_map.get(iid, 1.0)
            base, mult = _split_symbol_mult(iid[:-10])
            bid_orig = _f(it.get("bidPx"))
            ask_orig = _f(it.get("askPx"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            open24 = _f(it.get("open24h"), last_raw)
            mark_raw = mk_map.get(iid, 0.0)
            if oi_fetch_ok and iid in oi_map:
                oi_status = "ok"
                oi_reason = ""
                oi_u = oi_map[iid]
                oi_coin = oi_ccy_map.get(iid, 0.0) * mult
                if oi_coin <= 0 and oi_u > 0 and last_raw > 0:
                    oi_coin = oi_u / (last_raw / mult)
                oi_ts_out: int | None = oi_fetched_ms_cached or now_ms
            else:
                oi_status = "missing"
                oi_reason = oi_err_reason or "oi_contract_missing"
                oi_u = 0.0
                oi_coin = 0.0
                oi_ts_out = None
            f_entry = okx_f_map.get(iid) or {}
            src_ts = int(_f(it.get("ts")))
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=src_ts, now_ms=now_ms,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": iid,
                    "last": last_raw / mult,
                    "markPx": (mark_raw / mult) if mark_raw > 0 else 0.0,
                    "indexPx": 0.0,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(it.get("bidSz")) * ct_val * bid_raw,
                    "askDepthU": _f(it.get("askSz")) * ct_val * ask_raw,
                    "vol24hU": qv,
                    "oiCoinEstimated": oi_status == "ok" and oi_ccy_map.get(iid, 0.0) <= 0 and oi_u > 0,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status,
                    "oiReason": oi_reason,
                    "oiFetchedAtMs": oi_ts_out,
                    "fundingPct": f_entry.get("fundingPct"),
                    "fundingIntervalH": f_entry.get("fundingIntervalH"),
                    "nextFundingMs": int(f_entry.get("nextFundingMs") or 0),
                    "chgPct": ((last_raw - open24) / open24 * 100.0) if open24 > 0 else 0.0,
                    "sourceTradeMs": src_ts or None,
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )

        need_okx_spot = (time.time() - float(_STATIC_MULT_CACHE.get("okx_spot_ts", 0.0))) >= 3.0 or not _STATIC_MULT_CACHE.get("okx_spot_dict")
        if need_okx_spot:
            try:
                sp_list = (c.get("https://www.okx.com/api/v5/market/tickers?instType=SPOT", timeout=3.5).json() or {}).get("data", [])
                sp_now_ms = int(time.time() * 1000)
                for it in sp_list:
                    iid = str(it.get("instId") or "")
                    if not iid.endswith("-USDT"):
                        continue
                    last_raw = _f(it.get("last"))
                    qv = _f(it.get("volCcy24h"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    base = iid[:-5].upper()
                    bid_orig = _f(it.get("bidPx"))
                    ask_orig = _f(it.get("askPx"))
                    has_real_bbo = bid_orig > 0 and ask_orig > 0
                    bid_raw = bid_orig if bid_orig > 0 else last_raw
                    ask_raw = ask_orig if ask_orig > 0 else last_raw
                    open24 = _f(it.get("open24h"), last_raw)
                    src_ts = int(_f(it.get("ts")))
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=src_ts, now_ms=sp_now_ms,
                    )
                    spot[base] = {
                        "code": iid,
                        "last": last_raw,
                        "bid": bid_raw,
                        "ask": ask_raw,
                        "bidDepthU": _f(it.get("bidSz")) * bid_raw,
                        "askDepthU": _f(it.get("askSz")) * ask_raw,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": ((last_raw - open24) / open24 * 100.0) if open24 > 0 else 0.0,
                        "sourceTradeMs": src_ts or None,
                        "fetchedAtMs": sp_now_ms,
                        "hasRealBbo": has_real_bbo,
                        "quoteQuality": q_qual,
                        "quoteQualityReason": q_reason,
                    }
                if spot:
                    _STATIC_MULT_CACHE["okx_spot_dict"] = spot
                    _STATIC_MULT_CACHE["okx_spot_ts"] = time.time()
            except Exception:
                pass
        if not spot:
            spot = dict(_STATIC_MULT_CACHE.get("okx_spot_dict") or {})
    return {"venue": "okx", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_bybit(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    with _make_client(proxy_url, timeout=4.5) as c:
        lin_list = ((c.get("https://api.bybit.com/v5/market/tickers?category=linear", timeout=2.5).json() or {}).get("result") or {}).get("list", [])
        now_ms = int(time.time() * 1000)
        for it in lin_list:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            last_raw = _f(it.get("lastPrice"))
            qv = _f(it.get("turnover24h"))
            if last_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            # P0-1: Standard single-sided OI (prefer singleOpenInterestValue / singleOpenInterest, fallback double * 0.5)
            has_bybit_oi = any(
                it.get(k) is not None and str(it.get(k)).strip() != ""
                for k in ("singleOpenInterestValue", "openInterestValue", "singleOpenInterest", "openInterest")
            )
            if has_bybit_oi:
                raw_single_u = _f(it.get("singleOpenInterestValue"))
                oi_u = raw_single_u if raw_single_u > 0 else (_f(it.get("openInterestValue")) * 0.5)
                raw_single_c = _f(it.get("singleOpenInterest"))
                if raw_single_c <= 0 and _f(it.get("openInterest")) > 0:
                    raw_single_c = _f(it.get("openInterest")) * 0.5
                oi_status_bb = "ok"
                oi_reason_bb = ""
            else:
                oi_u = 0.0
                raw_single_c = 0.0
                oi_status_bb = "missing"
                oi_reason_bb = "empty_oi_field"
            tot_vol += qv
            tot_oi += oi_u
            base, mult = _split_symbol_mult(sym[:-4])
            bid_orig = _f(it.get("bid1Price"))
            ask_orig = _f(it.get("ask1Price"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            mark_raw = _f(it.get("markPrice"), last_raw)
            idx_raw = _f(it.get("indexPrice"), last_raw)
            oi_coin = raw_single_c * mult
            if oi_status_bb == "ok" and oi_coin <= 0 and oi_u > 0:
                oi_coin = oi_u / (last_raw / mult)
            bb_fi_raw = _f(it.get("fundingIntervalHour"))
            bb_fi = bb_fi_raw if 0.0 < bb_fi_raw <= 24.0 else None
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=0, now_ms=now_ms,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": sym,
                    "last": last_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": idx_raw / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(it.get("bid1Size")) * bid_raw,
                    "askDepthU": _f(it.get("ask1Size")) * ask_raw,
                    "vol24hU": qv,
                    "oiCoinEstimated": oi_status_bb == "ok" and raw_single_c <= 0 and oi_u > 0,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status_bb,
                    "oiReason": oi_reason_bb,
                    "oiFetchedAtMs": now_ms if oi_status_bb == "ok" else None,
                    "fundingPct": round(_f(it.get("fundingRate")) * 100.0, 4) if it.get("fundingRate") not in (None, "") else None,
                    "fundingIntervalH": bb_fi,
                    "nextFundingMs": int(_f(it.get("nextFundingTime"))),
                    "chgPct": _f(it.get("price24hPcnt")) * 100.0,
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )

        need_bb_spot = (time.time() - float(_STATIC_MULT_CACHE.get("bybit_spot_ts", 0.0))) >= 3.0 or not _STATIC_MULT_CACHE.get("bybit_spot_dict")
        if need_bb_spot:
            try:
                sp_list = ((c.get("https://api.bybit.com/v5/market/tickers?category=spot", timeout=3.5).json() or {}).get("result") or {}).get("list", [])
                sp_now_ms = int(time.time() * 1000)
                for it in sp_list:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT"):
                        continue
                    last_raw = _f(it.get("lastPrice"))
                    qv = _f(it.get("turnover24h"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    base = sym[:-4].upper()
                    bid_orig = _f(it.get("bid1Price"))
                    ask_orig = _f(it.get("ask1Price"))
                    has_real_bbo = bid_orig > 0 and ask_orig > 0
                    bid_raw = bid_orig if bid_orig > 0 else last_raw
                    ask_raw = ask_orig if ask_orig > 0 else last_raw
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=0, now_ms=sp_now_ms,
                    )
                    spot[base] = {
                        "code": sym,
                        "last": last_raw,
                        "bid": bid_raw,
                        "ask": ask_raw,
                        "bidDepthU": _f(it.get("bid1Size")) * bid_raw,
                        "askDepthU": _f(it.get("ask1Size")) * ask_raw,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": _f(it.get("price24hPcnt")) * 100.0,
                        "fetchedAtMs": sp_now_ms,
                        "hasRealBbo": has_real_bbo,
                        "quoteQuality": q_qual,
                        "quoteQualityReason": q_reason,
                    }
                if spot:
                    _STATIC_MULT_CACHE["bybit_spot_dict"] = spot
                    _STATIC_MULT_CACHE["bybit_spot_ts"] = time.time()
            except Exception:
                pass
        if not spot:
            spot = dict(_STATIC_MULT_CACHE.get("bybit_spot_dict") or {})
    return {"venue": "bybit", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_gate(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    now_ms = int(now * 1000)
    with _make_client(proxy_url, timeout=5.0) as c:
        # Refresh Gate contract funding intervals hourly (gives real 2h/4h/8h intervals across all contracts)
        g_ct_ttl = 3600.0 if _STATIC_MULT_CACHE.get("gate_funding_interval") else 60.0
        if (now - float(_STATIC_MULT_CACHE.get("gate_contracts_ts", 0.0))) >= g_ct_ttl:
            _STATIC_MULT_CACHE["gate_contracts_ts"] = now
            try:
                ct_list = c.get("https://api.gateio.ws/api/v4/futures/usdt/contracts", timeout=4.5).json() or []
                if isinstance(ct_list, list) and ct_list:
                    fi_map: dict[str, float] = {}
                    for ct in ct_list:
                        cname = str(ct.get("name") or "")
                        fsec = _f(ct.get("funding_interval"))
                        if cname and fsec > 0:
                            fi_map[cname] = round(fsec / 3600.0, 2)
                    if fi_map:
                        _STATIC_MULT_CACHE["gate_funding_interval"] = fi_map
            except Exception:
                pass
        gate_fi_map = _STATIC_MULT_CACHE.get("gate_funding_interval") or {}

        fut_list = c.get("https://api.gateio.ws/api/v4/futures/usdt/tickers", timeout=2.5).json() or []
        now_ms = int(time.time() * 1000)
        for it in fut_list:
            con = str(it.get("contract") or "")
            if not con.endswith("_USDT"):
                continue
            last_raw = _f(it.get("last"))
            qv = _f(it.get("volume_24h_settle") or it.get("volume_24h_quote"))
            if last_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            qmul = max(0.0, _f(it.get("quanto_multiplier")))
            mark_raw = _f(it.get("mark_price"), last_raw)
            idx_raw = _f(it.get("index_price"), last_raw)
            has_gate_oi = (it.get("total_size") is not None and str(it.get("total_size")).strip() != "" and qmul > 0.0)
            if has_gate_oi:
                # P0-1: Gate tickers.total_size is double-sided (exact 2.0x contracts.position_size); halve to single-sided
                single_size = _f(it.get("total_size")) * 0.5
                oi_u = single_size * qmul * mark_raw
                oi_status_gt = "ok"
                oi_reason_gt = ""
            else:
                single_size = 0.0
                oi_u = 0.0
                oi_status_gt = "missing"
                oi_reason_gt = "missing_quanto_mult" if qmul <= 0.0 else "empty_oi_field"
            tot_vol += qv
            tot_oi += oi_u
            base, mult = _split_symbol_mult(con[:-5])
            oi_coin = single_size * qmul * mult if has_gate_oi else 0.0
            bid_orig = _f(it.get("highest_bid"))
            ask_orig = _f(it.get("lowest_ask"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=0, now_ms=now_ms,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": con,
                    "last": last_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": idx_raw / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(it.get("highest_size")) * qmul * bid_raw,
                    "askDepthU": _f(it.get("lowest_size")) * qmul * ask_raw,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status_gt,
                    "oiReason": oi_reason_gt,
                    "oiFetchedAtMs": now_ms if oi_status_gt == "ok" else None,
                    "fundingPct": round(_f(it.get("funding_rate")) * 100.0, 4) if it.get("funding_rate") not in (None, "") else None,
                    "fundingIntervalH": gate_fi_map.get(con),
                    "nextFundingMs": 0,
                    "chgPct": _f(it.get("change_percentage")),
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )

        need_gate_spot = (time.time() - float(_STATIC_MULT_CACHE.get("gate_spot_ts", 0.0))) >= 3.0 or not _STATIC_MULT_CACHE.get("gate_spot_dict")
        if need_gate_spot:
            try:
                sp_list = c.get("https://api.gateio.ws/api/v4/spot/tickers", timeout=3.5).json() or []
                sp_now_ms = int(time.time() * 1000)
                for it in sp_list:
                    cp_id = str(it.get("currency_pair") or "")
                    if not cp_id.endswith("_USDT"):
                        continue
                    last_raw = _f(it.get("last"))
                    qv = _f(it.get("quote_volume"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    base = cp_id[:-5].upper()
                    bid_orig = _f(it.get("highest_bid"))
                    ask_orig = _f(it.get("lowest_ask"))
                    has_real_bbo = bid_orig > 0 and ask_orig > 0
                    bid_raw = bid_orig if bid_orig > 0 else last_raw
                    ask_raw = ask_orig if ask_orig > 0 else last_raw
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=0, now_ms=sp_now_ms,
                    )
                    spot[base] = {
                        "code": cp_id,
                        "last": last_raw,
                        "bid": bid_raw,
                        "ask": ask_raw,
                        "bidDepthU": 25_000.0,
                        "askDepthU": 25_000.0,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": _f(it.get("change_percentage")),
                        "fetchedAtMs": sp_now_ms,
                        "hasRealBbo": has_real_bbo,
                        "quoteQuality": q_qual,
                        "quoteQualityReason": q_reason,
                    }
                if spot:
                    _STATIC_MULT_CACHE["gate_spot_dict"] = spot
                    _STATIC_MULT_CACHE["gate_spot_ts"] = time.time()
            except Exception:
                pass
        if not spot:
            spot = dict(_STATIC_MULT_CACHE.get("gate_spot_dict") or {})
    return {"venue": "gate", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_bitget(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    now_ms = int(now * 1000)
    with _make_client(proxy_url, timeout=5.0) as c:
        # M2: Bulk Bitget real funding intervals (1h/4h/8h) & nextUpdate (930 contracts in 1 call, 15m TTL)
        bg_fi_ttl = 900.0 if _STATIC_MULT_CACHE.get("bitget_funding_interval") else 45.0
        if (now - float(_STATIC_MULT_CACHE.get("bitget_funding_ts", 0.0))) >= bg_fi_ttl:
            _STATIC_MULT_CACHE["bitget_funding_ts"] = now
            try:
                r_bfi = c.get("https://api.bitget.com/api/v2/mix/market/current-fund-rate?productType=USDT-FUTURES", timeout=4.5)
                if r_bfi.status_code == 200:
                    bfi_list = (r_bfi.json() or {}).get("data") or []
                    if isinstance(bfi_list, list) and bfi_list:
                        new_fi: dict[str, float] = {}
                        new_nf: dict[str, int] = {}
                        for bit in bfi_list:
                            bsym = str(bit.get("symbol") or "")
                            iv = _f(bit.get("fundingRateInterval"))
                            if bsym and 0.0 < iv <= 24.0:
                                new_fi[bsym] = iv
                            nu = int(_f(bit.get("nextUpdate")))
                            if bsym and nu > 0:
                                new_nf[bsym] = nu
                        if new_fi:
                            _STATIC_MULT_CACHE["bitget_funding_interval"] = new_fi
                            _STATIC_MULT_CACHE["bitget_next_funding"] = new_nf
            except Exception:
                pass
        bg_fi_map = _STATIC_MULT_CACHE.get("bitget_funding_interval") or {}
        bg_nf_map = _STATIC_MULT_CACHE.get("bitget_next_funding") or {}

        fut_list = (c.get("https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES", timeout=2.5).json() or {}).get("data", []) or []
        now_ms = int(time.time() * 1000)
        for it in fut_list:
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDT"):
                continue
            last_raw = _f(it.get("lastPr"))
            qv = _f(it.get("usdtVolume") or it.get("quoteVolume"))
            if last_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            mark_raw = _f(it.get("markPrice"), last_raw)
            idx_raw = _f(it.get("indexPrice"), last_raw)
            has_bg_oi = it.get("holdingAmount") is not None and str(it.get("holdingAmount")).strip() != ""
            base, mult = _split_symbol_mult(sym[:-4])
            if has_bg_oi:
                oi_u = _f(it.get("holdingAmount")) * (mark_raw if mark_raw > 0 else last_raw)
                oi_coin = _f(it.get("holdingAmount")) * mult
                oi_status_bg = "ok"
                oi_reason_bg = ""
            else:
                oi_u = 0.0
                oi_coin = 0.0
                oi_status_bg = "missing"
                oi_reason_bg = "empty_oi_field"
            tot_vol += qv
            tot_oi += oi_u
            bid_orig = _f(it.get("bidPr"))
            ask_orig = _f(it.get("askPr"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            src_ts = int(_f(it.get("ts")))
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=src_ts, now_ms=now_ms,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": sym,
                    "last": last_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": idx_raw / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(it.get("bidSz")) * bid_raw,
                    "askDepthU": _f(it.get("askSz")) * ask_raw,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status_bg,
                    "oiReason": oi_reason_bg,
                    "oiFetchedAtMs": now_ms if oi_status_bg == "ok" else None,
                    "fundingPct": round(_f(it.get("fundingRate")) * 100.0, 4) if it.get("fundingRate") not in (None, "") else None,
                    "fundingIntervalH": bg_fi_map.get(sym),
                    "nextFundingMs": int(bg_nf_map.get(sym) or 0),
                    "chgPct": _f(it.get("change24h")) * 100.0,
                    "sourceTradeMs": src_ts or None,
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )

        need_bg_spot = (time.time() - float(_STATIC_MULT_CACHE.get("bitget_spot_ts", 0.0))) >= 3.0 or not _STATIC_MULT_CACHE.get("bitget_spot_dict")
        if need_bg_spot:
            try:
                sp_list = (c.get("https://api.bitget.com/api/v2/spot/market/tickers", timeout=3.5).json() or {}).get("data", []) or []
                sp_now_ms = int(time.time() * 1000)
                for it in sp_list:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT"):
                        continue
                    last_raw = _f(it.get("lastPr"))
                    qv = _f(it.get("usdtVolume") or it.get("quoteVolume"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    base = sym[:-4].upper()
                    bid_orig = _f(it.get("bidPr"))
                    ask_orig = _f(it.get("askPr"))
                    has_real_bbo = bid_orig > 0 and ask_orig > 0
                    bid_raw = bid_orig if bid_orig > 0 else last_raw
                    ask_raw = ask_orig if ask_orig > 0 else last_raw
                    src_ts = int(_f(it.get("ts")))
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=src_ts, now_ms=sp_now_ms,
                    )
                    spot[base] = {
                        "code": sym,
                        "last": last_raw,
                        "bid": bid_raw,
                        "ask": ask_raw,
                        "bidDepthU": _f(it.get("bidSz")) * bid_raw,
                        "askDepthU": _f(it.get("askSz")) * ask_raw,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": _f(it.get("change24h")) * 100.0,
                        "sourceTradeMs": src_ts or None,
                        "fetchedAtMs": sp_now_ms,
                        "hasRealBbo": has_real_bbo,
                        "quoteQuality": q_qual,
                        "quoteQualityReason": q_reason,
                    }
                if spot:
                    _STATIC_MULT_CACHE["bitget_spot_dict"] = spot
                    _STATIC_MULT_CACHE["bitget_spot_ts"] = time.time()
            except Exception:
                pass
        if not spot:
            spot = dict(_STATIC_MULT_CACHE.get("bitget_spot_dict") or {})
    return {"venue": "bitget", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_kucoin(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now_ms = int(time.time() * 1000)
    with _make_client(proxy_url, timeout=6.5) as c:
        fut_list = (c.get("https://api-futures.kucoin.com/api/v1/contracts/active").json() or {}).get("data", []) or []
        for it in fut_list:
            if it.get("status") != "Open" or it.get("quoteCurrency") != "USDT":
                continue
            sym = str(it.get("symbol") or "")
            if not sym.endswith("USDTM"):
                continue
            last_raw = _f(it.get("lastTradePrice") or it.get("markPrice"))
            qv = _f(it.get("turnoverOf24h"))
            if last_raw <= 0 or qv <= 500:
                continue
            pairs += 1
            kc_mult = max(0.0, _f(it.get("multiplier")))
            mark_raw = _f(it.get("markPrice"), last_raw)
            idx_raw = _f(it.get("indexPrice"), last_raw)
            raw_base = str(it.get("baseCurrency") or sym[:-5]).upper()
            if raw_base == "XBT":
                raw_base = "BTC"
            base, mult = _split_symbol_mult(raw_base)
            raw_oi_field = it.get("openInterest")
            has_kc_oi = raw_oi_field is not None and str(raw_oi_field).strip() != "" and kc_mult > 0.0
            if has_kc_oi:
                raw_oi = _f(raw_oi_field)
                oi_coin = raw_oi * kc_mult * mult
                oi_u = raw_oi * kc_mult * (mark_raw if mark_raw > 0 else last_raw)
                oi_status_kc = "ok"
                oi_reason_kc = ""
            else:
                oi_coin = 0.0
                oi_u = 0.0
                oi_status_kc = "missing"
                oi_reason_kc = "missing_multiplier" if kc_mult <= 0.0 else "empty_oi_field"
            tot_vol += qv
            tot_oi += oi_u
            gran_ms = _f(it.get("fundingRateGranularity"))
            interval_h = round(gran_ms / 3_600_000.0, 2) if gran_ms > 0 else None
            rem_ms = _f(it.get("nextFundingRateTime"))
            next_ms = (now_ms + int(rem_ms)) if 0 < rem_ms < 86_400_000 else (int(rem_ms) if rem_ms > 1_000_000_000_000 else 0)
            half = last_raw * 0.0002
            _put_perp(
                perp,
                base,
                {
                    "code": sym,
                    "indexSymbol": str(it.get("indexSymbol") or f".K{raw_base}USDT"),
                    "last": last_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": idx_raw / mult,
                    "bid": (last_raw - half) / mult,
                    "ask": (last_raw + half) / mult,
                    "bidDepthU": 25_000.0,
                    "askDepthU": 25_000.0,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status_kc,
                    "oiReason": oi_reason_kc,
                    "oiFetchedAtMs": now_ms if oi_status_kc == "ok" else None,
                    "fundingPct": round(_f(it.get("fundingFeeRate")) * 100.0, 4) if it.get("fundingFeeRate") not in (None, "") else None,
                    "fundingIntervalH": interval_h,
                    "nextFundingMs": next_ms,
                    "chgPct": _f(it.get("priceChgPct")) * 100.0,
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": False,
                    "bboSynthetic": True,
                    "quoteQuality": "ok" if qv > 0 else "zero_vol",
                    "quoteQualityReason": "" if qv > 0 else "24h零成交",
                },
                mult,
            )

        try:
            sp_list = ((c.get("https://api.kucoin.com/api/v1/market/allTickers", timeout=5.0).json() or {}).get("data") or {}).get("ticker", []) or []
            for it in sp_list:
                sym = str(it.get("symbol") or "")
                if not sym.endswith("-USDT"):
                    continue
                last_raw = _f(it.get("last"))
                qv = _f(it.get("volValue"))
                if last_raw <= 0 or qv <= 500:
                    continue
                base = sym[:-5].upper()
                bid_orig = _f(it.get("buy"))
                ask_orig = _f(it.get("sell"))
                has_real_bbo = bid_orig > 0 and ask_orig > 0
                bid_raw = bid_orig if bid_orig > 0 else last_raw
                ask_raw = ask_orig if ask_orig > 0 else last_raw
                q_qual, q_reason = _evaluate_quote_quality(
                    vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                    source_trade_ms=0, now_ms=now_ms,
                )
                spot[base] = {
                    "code": sym,
                    "last": last_raw,
                    "bid": bid_raw,
                    "ask": ask_raw,
                    "bidDepthU": _f(it.get("bestBidSize"), 10.0) * bid_raw,
                    "askDepthU": _f(it.get("bestAskSize"), 10.0) * ask_raw,
                    "vol24hU": qv,
                    "oiU": 0.0,
                    "fundingPct": 0.0,
                    "chgPct": _f(it.get("changeRate")) * 100.0,
                    "fetchedAtMs": now_ms,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                }
        except Exception:
            pass
    return {"venue": "kucoin", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_mexc(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    now_ms = int(now * 1000)
    with _make_client(proxy_url, timeout=5.0) as c:
        _refresh_static_mults(c)
        cs_map = _STATIC_MULT_CACHE["mexc_csize"]

        # M2: Bulk MEXC real settlement cycles (collectCycle: 1h/4h/8h) & nextSettleTime (1193 contracts in 1 call, 15m TTL)
        mx_fi_ttl = 900.0 if _STATIC_MULT_CACHE.get("mexc_funding_interval") else 45.0
        if (now - float(_STATIC_MULT_CACHE.get("mexc_funding_ts", 0.0))) >= mx_fi_ttl:
            _STATIC_MULT_CACHE["mexc_funding_ts"] = now
            for dom in ("https://contract.mexc.fm", "https://contract.mexc.co", "https://contract.mexc.com"):
                try:
                    r_mfi = c.get(f"{dom}/api/v1/contract/funding_rate", timeout=4.5)
                    if r_mfi.status_code != 200:
                        continue
                    mfi_list = (r_mfi.json() or {}).get("data") or []
                    if isinstance(mfi_list, list) and mfi_list:
                        new_fi: dict[str, float] = {}
                        new_nf: dict[str, int] = {}
                        for mit in mfi_list:
                            msym = str(mit.get("symbol") or "")
                            cc = _f(mit.get("collectCycle"))
                            if msym and 0.0 < cc <= 24.0:
                                new_fi[msym] = cc
                            ns = int(_f(mit.get("nextSettleTime")))
                            if msym and ns > 0:
                                new_nf[msym] = ns
                        if new_fi:
                            _STATIC_MULT_CACHE["mexc_funding_interval"] = new_fi
                            _STATIC_MULT_CACHE["mexc_next_funding"] = new_nf
                            break
                except Exception:
                    continue
        mx_fi_map = _STATIC_MULT_CACHE.get("mexc_funding_interval") or {}
        mx_nf_map = _STATIC_MULT_CACHE.get("mexc_next_funding") or {}

        pref_perp_dom = str(_STATIC_MULT_CACHE.get("mexc_perp_dom") or ("https://contract.mexc.com" if proxy_url else "https://contract.mexc.fm"))
        perp_dom_order = [pref_perp_dom] + [d for d in ("https://contract.mexc.com", "https://contract.mexc.fm", "https://contract.mexc.co") if d != pref_perp_dom]
        for dom in perp_dom_order:
            try:
                resp = c.get(f"{dom}/api/v1/contract/ticker", timeout=2.5)
                if resp.status_code != 200:
                    continue
                _STATIC_MULT_CACHE["mexc_perp_dom"] = dom
                fut_list = (resp.json() or {}).get("data", []) or []
                now_ms = int(time.time() * 1000)
                for it in fut_list:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("_USDT"):
                        continue
                    last_raw = _f(it.get("lastPrice"))
                    qv = _f(it.get("amount24"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    pairs += 1
                    csize = max(0.0, cs_map.get(sym, 0.0))
                    mark_raw = _f(it.get("fairPrice"), last_raw)
                    idx_raw = _f(it.get("indexPrice"), last_raw)
                    has_mx_oi = it.get("holdVol") is not None and str(it.get("holdVol")).strip() != "" and csize > 0.0
                    base, mult = _split_symbol_mult(sym[:-5])
                    if has_mx_oi:
                        oi_u = _f(it.get("holdVol")) * csize * (mark_raw if mark_raw > 0 else last_raw)
                        oi_coin = _f(it.get("holdVol")) * csize * mult
                        oi_status_mx = "ok"
                        oi_reason_mx = ""
                    else:
                        oi_u = 0.0
                        oi_coin = 0.0
                        oi_status_mx = "missing"
                        oi_reason_mx = "missing_contract_size" if csize <= 0.0 else "empty_oi_field"
                    tot_vol += qv
                    tot_oi += oi_u
                    bid_orig = _f(it.get("bid1"))
                    ask_orig = _f(it.get("ask1"))
                    has_real_bbo = bid_orig > 0 and ask_orig > 0
                    bid_raw = bid_orig if bid_orig > 0 else last_raw
                    ask_raw = ask_orig if ask_orig > 0 else last_raw
                    src_ts = int(_f(it.get("timestamp")))
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=src_ts, now_ms=now_ms,
                    )
                    _put_perp(
                        perp,
                        base,
                        {
                            "code": sym,
                            "last": last_raw / mult,
                            "markPx": mark_raw / mult,
                            "indexPx": idx_raw / mult,
                            "bid": bid_raw / mult,
                            "ask": ask_raw / mult,
                            "bidDepthU": 35_000.0,
                            "askDepthU": 35_000.0,
                            "depthEstimated": True,
                            "vol24hU": qv,
                            "oiCoin": oi_coin,
                            "oiU": oi_u,
                            "oiStatus": oi_status_mx,
                            "oiReason": oi_reason_mx,
                            "oiFetchedAtMs": now_ms if oi_status_mx == "ok" else None,
                            "fundingPct": round(_f(it.get("fundingRate")) * 100.0, 4) if it.get("fundingRate") not in (None, "") else None,
                            "fundingIntervalH": mx_fi_map.get(sym),
                            "nextFundingMs": int(mx_nf_map.get(sym) or 0),
                            "chgPct": _f(it.get("riseFallRate")) * 100.0,
                            "sourceTradeMs": src_ts or None,
                            "fetchedAtMs": now_ms,
                            "hasRealBbo": has_real_bbo,
                            "quoteQuality": q_qual,
                            "quoteQualityReason": q_reason,
                        },
                        mult,
                    )
                break
            except Exception:
                continue

        need_mx_spot = (time.time() - float(_STATIC_MULT_CACHE.get("mexc_spot_ts", 0.0))) >= 4.0 or not _STATIC_MULT_CACHE.get("mexc_spot_dict")
        if need_mx_spot:
            try:
                sp_24 = []
                pref_sp_dom = str(_STATIC_MULT_CACHE.get("mexc_spot_dom") or ("https://api.mexc.com" if proxy_url else "https://api.mexc.fm"))
                sp_dom_order = [pref_sp_dom] + [d for d in ("https://api.mexc.com", "https://api.mexc.fm") if d != pref_sp_dom]
                for sp_dom in sp_dom_order:
                    try:
                        sp_24 = c.get(f"{sp_dom}/api/v3/ticker/24hr", timeout=3.5).json() or []
                        if sp_24:
                            _STATIC_MULT_CACHE["mexc_spot_dom"] = sp_dom
                            break
                    except Exception:
                        continue
                sp_now_ms = int(time.time() * 1000)
                for it in sp_24:
                    sym = str(it.get("symbol") or "")
                    if not sym.endswith("USDT"):
                        continue
                    last_raw = _f(it.get("lastPrice"))
                    qv = _f(it.get("quoteVolume"))
                    if last_raw <= 0 or qv <= 1000:
                        continue
                    base = sym[:-4].upper()
                    bid_raw = _f(it.get("bidPrice"), -1.0)
                    ask_raw = _f(it.get("askPrice"), -1.0)
                    if (bid_raw == 0.0 and ask_raw == 0.0) and ("bidPrice" in it or "askPrice" in it):
                        continue
                    has_real_bbo = bid_raw > 0 and ask_raw > 0
                    if bid_raw <= 0:
                        bid_raw = last_raw
                    if ask_raw <= 0:
                        ask_raw = last_raw
                    src_ts = int(_f(it.get("closeTime")))
                    q_qual, q_reason = _evaluate_quote_quality(
                        vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                        source_trade_ms=src_ts, now_ms=sp_now_ms,
                    )
                    spot[base] = {
                        "code": sym,
                        "last": last_raw,
                        "bid": bid_raw,
                        "ask": ask_raw,
                        "bidDepthU": _f(it.get("bidQty"), 5.0) * bid_raw,
                        "askDepthU": _f(it.get("askQty"), 5.0) * ask_raw,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": 0.0,
                        "chgPct": _f(it.get("priceChangePercent")) * 100.0 if abs(_f(it.get("priceChangePercent"))) < 2 else _f(it.get("priceChangePercent")),
                        "sourceTradeMs": src_ts or None,
                        "fetchedAtMs": sp_now_ms,
                        "hasRealBbo": has_real_bbo,
                        "quoteQuality": q_qual,
                        "quoteQualityReason": q_reason,
                    }
                if spot:
                    _STATIC_MULT_CACHE["mexc_spot_dict"] = spot
                    _STATIC_MULT_CACHE["mexc_spot_ts"] = time.time()
            except Exception:
                pass
        if not spot:
            spot = dict(_STATIC_MULT_CACHE.get("mexc_spot_dict") or {})
    return {"venue": "mexc", "perp": perp, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs or len(spot)}}


def _fetch_hyperliquid(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    with _make_client(proxy_url, timeout=5.0) as c:
        j = c.post("https://api.hyperliquid.xyz/info", json={"type": "metaAndAssetCtxs"}).json()
        uni = j[0].get("universe", [])
        ctxs = j[1]
        for meta, ctx in zip(uni, ctxs):
            if meta.get("isDelisted"):
                continue
            raw_name = str(meta.get("name") or "")
            mid_raw = _f(ctx.get("midPx") or ctx.get("markPx"))
            qv = _f(ctx.get("dayNtlVlm"))
            if mid_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            mark_raw = _f(ctx.get("markPx"), mid_raw)
            oracle_raw = _f(ctx.get("oraclePx"), mid_raw)
            has_hl_oi = ctx.get("openInterest") is not None and str(ctx.get("openInterest")).strip() != ""
            oi_u = (_f(ctx.get("openInterest")) * oracle_raw) if has_hl_oi else 0.0
            tot_vol += qv
            tot_oi += oi_u
            base, mult = _split_symbol_mult(raw_name)
            oi_coin = (_f(ctx.get("openInterest")) * mult) if has_hl_oi else 0.0
            now_ms_hl = int(time.time() * 1000)
            imp = ctx.get("impactPxs") or []
            bid_raw = _f(imp[0], mid_raw) if len(imp) >= 2 else mid_raw
            ask_raw = _f(imp[1], mid_raw) if len(imp) >= 2 else mid_raw
            prev = _f(ctx.get("prevDayPx"), mid_raw)
            _put_perp(
                perp,
                base,
                {
                    "code": f"{raw_name}-USDC",
                    "last": mid_raw / mult,
                    "markPx": mark_raw / mult,
                    "indexPx": oracle_raw / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": 80_000.0 if base in ("BTC", "ETH", "SOL", "HYPE") else 25_000.0,
                    "askDepthU": 80_000.0 if base in ("BTC", "ETH", "SOL", "HYPE") else 25_000.0,
                    "depthEstimated": True,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": "ok" if has_hl_oi else "missing",
                    "oiReason": "" if has_hl_oi else "empty_oi_field",
                    "oiFetchedAtMs": now_ms_hl if has_hl_oi else None,
                    "fundingPct": round(_f(ctx.get("funding")) * 100.0, 5),
                    "funding8hPct": round(_f(ctx.get("funding")) * 8.0 * 100.0, 4),
                    "fundingIntervalH": 1.0,
                    "nextFundingMs": 0,
                    "chgPct": ((mid_raw - prev) / prev * 100.0) if prev > 0 else 0.0,
                    "fetchedAtMs": now_ms_hl,
                    "hasRealBbo": len(imp) >= 2 and _f(imp[0]) > 0 and _f(imp[1]) > 0,
                    "quoteQuality": "ok" if qv > 0 else "zero_vol",
                    "quoteQualityReason": "" if qv > 0 else "24h零成交",
                },
                mult,
            )
    return {"venue": "hyperliquid", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_coinbase(proxy_url: str | None) -> dict[str, Any]:
    spot: dict[str, dict[str, Any]] = {}
    tot_vol, pairs = 0.0, 0
    now_ms = int(time.time() * 1000)
    with _make_client(proxy_url, timeout=6.5) as c:
        r_sp_list = c.get("https://api.coinbase.com/api/v3/brokerage/market/products?product_type=SPOT&limit=350").json()
        for it in r_sp_list.get("products", []) or []:
            pid = str(it.get("product_id") or "")
            if not pid.endswith("-USD") or it.get("trading_disabled") or it.get("is_disabled"):
                continue
            px_raw = _f(it.get("price"))
            qv = _f(it.get("approximate_quote_24h_volume") or (_f(it.get("volume_24h")) * px_raw))
            if px_raw <= 0 or qv <= 1000:
                continue
            pairs += 1
            tot_vol += qv
            base = pid[:-4].upper()
            half = px_raw * 0.00008
            spot[base] = {
                "code": pid,
                "last": px_raw,
                "bid": px_raw - half,
                "ask": px_raw + half,
                "bidDepthU": 0.0,
                "askDepthU": 0.0,
                "vol24hU": qv,
                "oiU": 0.0,
                "fundingPct": 0.0,
                "chgPct": _f(it.get("price_percentage_change_24h")),
                "fetchedAtMs": now_ms,
                "hasRealBbo": False,
                "quoteQuality": "ok",
                "quoteQualityReason": "",
            }

        cb_deadline = time.monotonic() + 5.0

        def _cb_bbo(sym: str) -> None:
            if sym not in spot or time.monotonic() >= cb_deadline:
                return
            try:
                tk = c.get(f"https://api.exchange.coinbase.com/products/{sym}-USD/ticker", timeout=2.2).json()
                b, a, p = _f(tk.get("bid")), _f(tk.get("ask")), _f(tk.get("price"))
                if b > 0 and a > 0:
                    spot[sym]["bid"] = b
                    spot[sym]["ask"] = a
                    spot[sym]["last"] = p if p > 0 else (b + a) / 2.0
                    spot[sym]["hasRealBbo"] = True
                    sz = _f(tk.get("size"))
                    dep = max(sz * b, 5_000.0) if sz > 0 else 15_000.0
                    spot[sym]["bidDepthU"] = dep
                    spot[sym]["askDepthU"] = dep
            except Exception:
                pass

        bbo_targets = list({x["sym"] for x in CORE_COINS[:15]} | set(get_watchlist()) | {"USDT", "USD1", "USDS", "DAI"})[:24]
        with ThreadPoolExecutor(max_workers=3) as bp:
            list(bp.map(_cb_bbo, bbo_targets))

    return {"venue": "coinbase", "perp": spot, "spot": spot, "totals": {"vol24hU": tot_vol, "oiU": 0.0, "pairs": pairs}}


def _fetch_deribit(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    with _make_client(proxy_url, timeout=5.0) as c:
        for ccy in ("BTC", "ETH", "USDC", "USDT"):
            r = c.get(f"https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency={ccy}&kind=future").json()
            for it in r.get("result", []) or []:
                iname = str(it.get("instrument_name") or "")
                if "PERPETUAL" not in iname:
                    continue
                last_raw = _f(it.get("last") or it.get("mark_price"))
                qv = _f(it.get("volume_usd"))
                if last_raw <= 0:
                    continue
                pairs += 1
                has_dr_oi = it.get("open_interest") is not None and str(it.get("open_interest")).strip() != ""
                oi_raw = _f(it.get("open_interest")) if has_dr_oi else 0.0
                is_inverse = ccy in ("BTC", "ETH") and "_USDC" not in iname and "_USDT" not in iname
                oi_u = (oi_raw if is_inverse else (oi_raw * last_raw)) if has_dr_oi else 0.0
                tot_vol += qv
                tot_oi += oi_u
                left = iname.replace("-PERPETUAL", "").split("_", 1)[0]
                base, mult = _split_symbol_mult(left)
                oi_coin = (oi_u / (last_raw / mult)) if (has_dr_oi and last_raw > 0 and oi_u > 0) else 0.0
                if base in perp and perp[base]["oiU"] > oi_u:
                    continue
                bid_orig = _f(it.get("bid_price"))
                ask_orig = _f(it.get("ask_price"))
                has_real_bbo = bid_orig > 0 and ask_orig > 0
                bid_raw = bid_orig if bid_orig > 0 else last_raw
                ask_raw = ask_orig if ask_orig > 0 else last_raw
                now_ms_d = int(time.time() * 1000)
                q_qual, q_reason = _evaluate_quote_quality(
                    vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                    source_trade_ms=0, now_ms=now_ms_d,
                )
                perp[base] = {
                    "code": iname,
                    "last": last_raw / mult,
                    "markPx": _f(it.get("mark_price"), last_raw) / mult,
                    "indexPx": _f(it.get("estimated_delivery_price"), last_raw) / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": 60_000.0 if base in ("BTC", "ETH") else 18_000.0,
                    "askDepthU": 60_000.0 if base in ("BTC", "ETH") else 18_000.0,
                    "vol24hU": qv,
                    "oiCoinEstimated": has_dr_oi and is_inverse and oi_u > 0,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": "ok" if has_dr_oi else "missing",
                    "oiReason": "" if has_dr_oi else "empty_oi_field",
                    "oiFetchedAtMs": now_ms_d if has_dr_oi else None,
                    "fundingPct": round(_f(it.get("funding_8h") or it.get("current_funding")) * 100.0, 4),
                    "fundingIntervalH": 8.0,
                    "nextFundingMs": 0,
                    "chgPct": _f(it.get("price_change")),
                    "fetchedAtMs": now_ms_d,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                }
    return {"venue": "deribit", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_dydx(proxy_url: str | None) -> dict[str, Any]:
    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    with _make_client(proxy_url, timeout=7.0) as c:
        mkts = (c.get("https://indexer.dydx.trade/v4/perpetualMarkets").json() or {}).get("markets", {}) or {}
        for ticker, it in mkts.items():
            if it.get("status") != "ACTIVE":
                continue
            px_raw = _f(it.get("oraclePrice"))
            qv = _f(it.get("volume24H"))
            if px_raw <= 0 or qv <= 500:
                continue
            pairs += 1
            has_dy_oi = it.get("openInterest") is not None and str(it.get("openInterest")).strip() != ""
            oi_u = (_f(it.get("openInterest")) * px_raw) if has_dy_oi else 0.0
            tot_vol += qv
            tot_oi += oi_u
            base, mult = _split_symbol_mult(ticker.split("-", 1)[0])
            oi_coin = (_f(it.get("openInterest")) * mult) if has_dy_oi else 0.0
            now_ms_dy = int(time.time() * 1000)
            half = px_raw * 0.00018
            chg_abs = _f(it.get("priceChange24H"))
            prev = px_raw - chg_abs
            perp[base] = {
                "code": ticker,
                "last": px_raw / mult,
                "markPx": px_raw / mult,
                "indexPx": px_raw / mult,
                "bid": (px_raw - half) / mult,
                "ask": (px_raw + half) / mult,
                "bidDepthU": 22_000.0,
                "askDepthU": 22_000.0,
                "vol24hU": qv,
                "oiCoin": oi_coin,
                "oiU": oi_u,
                "oiStatus": "ok" if has_dy_oi else "missing",
                "oiReason": "" if has_dy_oi else "empty_oi_field",
                "oiFetchedAtMs": now_ms_dy if has_dy_oi else None,
                "fundingPct": round(_f(it.get("nextFundingRate")) * 100.0, 5),
                "funding8hPct": round(_f(it.get("nextFundingRate")) * 8.0 * 100.0, 4),
                "fundingIntervalH": 1.0,
                "nextFundingMs": 0,
                "chgPct": (chg_abs / prev * 100.0) if prev > 0 else 0.0,
                "fetchedAtMs": now_ms_dy,
                "hasRealBbo": False,
                "bboSynthetic": True,
                "quoteQuality": "ok" if qv > 0 else "zero_vol",
                "quoteQualityReason": "" if qv > 0 else "24h零成交",
            }
    return {"venue": "dydx", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_bingx(proxy_url: str | None) -> dict[str, Any]:
    """Fetch BingX USDT-M perpetuals (bulk ticker + premiumIndex + prioritized rolling OI sweep).

    Verified unit: BingX `/openApi/swap/v2/quote/openInterest` returns openInterest in USDT (`oiU`).
    """
    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    with _make_client(proxy_url, timeout=7.0) as c:
        if (now - _STATIC_MULT_CACHE.get("bingx_market_ts", 0.0)) > 12.0 or not _STATIC_MULT_CACHE.get("bingx_tk_list"):
            try:
                tk_r = c.get("https://open-api.bingx.com/openApi/swap/v2/quote/ticker", timeout=6.0)
                pm_r = c.get("https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex", timeout=6.0)
                if tk_r.status_code == 200:
                    tk_data = (tk_r.json() or {}).get("data") or []
                    if isinstance(tk_data, list) and tk_data:
                        _STATIC_MULT_CACHE["bingx_tk_list"] = tk_data
                        _STATIC_MULT_CACHE["bingx_market_ts"] = now
                if pm_r.status_code == 200:
                    pm_data = (pm_r.json() or {}).get("data") or []
                    if isinstance(pm_data, list) and pm_data:
                        _STATIC_MULT_CACHE["bingx_pm_map"] = {
                            str(x.get("symbol") or ""): x for x in pm_data if isinstance(x, dict) and x.get("symbol")
                        }
            except Exception:
                pass

        tk_list = _STATIC_MULT_CACHE.get("bingx_tk_list") or []
        pm_map = _STATIC_MULT_CACHE.get("bingx_pm_map") or {}
        if not tk_list or (now - _STATIC_MULT_CACHE.get("bingx_market_ts", 0.0)) > 60.0:
            return {"venue": "bingx", "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}

        usdt_tks = [x for x in tk_list if isinstance(x, dict) and str(x.get("symbol") or "").endswith("-USDT")]
        by_code = {str(x["symbol"]): x for x in usdt_tks}

        # Immediate OI fetch for any high-freq or recently viewed coin missing from cache, plus 25s rolling sweep
        with _CACHE_LOCK:
            now_m = time.monotonic()
            recent_views = {k for k, ts in _RECENT_OI_VIEWS.items() if now_m - ts < 600}
            prio_bases = set(CORE_COIN_MAP.keys()) | set(_ON_DEMAND_OI_SYMS) | set(_HIGH_FREQ_OI_SYMS) | recent_views

        missing_focus: list[str] = []
        for bsym in prio_bases:
            for cand in (f"1000{bsym}-USDT", f"1M{bsym}-USDT", f"{bsym}-USDT"):
                if cand in by_code and cand not in _STATIC_MULT_CACHE["bingx_oi"]:
                    missing_focus.append(cand)

        do_sweep = (now - _STATIC_MULT_CACHE.get("bingx_oi_ts", 0.0)) > 30.0 or not _STATIC_MULT_CACHE["bingx_oi"]
        raw_targets: list[str] = []
        seen_rt: set[str] = set()
        if do_sweep:
            _STATIC_MULT_CACHE["bingx_oi_ts"] = now
            for bsym in prio_bases:
                for cand in (f"1000{bsym}-USDT", f"1M{bsym}-USDT", f"{bsym}-USDT"):
                    if cand in by_code and cand not in seen_rt:
                        seen_rt.add(cand)
                        raw_targets.append(cand)
            top_vol = sorted(usdt_tks, key=lambda x: -_f(x.get("quoteVolume")))[:25]
            for it in top_vol:
                code = str(it["symbol"])
                if code not in seen_rt:
                    seen_rt.add(code)
                    raw_targets.append(code)
            rest = sorted(
                str(x["symbol"]) for x in usdt_tks
                if str(x["symbol"]) not in seen_rt and _f(x.get("quoteVolume")) > 1000
            )
            _STATIC_MULT_CACHE["bingx_expected_oi_cnt"] = len(seen_rt) + len(rest)
            wrapped_bx = False
            if rest:
                cur_idx = int(_STATIC_MULT_CACHE.get("bingx_oi_cursor", 0)) % len(rest)
                tail = rest[cur_idx : cur_idx + 35]
                if len(tail) < 35 and len(rest) > 35:
                    tail += rest[: 35 - len(tail)]
                next_bx = cur_idx + 35
                if next_bx >= len(rest):
                    wrapped_bx = True
                _STATIC_MULT_CACHE["bingx_oi_cursor"] = next_bx % len(rest)
                raw_targets.extend(tail)
            else:
                wrapped_bx = True
        elif missing_focus:
            wrapped_bx = False
            raw_targets = missing_focus[:10]
        else:
            wrapped_bx = False

        if raw_targets:
            bx_deadline = time.monotonic() + 6.0

            def _one_bx_oi(rs: str) -> tuple[str, float | None, bool, str]:
                if time.monotonic() >= bx_deadline:
                    return rs, None, False, "__skip__"
                try:
                    resp = c.get(f"https://open-api.bingx.com/openApi/swap/v2/quote/openInterest?symbol={rs}", timeout=2.5)
                    if resp.status_code != 200:
                        return rs, None, False, f"http_{resp.status_code}"
                    j = resp.json() or {}
                    if j.get("code") not in (None, 0, "0"):
                        return rs, None, False, f"api_code_{j.get('code')}"
                    d = j.get("data") or {}
                    if not isinstance(d, dict) or d.get("openInterest") is None:
                        return rs, None, False, "empty_field"
                    return rs, _f(d.get("openInterest")), True, ""
                except Exception as exc:
                    return rs, None, False, type(exc).__name__

            with ThreadPoolExecutor(max_workers=4) as oi_pool:
                for rs_k, oi_v, oi_ok, oi_err in oi_pool.map(_one_bx_oi, raw_targets):
                    if oi_err != "__skip__":
                        _write_oi_cache(_STATIC_MULT_CACHE["bingx_oi"], rs_k, oi_v, now, oi_ok, oi_err)
            if wrapped_bx:
                _STATIC_MULT_CACHE["bingx_sweep_rounds"] = int(_STATIC_MULT_CACHE.get("bingx_sweep_rounds", 0)) + 1

        bingx_fetched_ms = int(float(_STATIC_MULT_CACHE.get("bingx_market_ts", now)) * 1000)
        now_ms_bx = int(now * 1000)
        for it in usdt_tks:
            code = str(it["symbol"])
            last_raw = _f(it.get("lastPrice"))
            qv = _f(it.get("quoteVolume"))
            if last_raw <= 0 or qv <= 1000:
                continue
            tot_vol += qv
            pairs += 1
            base, mult = _split_symbol_mult(code[:-5])
            pm = pm_map.get(code, {})
            mark_raw = _f(pm.get("markPrice"), last_raw)
            idx_raw = _f(pm.get("indexPrice"), mark_raw)
            last_u = last_raw / mult
            mark_u = (mark_raw if mark_raw > 0 else last_raw) / mult
            idx_u = (idx_raw if idx_raw > 0 else mark_raw) / mult
            oi_u_opt, oi_ts_ms, oi_status, oi_reason = _read_oi_cache_state(
                _STATIC_MULT_CACHE["bingx_oi"], code, now, fresh_age_sec=720.0, max_retain_sec=3600.0
            )
            if oi_status == "ok" and oi_u_opt is not None:
                oi_u = oi_u_opt
                oi_coin = (oi_u / mark_u) if (oi_u > 0 and mark_u > 0) else 0.0
                oi_last_u = oi_u
                oi_last_c = oi_coin
            else:
                oi_u = 0.0
                oi_coin = 0.0
                oi_last_u = oi_u_opt if oi_u_opt is not None else 0.0
                oi_last_c = (oi_last_u / mark_u) if (oi_last_u > 0 and mark_u > 0) else 0.0
            tot_oi += oi_u
            bid_orig = _f(it.get("bidPrice"))
            ask_orig = _f(it.get("askPrice"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            src_ts = int(_f(it.get("closeTime") or it.get("openTime") or 0))
            if src_ts > 0 and (now_ms_bx - src_ts) > 24 * 3_600_000:
                src_ts = 0
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=src_ts, now_ms=now_ms_bx,
            )
            bx_fi_raw = _f(pm.get("fundingIntervalHours"))
            bx_fi = bx_fi_raw if 0.0 < bx_fi_raw <= 24.0 else None
            _put_perp(
                perp,
                base,
                {
                    "code": code,
                    "last": last_u,
                    "markPx": mark_u,
                    "indexPx": idx_u,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(it.get("bidQty")) * bid_raw,
                    "askDepthU": _f(it.get("askQty")) * ask_raw,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status,
                    "oiReason": oi_reason,
                    "oiLastValidCoin": oi_last_c if oi_status == "stale" else None,
                    "oiLastValidU": oi_last_u if oi_status == "stale" else None,
                    "oiCoinEstimated": oi_u > 0,
                    "fundingPct": round(_f(pm.get("lastFundingRate")) * 100.0, 4) if pm.get("lastFundingRate") not in (None, "") else None,
                    "fundingIntervalH": bx_fi,
                    "nextFundingMs": int(_f(pm.get("nextFundingTime"))),
                    "chgPct": _f(it.get("priceChangePercent")),
                    "sourceTradeMs": src_ts or None,
                    "fetchedAtMs": bingx_fetched_ms,
                    "oiFetchedAtMs": oi_ts_ms or None,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )
    return {"venue": "bingx", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


def _fetch_htx(proxy_url: str | None) -> dict[str, Any]:
    """Fetch HTX (Huobi) USDT-M perpetuals via 4 single-call bulk endpoints (OI + tickers + funding + swap_index)."""
    now = time.time()
    cached = _STATIC_MULT_CACHE.get("htx_cache")
    if cached and (now - _STATIC_MULT_CACHE.get("htx_cache_ts", 0.0)) < 10.0:
        return cached

    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now_ms = int(now * 1000)
    with _make_client(proxy_url, timeout=7.0) as c:
        # M2: Bulk HTX contract_info (settlement_period & contract_size across all ~445 contracts, 15m TTL)
        htx_ci_ttl = 900.0 if _STATIC_MULT_CACHE.get("htx_funding_interval") else 45.0
        if (now - float(_STATIC_MULT_CACHE.get("htx_contract_ts", 0.0))) >= htx_ci_ttl:
            _STATIC_MULT_CACHE["htx_contract_ts"] = now
            try:
                r_ci = c.get("https://api.hbdm.com/linear-swap-api/v1/swap_contract_info", timeout=4.5)
                if r_ci.status_code == 200:
                    ci_list = (r_ci.json() or {}).get("data") or []
                    if isinstance(ci_list, list) and ci_list:
                        new_hfi: dict[str, float] = {}
                        new_hcs: dict[str, float] = {}
                        for cit in ci_list:
                            cc_k = str(cit.get("contract_code") or "")
                            sp_h = _f(cit.get("settlement_period"))
                            cs_v = _f(cit.get("contract_size"))
                            if cc_k and 0.0 < sp_h <= 24.0:
                                new_hfi[cc_k] = sp_h
                            if cc_k and cs_v > 0.0:
                                new_hcs[cc_k] = cs_v
                        if new_hfi:
                            _STATIC_MULT_CACHE["htx_funding_interval"] = new_hfi
                        if new_hcs:
                            _STATIC_MULT_CACHE["htx_contract_size"] = new_hcs
            except Exception:
                pass
        htx_fi_map = _STATIC_MULT_CACHE.get("htx_funding_interval") or {}

        oi_rows = (c.get("https://api.hbdm.com/linear-swap-api/v1/swap_open_interest").json() or {}).get("data") or []
        tk_rows = (c.get("https://api.hbdm.com/linear-swap-ex/market/detail/batch_merged").json() or {}).get("ticks") or []
        fr_rows = (c.get("https://api.hbdm.com/linear-swap-api/v1/swap_batch_funding_rate").json() or {}).get("data") or []
        # P1-5: Independent bulk index prices (/linear-swap-api/v1/swap_index) instead of copying last price
        idx_map: dict[str, tuple[float, int]] = {}
        try:
            idx_rows = (c.get("https://api.hbdm.com/linear-swap-api/v1/swap_index", timeout=5.0).json() or {}).get("data") or []
            for x in idx_rows:
                if isinstance(x, dict) and x.get("contract_code"):
                    ipx = _f(x.get("index_price"))
                    its = int(_f(x.get("index_ts")))
                    if ipx > 0:
                        idx_map[str(x["contract_code"])] = (ipx, its)
        except Exception:
            pass

        tk_map = {str(x.get("contract_code") or ""): x for x in tk_rows if isinstance(x, dict) and x.get("contract_code")}
        fr_map = {str(x.get("contract_code") or ""): x for x in fr_rows if isinstance(x, dict) and x.get("contract_code")}

        for it in oi_rows:
            if not isinstance(it, dict):
                continue
            code = str(it.get("contract_code") or "")
            if not code.endswith("-USDT") or str(it.get("business_type") or "swap") != "swap":
                continue
            has_htx_oi = (it.get("value") is not None or it.get("amount") is not None)
            oi_coin = _f(it.get("amount")) if has_htx_oi else 0.0
            oi_u = _f(it.get("value")) if has_htx_oi else 0.0
            qv = _f(it.get("trade_turnover"))
            tk = tk_map.get(code, {})
            close_raw = _f(tk.get("close"))
            open_raw = _f(tk.get("open"))
            implied_u = (oi_u / oi_coin) if (oi_coin > 0 and oi_u > 0) else 0.0
            base, mult = _split_symbol_mult(code[:-5])
            if implied_u > 0 and close_raw > 0:
                if 0.5 < (close_raw / mult) / implied_u < 2.0:
                    last_u = close_raw / mult
                    scale = mult
                elif 0.5 < close_raw / implied_u < 2.0:
                    last_u = close_raw
                    scale = 1.0
                else:
                    last_u = implied_u
                    scale = close_raw / implied_u if implied_u > 0 else 1.0
            else:
                last_u = close_raw / mult if close_raw > 0 else implied_u
                scale = mult
            if last_u <= 0 or (qv <= 1000 and oi_u <= 1000):
                continue
            pairs += 1
            tot_vol += qv
            tot_oi += oi_u
            bid_l = tk.get("bid") if isinstance(tk.get("bid"), list) else []
            ask_l = tk.get("ask") if isinstance(tk.get("ask"), list) else []
            has_real_bbo = bool(bid_l and ask_l and _f(bid_l[0]) > 0 and _f(ask_l[0]) > 0)
            bid_u = (_f(bid_l[0]) / scale) if (bid_l and _f(bid_l[0]) > 0) else last_u
            ask_u = (_f(ask_l[0]) / scale) if (ask_l and _f(ask_l[0]) > 0) else last_u
            trade_cnt = int(_f(tk.get("count"))) if tk.get("count") is not None else (0 if qv <= 0 else None)
            idx_raw, idx_ts = idx_map.get(code, (0.0, 0))
            idx_stale = idx_ts > 0 and (now_ms - idx_ts) > 30 * 60_000
            idx_u = (idx_raw / scale) if (idx_raw > 0 and not idx_stale) else 0.0
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=True,
                source_trade_ms=0, now_ms=now_ms, trade_count=trade_cnt,
            )
            fr = fr_map.get(code, {})
            chg_pct = ((close_raw - open_raw) / open_raw * 100.0) if (open_raw > 0 and close_raw > 0) else 0.0
            _put_perp(
                perp,
                base,
                {
                    "code": code,
                    "last": last_u,
                    "markPx": implied_u if implied_u > 0 else last_u,
                    "indexPx": idx_u,
                    "bid": bid_u,
                    "ask": ask_u,
                    "bidDepthU": _f(bid_l[1]) * last_u if len(bid_l) >= 2 else 0.0,
                    "askDepthU": _f(ask_l[1]) * last_u if len(ask_l) >= 2 else 0.0,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": "ok" if has_htx_oi else "missing",
                    "oiReason": "" if has_htx_oi else "empty_oi_field",
                    "oiFetchedAtMs": now_ms if has_htx_oi else None,
                    "fundingPct": round(_f(fr.get("funding_rate")) * 100.0, 4) if fr.get("funding_rate") not in (None, "") else None,
                    "fundingIntervalH": htx_fi_map.get(code),
                    "nextFundingMs": int(_f(fr.get("funding_time"))),
                    "chgPct": round(chg_pct, 2),
                    "fetchedAtMs": now_ms,
                    "indexTsMs": idx_ts or None,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )
    res = {"venue": "htx", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}
    if perp:
        _STATIC_MULT_CACHE["htx_cache"] = res
        _STATIC_MULT_CACHE["htx_cache_ts"] = now
    return res


def _fetch_aster(proxy_url: str | None) -> dict[str, Any]:
    """Fetch Aster Perp DEX (Binance FAPI-compatible) with prioritized rolling OI sweep, real BBO & trade freshness."""
    perp: dict[str, dict[str, Any]] = {}
    tot_vol, tot_oi, pairs = 0.0, 0.0, 0
    now = time.time()
    now_ms = int(now * 1000)
    with _make_client(proxy_url, timeout=4.5) as c:
        need_ast_heavy = (now - _STATIC_MULT_CACHE.get("aster_market_ts", 0.0)) > 10.0 or not _STATIC_MULT_CACHE.get("aster_t24_list")
        need_ast_bbo = need_ast_heavy or (now - _STATIC_MULT_CACHE.get("aster_bt_ts", 0.0)) >= 0.65 or not _STATIC_MULT_CACHE.get("aster_bt_map")
        if need_ast_bbo:
            try:
                bt_r = c.get("https://fapi.asterdex.com/fapi/v1/ticker/bookTicker", timeout=2.5)
                if bt_r.status_code == 200:
                    barr = bt_r.json() or []
                    if isinstance(barr, list) and barr:
                        _STATIC_MULT_CACHE["aster_bt_map"] = {
                            str(x.get("symbol") or ""): x for x in barr if isinstance(x, dict) and x.get("symbol")
                        }
                        _STATIC_MULT_CACHE["aster_bt_ts"] = time.time()
            except Exception:
                pass
        if need_ast_heavy:
            try:
                t24_r = c.get("https://fapi.asterdex.com/fapi/v1/ticker/24hr", timeout=4.0)
                pm_r = c.get("https://fapi.asterdex.com/fapi/v1/premiumIndex", timeout=4.0)
                if t24_r.status_code == 200:
                    arr = t24_r.json() or []
                    if isinstance(arr, list) and arr:
                        _STATIC_MULT_CACHE["aster_t24_list"] = arr
                        _STATIC_MULT_CACHE["aster_market_ts"] = time.time()
                if pm_r.status_code == 200:
                    parr = pm_r.json() or []
                    if isinstance(parr, list) and parr:
                        _STATIC_MULT_CACHE["aster_pm_map"] = {
                            str(x.get("symbol") or ""): x for x in parr if isinstance(x, dict) and x.get("symbol")
                        }
            except Exception:
                pass

        t24_list = _STATIC_MULT_CACHE.get("aster_t24_list") or []
        pm_map = _STATIC_MULT_CACHE.get("aster_pm_map") or {}
        bt_map = _STATIC_MULT_CACHE.get("aster_bt_map") or {}
        ast_bt_ts = float(_STATIC_MULT_CACHE.get("aster_bt_ts", 0.0))
        ast_mkt_ts = float(_STATIC_MULT_CACHE.get("aster_market_ts", now))
        aster_fetched_ms = int(max(ast_bt_ts, ast_mkt_ts) * 1000)
        ast_bbo_newer = ast_bt_ts > ast_mkt_ts
        if not t24_list or (now - ast_mkt_ts) > 60.0:
            return {"venue": "aster", "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}

        # M2: Bulk Aster funding intervals (/fapi/v1/fundingInfo, 768 contracts in 1 call, 15m TTL)
        ast_fi_ttl = 900.0 if _STATIC_MULT_CACHE.get("aster_funding_interval") else 45.0
        if (now - float(_STATIC_MULT_CACHE.get("aster_funding_ts", 0.0))) >= ast_fi_ttl:
            _STATIC_MULT_CACHE["aster_funding_ts"] = now
            try:
                r_afi = c.get("https://fapi.asterdex.com/fapi/v1/fundingInfo", timeout=4.0)
                if r_afi.status_code == 200:
                    afi_list = r_afi.json() or []
                    if isinstance(afi_list, list) and afi_list:
                        new_afi: dict[str, float] = {}
                        for ait in afi_list:
                            asym = str(ait.get("symbol") or "")
                            aiv = _f(ait.get("fundingIntervalHours"))
                            if asym and 0.0 < aiv <= 24.0:
                                new_afi[asym] = aiv
                        if new_afi:
                            _STATIC_MULT_CACHE["aster_funding_interval"] = new_afi
            except Exception:
                pass
        ast_fi_map = _STATIC_MULT_CACHE.get("aster_funding_interval") or {}

        usdt_list = [x for x in t24_list if isinstance(x, dict) and str(x.get("symbol") or "").endswith("USDT")]
        by_code = {str(x["symbol"]): x for x in usdt_list}

        with _CACHE_LOCK:
            now_m = time.monotonic()
            recent_views = {k for k, ts in _RECENT_OI_VIEWS.items() if now_m - ts < 600}
            prio_bases = set(CORE_COIN_MAP.keys()) | set(_ON_DEMAND_OI_SYMS) | set(_HIGH_FREQ_OI_SYMS) | recent_views

        missing_focus = []
        for bsym in prio_bases:
            for cand in (f"1000{bsym}USDT", f"1M{bsym}USDT", f"{bsym}USDT"):
                if cand in by_code and cand not in _STATIC_MULT_CACHE["aster_oi"]:
                    missing_focus.append(cand)

        do_sweep = (now - _STATIC_MULT_CACHE.get("aster_oi_ts", 0.0)) > 35.0 or not _STATIC_MULT_CACHE["aster_oi"]
        raw_targets: list[str] = []
        seen_rt: set[str] = set()
        wrapped_ast = False
        if do_sweep:
            _STATIC_MULT_CACHE["aster_oi_ts"] = now
            for bsym in prio_bases:
                for cand in (f"1000{bsym}USDT", f"1M{bsym}USDT", f"{bsym}USDT"):
                    if cand in by_code and cand not in seen_rt:
                        seen_rt.add(cand)
                        raw_targets.append(cand)
            for it in sorted(usdt_list, key=lambda x: -_f(x.get("quoteVolume")))[:20]:
                code = str(it["symbol"])
                if code not in seen_rt:
                    seen_rt.add(code)
                    raw_targets.append(code)
            rest = sorted(
                str(x["symbol"]) for x in usdt_list
                if str(x["symbol"]) not in seen_rt and _f(x.get("quoteVolume")) > 1000
            )
            _STATIC_MULT_CACHE["aster_expected_oi_cnt"] = len(seen_rt) + len(rest)
            if rest:
                cur_idx = int(_STATIC_MULT_CACHE.get("aster_oi_cursor", 0)) % len(rest)
                tail = rest[cur_idx : cur_idx + 30]
                if len(tail) < 30 and len(rest) > 30:
                    tail += rest[: 30 - len(tail)]
                next_ast = cur_idx + 30
                if next_ast >= len(rest):
                    wrapped_ast = True
                _STATIC_MULT_CACHE["aster_oi_cursor"] = next_ast % len(rest)
                raw_targets.extend(tail)
            else:
                wrapped_ast = True
        elif missing_focus:
            raw_targets = missing_focus[:10]

        if raw_targets:
            def _run_ast_oi_bg(targets_snap: list[str] = list(raw_targets), wrap_snap: bool = wrapped_ast) -> None:
                ast_deadline = time.monotonic() + 6.0

                def _one_ast_oi(rs: str) -> tuple[str, float | None, bool, str]:
                    if time.monotonic() >= ast_deadline:
                        return rs, None, False, "__skip__"
                    try:
                        with _make_client(proxy_url, timeout=2.5) as oc:
                            resp = oc.get(f"https://fapi.asterdex.com/fapi/v1/openInterest?symbol={rs}", timeout=2.2)
                        if resp.status_code != 200:
                            return rs, None, False, f"http_{resp.status_code}"
                        j = resp.json() or {}
                        if j.get("openInterest") is None:
                            return rs, None, False, "empty_field"
                        return rs, _f(j.get("openInterest")), True, ""
                    except Exception as exc:
                        return rs, None, False, type(exc).__name__

                ts_ast_oi = time.time()
                with ThreadPoolExecutor(max_workers=4) as oi_pool:
                    for rs_k, oi_v, oi_ok, oi_err in oi_pool.map(_one_ast_oi, targets_snap):
                        if oi_err != "__skip__":
                            _write_oi_cache(_STATIC_MULT_CACHE["aster_oi"], rs_k, oi_v, ts_ast_oi, oi_ok, oi_err)
                if wrap_snap:
                    _STATIC_MULT_CACHE["aster_sweep_rounds"] = int(_STATIC_MULT_CACHE.get("aster_sweep_rounds", 0)) + 1

            _spawn_async_oi_sweep("aster", _run_ast_oi_bg)

        for it in usdt_list:
            code = str(it["symbol"])
            last_t24 = _f(it.get("lastPrice"))
            qv = _f(it.get("quoteVolume"))
            if last_t24 <= 0 or qv <= 1000:
                continue
            tot_vol += qv
            pairs += 1
            base, mult = _split_symbol_mult(code[:-4])
            pm = pm_map.get(code, {})
            bt = bt_map.get(code, {})
            bid_orig = _f(bt.get("bidPrice"))
            ask_orig = _f(bt.get("askPrice"))
            has_real_bbo = bid_orig > 0 and ask_orig > 0 and bid_orig <= ask_orig * 1.15
            last_raw = ((bid_orig + ask_orig) * 0.5) if (ast_bbo_newer and has_real_bbo) else last_t24
            bid_raw = bid_orig if bid_orig > 0 else last_raw
            ask_raw = ask_orig if ask_orig > 0 else last_raw
            mark_raw = _f(pm.get("markPrice"), last_raw)
            idx_raw = _f(pm.get("indexPrice"), mark_raw)
            raw_oi_opt, oi_ts_ms, oi_status, oi_reason = _read_oi_cache_state(
                _STATIC_MULT_CACHE["aster_oi"], code, now, fresh_age_sec=720.0, max_retain_sec=3600.0
            )
            px_ref = mark_raw if mark_raw > 0 else last_raw
            if oi_status == "ok" and raw_oi_opt is not None:
                oi_coin = raw_oi_opt * mult
                oi_u = raw_oi_opt * px_ref
                oi_last_c = oi_coin
                oi_last_u = oi_u
            else:
                oi_coin = 0.0
                oi_u = 0.0
                oi_last_c = (raw_oi_opt * mult) if raw_oi_opt is not None else 0.0
                oi_last_u = (raw_oi_opt * px_ref) if raw_oi_opt is not None else 0.0
            tot_oi += oi_u
            src_trade_ms = int(_f(it.get("closeTime")))
            t_cnt = int(_f(it.get("count"))) if it.get("count") is not None else None
            q_qual, q_reason = _evaluate_quote_quality(
                vol_24h_u=qv, has_real_bbo=has_real_bbo, require_bbo=bool(bt_map),
                source_trade_ms=src_trade_ms, now_ms=now_ms, trade_count=t_cnt, stale_ms=600_000,
            )
            _put_perp(
                perp,
                base,
                {
                    "code": code,
                    "last": last_raw / mult,
                    "markPx": (mark_raw if mark_raw > 0 else last_raw) / mult,
                    "indexPx": (idx_raw if idx_raw > 0 else mark_raw) / mult,
                    "bid": bid_raw / mult,
                    "ask": ask_raw / mult,
                    "bidDepthU": _f(bt.get("bidQty")) * bid_raw,
                    "askDepthU": _f(bt.get("askQty")) * ask_raw,
                    "vol24hU": qv,
                    "oiCoin": oi_coin,
                    "oiU": oi_u,
                    "oiStatus": oi_status,
                    "oiReason": oi_reason,
                    "oiLastValidCoin": oi_last_c if oi_status == "stale" else None,
                    "oiLastValidU": oi_last_u if oi_status == "stale" else None,
                    "fundingPct": round(_f(pm.get("lastFundingRate")) * 100.0, 4) if pm.get("lastFundingRate") not in (None, "") else None,
                    "fundingIntervalH": ast_fi_map.get(code),
                    "nextFundingMs": int(_f(pm.get("nextFundingTime"))),
                    "chgPct": _f(it.get("priceChangePercent")),
                    "sourceTradeMs": src_trade_ms or None,
                    "fetchedAtMs": aster_fetched_ms,
                    "oiFetchedAtMs": oi_ts_ms or None,
                    "hasRealBbo": has_real_bbo,
                    "quoteQuality": q_qual,
                    "quoteQualityReason": q_reason,
                },
                mult,
            )
    return {"venue": "aster", "perp": perp, "spot": {}, "totals": {"vol24hU": tot_vol, "oiU": tot_oi, "pairs": pairs}}


_DEX_MAX_STALE_SEC = 300.0


def _prune_stale_dex_quotes(spot_map: dict[str, dict[str, Any]], now_ms: int) -> dict[str, dict[str, Any]]:
    max_age_ms = int(_DEX_MAX_STALE_SEC * 1000)
    out: dict[str, dict[str, Any]] = {}
    for sym, q in spot_map.items():
        fts = int(_f(q.get("fetchedAtMs"), 0.0))
        if fts > 0 and (now_ms - fts) <= max_age_ms:
            out[sym] = q
    return out


def _fetch_dex_amm_cached(proxy_url: str | None) -> list[dict[str, Any]]:
    now = time.time()
    now_ms = int(now * 1000)
    if now - _DEX_CACHE["ts"] < 40 and _DEX_CACHE.get("items"):
        cached_items = []
        for it in _DEX_CACHE["items"]:
            fresh_spot = _prune_stale_dex_quotes(it.get("spot") or {}, now_ms)
            cached_items.append({
                "venue": it["venue"],
                "perp": fresh_spot,
                "spot": fresh_spot,
                "totals": {
                    "vol24hU": sum(_f(x.get("vol24hU")) for x in fresh_spot.values()),
                    "oiU": 0.0,
                    "pairs": len(fresh_spot),
                },
            })
        return cached_items

    prev_map = {x["venue"]: x for x in (_DEX_CACHE.get("items") or [])}
    uni_spot: dict[str, dict[str, Any]] = _prune_stale_dex_quotes((prev_map.get("uniswap") or {}).get("spot") or {}, now_ms)
    pan_spot: dict[str, dict[str, Any]] = _prune_stale_dex_quotes((prev_map.get("pancake") or {}).get("spot") or {}, now_ms)
    sol_spot: dict[str, dict[str, Any]] = _prune_stale_dex_quotes((prev_map.get("solana") or {}).get("spot") or {}, now_ms)
    uni_vol = sum(_f(x.get("vol24hU")) for x in uni_spot.values())
    pan_vol = sum(_f(x.get("vol24hU")) for x in pan_spot.values())
    sol_vol = sum(_f(x.get("vol24hU")) for x in sol_spot.values())
    eth_pools = {
        "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640": ("ETH", "WETH/USDC 0.05%"),
        "0x99ac8ca7087fa4a2a1fb6357269965a2014abc35": ("BTC", "WBTC/USDC 0.3%"),
        "0x11950d141ecb863f01007add7d1a342041227b58": ("PEPE", "PEPE/WETH 0.3%"),
        "0x1d42064fc4beb5f8aaf85f4617ae8b3b5b8bd801": ("UNI", "UNI/WETH 0.3%"),
        "0x5ab53ee1d50eef2c1dd3d5402789cd27bb52c1bb": ("AAVE", "AAVE/WETH 0.3%"),
        "0xa6cc3c2531fdaa6ae1a3ca84c2855806728693e8": ("LINK", "LINK/WETH 0.3%"),
        "0x3416cf6c708da44db2624d63ea0aaef7113527c6": ("USDC", "USDC/USDT 0.01%"),
    }
    bsc_pools = {
        "0x36696169c63e42cd08ce11f5deebbcebae652050": ("BNB", "WBNB/USDT 0.05%"),
        "0x46cf1cf8c69595804ba91dfdd8d6b960c9b0a7c4": ("BTC", "BTCB/USDT 0.05%"),
        "0xbe141893e4c6ad9272e8c04bab7e6a10604501a5": ("ETH", "ETH/USDT 0.05%"),
        "0x9c4ee895e4f6ce07ada631c508d1306db7502cce": ("USD1", "USD1/USDT 0.01%"),
    }
    sol_pools = {
        "B5UUGqshnzEp5XzkbnMn64rpJy5WMFJFU2JP8zd1yBX8": ("USDGO", "USDGO/USDC Orca"),
        "BCDdHonby65iduz3Ev3c9v5XjNkzyu5e56KRFHpBM4T9": ("USD1", "USD1/USDC Sol"),
        "3ucNos4NbumPLZNWztqGHNFFgkHeRMBQAVemeeomsUxv": ("SOL", "SOL/USDC Raydium"),
    }
    any_fresh = False
    try:
        with _make_client(proxy_url, timeout=6.0) as c:
            u_eth = "https://api.geckoterminal.com/api/v2/networks/eth/pools/multi/" + ",".join(eth_pools.keys())
            r_eth = c.get(u_eth)
            if r_eth.status_code == 200:
                eth_ms = int(time.time() * 1000)
                uni_spot, uni_vol = {}, 0.0
                for p in r_eth.json().get("data", []) or []:
                    attr = p.get("attributes") or {}
                    addr = str(attr.get("address") or "").lower()
                    if addr not in eth_pools:
                        continue
                    sym, label = eth_pools[addr]
                    px_b = _f(attr.get("base_token_price_usd"))
                    px_q = _f(attr.get("quote_token_price_usd"))
                    px = px_q if (0.95 <= px_b <= 1.05 and px_q > 2.0) else px_b
                    if px <= 0:
                        continue
                    qv = _f((attr.get("volume_usd") or {}).get("h24"))
                    res_u = _f(attr.get("reserve_in_usd"))
                    uni_vol += qv
                    half = px * (0.0001 if sym in STABLECOIN_META else 0.0005)
                    uni_spot[sym] = {
                        "code": label,
                        "last": px,
                        "bid": px - half,
                        "ask": px + half,
                        "bidDepthU": res_u * 0.02,
                        "askDepthU": res_u * 0.02,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": None,
                        "funding8hPct": None,
                        "chgPct": _f((attr.get("price_change_percentage") or {}).get("h24")),
                        "fetchedAtMs": eth_ms,
                        "hasRealBbo": False,
                        "isSyntheticQuote": True,
                        "quoteQuality": "synthetic_dex",
                        "quoteQualityReason": "链上AMM合成估价(非实盘口)",
                    }
                any_fresh = True

            time.sleep(0.5)
            u_bsc = "https://api.geckoterminal.com/api/v2/networks/bsc/pools/multi/" + ",".join(bsc_pools.keys())
            r_bsc = c.get(u_bsc)
            if r_bsc.status_code == 200:
                bsc_ms = int(time.time() * 1000)
                pan_spot, pan_vol = {}, 0.0
                for p in r_bsc.json().get("data", []) or []:
                    attr = p.get("attributes") or {}
                    addr = str(attr.get("address") or "").lower()
                    if addr not in bsc_pools:
                        continue
                    sym, label = bsc_pools[addr]
                    px_b = _f(attr.get("base_token_price_usd"))
                    px_q = _f(attr.get("quote_token_price_usd"))
                    px = px_q if (0.95 <= px_b <= 1.05 and px_q > 2.0) else px_b
                    if px <= 0:
                        continue
                    qv = _f((attr.get("volume_usd") or {}).get("h24"))
                    res_u = _f(attr.get("reserve_in_usd"))
                    pan_vol += qv
                    half = px * (0.0001 if sym in STABLECOIN_META else 0.0005)
                    pan_spot[sym] = {
                        "code": label,
                        "last": px,
                        "bid": px - half,
                        "ask": px + half,
                        "bidDepthU": res_u * 0.02,
                        "askDepthU": res_u * 0.02,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": None,
                        "funding8hPct": None,
                        "chgPct": _f((attr.get("price_change_percentage") or {}).get("h24")),
                        "fetchedAtMs": bsc_ms,
                        "hasRealBbo": False,
                        "isSyntheticQuote": True,
                        "quoteQuality": "synthetic_dex",
                        "quoteQualityReason": "链上AMM合成估价(非实盘口)",
                    }
                any_fresh = True

            time.sleep(0.5)
            u_sol = "https://api.geckoterminal.com/api/v2/networks/solana/pools/multi/" + ",".join(sol_pools.keys())
            r_sol = c.get(u_sol)
            if r_sol.status_code == 200:
                sol_ms = int(time.time() * 1000)
                sol_spot, sol_vol = {}, 0.0
                for p in r_sol.json().get("data", []) or []:
                    attr = p.get("attributes") or {}
                    addr = str(attr.get("address") or "")
                    if addr not in sol_pools:
                        continue
                    sym, label = sol_pools[addr]
                    px_b = _f(attr.get("base_token_price_usd"))
                    px_q = _f(attr.get("quote_token_price_usd"))
                    px = px_q if (0.95 <= px_b <= 1.05 and px_q > 2.0) else px_b
                    if px <= 0:
                        continue
                    qv = _f((attr.get("volume_usd") or {}).get("h24"))
                    res_u = _f(attr.get("reserve_in_usd"))
                    sol_vol += qv
                    half = px * (0.0001 if sym in STABLECOIN_META else 0.0005)
                    sol_spot[sym] = {
                        "code": label,
                        "last": px,
                        "bid": px - half,
                        "ask": px + half,
                        "bidDepthU": res_u * 0.02,
                        "askDepthU": res_u * 0.02,
                        "vol24hU": qv,
                        "oiU": 0.0,
                        "fundingPct": None,
                        "funding8hPct": None,
                        "chgPct": _f((attr.get("price_change_percentage") or {}).get("h24")),
                        "fetchedAtMs": sol_ms,
                        "hasRealBbo": False,
                        "isSyntheticQuote": True,
                        "quoteQuality": "synthetic_dex",
                        "quoteQualityReason": "链上AMM合成估价(非实盘口)",
                    }
                any_fresh = True
    except Exception as exc:
        logger.debug("GeckoTerminal radar refresh err: %s", exc)

    items = [
        {"venue": "uniswap", "perp": uni_spot, "spot": uni_spot, "totals": {"vol24hU": uni_vol, "oiU": 0.0, "pairs": len(uni_spot)}},
        {"venue": "pancake", "perp": pan_spot, "spot": pan_spot, "totals": {"vol24hU": pan_vol, "oiU": 0.0, "pairs": len(pan_spot)}},
        {"venue": "solana", "perp": sol_spot, "spot": sol_spot, "totals": {"vol24hU": sol_vol, "oiU": 0.0, "pairs": len(sol_spot)}},
    ]
    if any_fresh:
        _DEX_CACHE["ts"] = now
    _DEX_CACHE["items"] = items
    return items


def _fill_from_nas_radar(results: dict[str, dict[str, Any]]) -> None:
    url = os.getenv("QUANT_NAS_RADAR_URL")
    missing = [v for v in ("binance", "bybit", "gate", "bitget", "mexc") if not results.get(v, {}).get("perp")]
    if not url or not missing:
        return
    with _CACHE_LOCK:
        focus = {sym for sym, seen in _RECENT_OI_VIEWS.items() if time.monotonic() - seen < 300}
        focus.update(_HIGH_FREQ_OI_SYMS)
    focus.update(get_watchlist())
    try:
        with httpx.Client(timeout=4.0, trust_env=False) as client:
            response = client.get(url, params={"extra": ",".join(sorted(focus))})
            response.raise_for_status()
            snapshot = response.json()
        asof = int(snapshot["ts_utc_ms"])
        if not -5_000 <= time.time() * 1000 - asof <= 90_000:
            return
        for venue in missing:
            markets = {}
            for kind in ("perp", "spot"):
                quotes = {}
                for sym, venues in snapshot[kind].items():
                    quote = venues.get(venue)
                    if quote and _f(quote.get("last")) > 0:
                        quotes[sym] = dict(quote, quoteSource="nas_radar", quoteTimeMs=asof)
                markets[kind] = quotes
            if markets["perp"]:
                results[venue] = {"venue": venue, **markets, "totals": snapshot["venue_totals"][venue]}
    except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError) as exc:
        logger.debug("NAS radar unavailable: %s", exc)


_LAST_GOOD_VENUE_PERP: dict[str, tuple[float, dict[str, Any], dict[str, Any]]] = {}
_LAST_GOOD_VENUE_SPOT: dict[str, tuple[float, dict[str, Any]]] = {}
_VENUE_GRACE_SEC = 150.0
_REFRESH_LOCK = threading.Lock()


def _ensure_radar_initialized() -> None:
    """Single-flight cold-start guard: prevents concurrent boot requests from running N duplicate 11-exchange scans."""
    if _FULL_STATE["ts_utc_ms"] != 0:
        return
    with _REFRESH_LOCK:
        if _FULL_STATE["ts_utc_ms"] == 0:
            _refresh_radar_once_unlocked()


def _refresh_radar_once() -> None:
    with _REFRESH_LOCK:
        _refresh_radar_once_unlocked()


_RADAR_FETCH_POOL = ThreadPoolExecutor(max_workers=15, thread_name_prefix="radar-venue")
_RADAR_INFLIGHT: dict[str, Future[Any]] = {}
_RADAR_INFLIGHT_LOCK = threading.Lock()
_SECONDARY_LAST_DISPATCH_MONO = 0.0
_LAST_ALERT_EVAL_MONO = 0.0


def _refresh_radar_once_unlocked() -> None:
    """Decoupled fast-lane refresh: 7 primary venues tick every ~1s without waiting for slow secondary venues."""
    global _SECONDARY_LAST_DISPATCH_MONO, _LAST_ALERT_EVAL_MONO
    _load_persisted_polling_oi_cache()
    s = get_settings()
    proxy_url = s.crypto_proxy_url
    is_cold_boot = _FULL_STATE["ts_utc_ms"] == 0
    now_mono = time.monotonic()

    primary_fetchers = [
        _fetch_binance,
        _fetch_okx,
        _fetch_bybit,
        _fetch_bitget,
        _fetch_mexc,
        _fetch_hyperliquid,
        _fetch_aster,
        _fetch_gate,
    ]
    secondary_fetchers = [
        _fetch_kucoin,
        _fetch_bingx,
        _fetch_htx,
        _fetch_coinbase,
        _fetch_deribit,
        _fetch_dydx,
    ]

    dispatch_secondary = is_cold_boot or (now_mono - _SECONDARY_LAST_DISPATCH_MONO) >= 8.0
    if dispatch_secondary:
        _SECONDARY_LAST_DISPATCH_MONO = now_mono

    primary_futs: dict[Future[Any], str] = {}
    all_futs: dict[Future[Any], str] = {}
    with _RADAR_INFLIGHT_LOCK:
        for fn in primary_fetchers:
            name = fn.__name__
            existing = _RADAR_INFLIGHT.get(name)
            if existing is not None and not existing.done():
                fut = existing
            else:
                fut = _RADAR_FETCH_POOL.submit(fn, proxy_url)
                _RADAR_INFLIGHT[name] = fut
            primary_futs[fut] = name
            all_futs[fut] = name

        for fn in secondary_fetchers:
            name = fn.__name__
            existing = _RADAR_INFLIGHT.get(name)
            if existing is not None:
                all_futs[existing] = name
            elif dispatch_secondary:
                fut = _RADAR_FETCH_POOL.submit(fn, proxy_url)
                _RADAR_INFLIGHT[name] = fut
                all_futs[fut] = name

        # DEX AMM also runs asynchronously off the critical path
        dex_existing = _RADAR_INFLIGHT.get("_dex_amm")
        if dex_existing is None and (is_cold_boot or (time.time() - _DEX_CACHE["ts"]) >= 40.0):
            _RADAR_INFLIGHT["_dex_amm"] = _RADAR_FETCH_POOL.submit(_fetch_dex_amm_cached, proxy_url)

    # Wait up to 2.6s on normal ticks (8.0s on cold boot) so primary venues align within the same fetch window
    wait_budget = 8.0 if is_cold_boot else 2.6
    cf_wait(list(primary_futs.keys()), timeout=wait_budget)

    results: dict[str, dict[str, Any]] = {}
    harvested_dex: list[dict[str, Any]] | None = None
    with _RADAR_INFLIGHT_LOCK:
        for fut, name in list(all_futs.items()):
            if fut.done():
                if _RADAR_INFLIGHT.get(name) is fut:
                    _RADAR_INFLIGHT.pop(name, None)
                try:
                    res = fut.result()
                    if isinstance(res, dict) and res.get("venue"):
                        results[res["venue"]] = res
                except Exception as exc:
                    logger.debug("Live venue fetch error (%s): %s", name, exc)

        dex_fut = _RADAR_INFLIGHT.get("_dex_amm")
        if dex_fut is not None and dex_fut.done():
            _RADAR_INFLIGHT.pop("_dex_amm", None)
            try:
                harvested_dex = dex_fut.result()
            except Exception:
                harvested_dex = None

    now_m = time.monotonic()
    for v in VENUE_META:
        vid = v["id"]
        if vid in ("uniswap", "pancake", "solana"):
            continue
        cur = results.get(vid) or {"venue": vid, "perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}}
        cur_perp = cur.get("perp") or {}
        cur_spot = cur.get("spot") or {}
        cur_totals = cur.get("totals") or {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}
        if cur_perp:
            _LAST_GOOD_VENUE_PERP[vid] = (now_m, cur_perp, cur_totals)
        else:
            prev_p = _LAST_GOOD_VENUE_PERP.get(vid)
            if prev_p and (now_m - prev_p[0]) <= _VENUE_GRACE_SEC:
                cur_perp = prev_p[1]
                cur_totals = prev_p[2]
        if cur_spot:
            _LAST_GOOD_VENUE_SPOT[vid] = (now_m, cur_spot)
        else:
            prev_s = _LAST_GOOD_VENUE_SPOT.get(vid)
            if prev_s and (now_m - prev_s[0]) <= _VENUE_GRACE_SEC:
                cur_spot = prev_s[1]
        results[vid] = {"venue": vid, "perp": cur_perp, "spot": cur_spot, "totals": cur_totals}

    if is_cold_boot:
        _fill_from_nas_radar(results)
    for dex_res in (harvested_dex or _DEX_CACHE.get("items") or []):
        results[dex_res["venue"]] = dex_res

    all_perp: dict[str, dict[str, Any]] = {}
    all_spot: dict[str, dict[str, Any]] = {}
    venue_totals: dict[str, Any] = {}

    def _attach_canonical_funding_8h(q_obj: dict[str, Any]) -> None:
        raw8 = q_obj.get("funding8hPct")
        if raw8 is not None:
            try:
                v8 = float(raw8)
                if math.isfinite(v8):
                    q_obj["funding8hPct"] = round(v8, 4)
                    return
            except Exception:
                pass
        fp = q_obj.get("fundingPct")
        iv = q_obj.get("fundingIntervalH")
        if fp is not None and iv is not None:
            try:
                fp_f, iv_f = float(fp), float(iv)
                if math.isfinite(fp_f) and math.isfinite(iv_f) and 0.0 < iv_f <= 24.0:
                    q_obj["funding8hPct"] = round(fp_f * (8.0 / iv_f), 4)
                    return
            except Exception:
                pass
        q_obj["funding8hPct"] = None

    for v in VENUE_META:
        vid = v["id"]
        vres = results.get(vid, {"perp": {}, "spot": {}, "totals": {"vol24hU": 0.0, "oiU": 0.0, "pairs": 0}})
        venue_totals[vid] = vres["totals"]
        for sym, q in vres["perp"].items():
            target_sym = resolve_venue_asset_key(vid, str(q.get("code") or ""), sym, market="perp")
            if target_sym:
                if v.get("hasOi"):
                    _attach_canonical_funding_8h(q)
                all_perp.setdefault(target_sym, {})[vid] = q
        for sym, q in vres["spot"].items():
            target_sym = resolve_venue_asset_key(vid, str(q.get("code") or ""), sym, market="spot")
            if target_sym:
                all_spot.setdefault(target_sym, {})[vid] = q

    alias_to_canon, canon_aliases, tradfi_syms, merge_excluded = _unify_cross_exchange_aliases(all_perp, all_spot)

    # Throttle heavy 4-tier Feishu alert evaluation to every 3.0s so 1s price ticks stay ultra-light
    if is_cold_boot or (now_mono - _LAST_ALERT_EVAL_MONO) >= 3.0:
        _LAST_ALERT_EVAL_MONO = now_mono
        try:
            stable_rows, active_alerts = evaluate_market_alerts(
                all_perp=all_perp,
                all_spot=all_spot,
                watchlist=get_watchlist(),
                stable_meta=STABLECOIN_META,
                core_syms=set(CORE_COIN_MAP.keys()),
            )
        except Exception as exc:
            logger.warning("Alert evaluation error: %s", exc)
            stable_rows = list(_FULL_STATE.get("stable_monitor") or [])
            active_alerts = list(_FULL_STATE.get("active_alerts") or [])
    else:
        stable_rows = list(_FULL_STATE.get("stable_monitor") or [])
        active_alerts = list(_FULL_STATE.get("active_alerts") or [])

    with _CACHE_LOCK:
        _FULL_STATE["ts_utc_ms"] = int(time.time() * 1000)
        _FULL_STATE["perp"] = all_perp
        _FULL_STATE["spot"] = all_spot
        _FULL_STATE["venue_totals"] = venue_totals
        _FULL_STATE["stable_monitor"] = stable_rows
        _FULL_STATE["active_alerts"] = active_alerts
        _FULL_STATE["alias_map"] = alias_to_canon
        _FULL_STATE["canon_aliases"] = canon_aliases
        _FULL_STATE["tradfi_syms"] = tradfi_syms
        _FULL_STATE["merge_excluded"] = merge_excluded
    _persist_polling_oi_cache_if_due(time.time())


def _bg_loop() -> None:
    while True:
        idle_sec = time.monotonic() - _LAST_VIEWER_TS
        try:
            _refresh_radar_once()
        except Exception as exc:
            logger.debug("Radar bg refresh error: %s", exc)
        if idle_sec > 150.0:
            # Gentle 20s sentinel mode when browser is closed: keeps 24/7 Feishu alerts alive at <10% traffic!
            _WAKE_EVENT.wait(timeout=20.0)
            _WAKE_EVENT.clear()
        else:
            time.sleep(0.55)


def ensure_radar_bg_started(touch_viewer: bool = True) -> None:
    global _BG_STARTED, _LAST_VIEWER_TS
    if touch_viewer:
        now_m = time.monotonic()
        was_idle = (now_m - _LAST_VIEWER_TS) > 150.0
        _LAST_VIEWER_TS = now_m
        if was_idle:
            _WAKE_EVENT.set()
    with _CACHE_LOCK:
        if _BG_STARTED:
            return
        _BG_STARTED = True
    t = threading.Thread(target=_bg_loop, name="radar-bg-refresher", daemon=True)
    t.start()


def _sample_price_for(sym: str, all_perp: dict, all_spot: dict) -> float:
    for m in (all_perp.get(sym) or {}, all_spot.get(sym) or {}):
        for q in m.values():
            if q.get("last", 0) > 0:
                return float(q["last"])
    return 0.0


def compute_stablecoin_monitor(all_spot: dict[str, dict[str, Any]], all_perp: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Compute real-time peg deviation & liquid cross-venue spread across all tracked stablecoins."""
    vname_map = {v["id"]: v["name"] for v in VENUE_META}
    cfg_path = get_settings().meta_dir / "stablecoin_alert_config.json"
    cfg: dict[str, Any] = {}
    if cfg_path.exists():
        try:
            cfg = json.loads(cfg_path.read_text())
        except Exception:
            cfg = {}

    warn_peg_bps = float(cfg.get("warn_peg_bps", 20.0))        # Default visual warning: ±20 bps (±0.20%)
    crit_peg_bps = float(cfg.get("crit_peg_bps", 50.0))        # Default critical alert: ±50 bps (±0.50%)
    warn_spread_bps = float(cfg.get("warn_spread_bps", 15.0))  # Cross-venue spread warning: 15 bps (0.15%)
    crit_spread_bps = float(cfg.get("crit_spread_bps", 35.0))  # Cross-venue spread critical: 35 bps (0.35%)
    min_liq_vol = float(cfg.get("min_venue_vol_u", 25_000.0))

    items: list[dict[str, Any]] = []
    for sym, meta in STABLECOIN_META.items():
        qmap = dict(all_perp.get(sym) or {})
        qmap.update(all_spot.get(sym) or {})
        valid = {
            vid: q
            for vid, q in qmap.items()
            if 0.80 <= _f(q.get("last")) <= 1.20 and _f(q.get("vol24hU")) >= 1_000.0
        }
        if not valid:
            continue

        # Liquid subset (>= $25k 24h vol) prevents dust books from triggering false spread alerts
        liq_valid = {vid: q for vid, q in valid.items() if _f(q.get("vol24hU")) >= min_liq_vol} or valid

        w_num, w_den, tot_vol = 0.0, 0.0, 0.0
        low_px, low_v = float("inf"), ""
        high_px, high_v = -1.0, ""
        min_ask, max_bid = float("inf"), -1.0

        for vid, q in valid.items():
            tot_vol += _f(q.get("vol24hU"))

        for vid, q in liq_valid.items():
            px = _f(q.get("last"))
            vol = max(_f(q.get("vol24hU")), 1.0)
            w_num += px * vol
            w_den += vol
            if px < low_px:
                low_px, low_v = px, vid
            if px > high_px:
                high_px, high_v = px, vid
            if _f(q.get("ask")) > 0 and _f(q.get("ask")) < min_ask:
                min_ask = _f(q.get("ask"))
            if _f(q.get("bid")) > max_bid:
                max_bid = _f(q.get("bid"))

        vwap = (w_num / w_den) if w_den > 0 else 1.0
        peg_dev_bps = round((vwap - 1.0) * 10000.0, 1)
        last_spread_bps = round((high_px - low_px) / low_px * 10000.0, 1) if (0 < low_px < float("inf") and len(liq_valid) >= 2) else 0.0
        exec_spread_bps = round((max_bid - min_ask) / min_ask * 10000.0, 1) if (0 < min_ask < float("inf") and max_bid > 0 and len(liq_valid) >= 2) else 0.0

        level = "ok"
        reasons: list[str] = []
        if abs(peg_dev_bps) >= crit_peg_bps:
            level = "critical"
            reasons.append(f"锚定偏离 {peg_dev_bps:+.1f}bps")
        elif abs(peg_dev_bps) >= warn_peg_bps:
            level = "warn"
            reasons.append(f"锚定偏离 {peg_dev_bps:+.1f}bps")

        if last_spread_bps >= crit_spread_bps:
            level = "critical"
            reasons.append(f"跨所价差 {last_spread_bps:.1f}bps")
        elif last_spread_bps >= warn_spread_bps and level == "ok":
            level = "warn"
            reasons.append(f"跨所价差 {last_spread_bps:.1f}bps")

        entry = {
            "sym": sym,
            "name": meta["name"],
            "featured": meta["featured"],
            "vwap": round(vwap, 5),
            "peg_dev_bps": peg_dev_bps,
            "spread_bps": last_spread_bps,
            "exec_spread_bps": exec_spread_bps,
            "low_venue": vname_map.get(low_v, low_v),
            "low_px": round(low_px, 5) if low_px < float("inf") else round(vwap, 5),
            "high_venue": vname_map.get(high_v, high_v),
            "high_px": round(high_px, 5) if high_px > 0 else round(vwap, 5),
            "vol24hU": tot_vol,
            "venue_count": len(valid),
            "level": level,
            "reason": " · ".join(reasons),
        }
        items.append(entry)

        webhook_url = str(cfg.get("feishu_webhook_url") or os.environ.get("FEISHU_ALERT_WEBHOOK") or "").strip()
        if cfg.get("enabled") and webhook_url and level in ("warn", "critical"):
            cooldown = float(cfg.get("cooldown_sec", 900.0))
            now_t = time.time()
            if now_t - _FEISHU_LAST_SENT.get(sym, 0.0) >= cooldown:
                _FEISHU_LAST_SENT[sym] = now_t
                try:
                    title = f"🚨 稳定币异动预警：{sym} ({entry['reason']})"
                    txt = (
                        f"{title}\n"
                        f"• 全网加权均价: {entry['vwap']:.5f} (偏离 $1.00: {peg_dev_bps:+.1f} bps)\n"
                        f"• 跨所最高/最低: {entry['high_venue']} {entry['high_px']:.5f} vs {entry['low_venue']} {entry['low_px']:.5f} (价差 {last_spread_bps:.1f} bps)\n"
                        f"• 24h总成交额: ${tot_vol:,.0f} ({len(valid)} 家渠道在线)"
                    )
                    httpx.post(webhook_url, json={"msg_type": "text", "content": {"text": txt}}, timeout=4.0)
                except Exception as exc:
                    logger.warning("Feishu alert push failed for %s: %s", sym, exc)

    lvl_ord = {"critical": 0, "warn": 1, "ok": 2}
    items.sort(key=lambda x: (lvl_ord.get(x["level"], 2), 0 if x["featured"] else 1, -x["vol24hU"]))
    return items


def get_usdc_usdt_rate(all_spot: dict[str, dict[str, Any]]) -> float:
    """Compute live median USDC/USDT mid rate from CEX spot tickers so USDC venues align to USDT."""
    usdc_spot = all_spot.get("USDC") or {}
    rates: list[float] = []
    for vid in ("binance", "okx", "bybit", "bitget", "mexc"):
        q = usdc_spot.get(vid)
        if not isinstance(q, dict):
            continue
        bid = _f(q.get("bid"))
        ask = _f(q.get("ask"))
        px = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else _f(q.get("last"))
        if 0.95 <= px <= 1.05:
            rates.append(px)
    if not rates:
        return 1.0
    rates.sort()
    return round(rates[len(rates) // 2], 6)


def _select_scan_opportunity_syms(
    all_perp: dict[str, dict[str, Any]],
    all_spot: dict[str, dict[str, Any]],
    usdc_usdt_rate: float,
    enabled_venues: set[str],
    now_ms: int,
    limit: int = 42,
) -> list[str]:
    """Scan full market across enabled venues for top perp/funding/basis/spot arbitrage & anomaly candidates."""
    usdc_venues = {"hyperliquid", "dydx", "deribit"}
    perp_candidates: list[tuple[float, str]] = []
    funding_candidates: list[tuple[float, str]] = []
    basis_candidates: list[tuple[float, str]] = []
    spot_candidates: list[tuple[float, str]] = []

    def _is_ok_bbo(q: dict[str, Any]) -> bool:
        if not isinstance(q, dict) or q.get("assetMismatch"):
            return False
        if str(q.get("quoteQuality") or "ok") != "ok" or q.get("hasRealBbo") is not True:
            return False
        if _f(q.get("bid")) <= 0 or _f(q.get("ask")) <= 0:
            return False
        st_ms = q.get("sourceTradeMs")
        if st_ms and now_ms > 0 and (now_ms - int(st_ms)) > 300_000:
            return False
        return True

    perp_vids = tuple(v["id"] for v in VENUE_META if v.get("hasOi") and (not enabled_venues or v["id"] in enabled_venues))
    spot_vids = tuple(v["id"] for v in VENUE_META if v["id"] not in ("uniswap", "pancake", "solana") and (not enabled_venues or v["id"] in enabled_venues))

    for sym, raw_p in all_perp.items():
        if sym in STABLECOIN_META:
            continue
        kept_p, _ = filter_consistent_perp_venues(raw_p, perp_vids)
        valid_p: list[tuple[str, dict[str, Any], float, float]] = []
        f8_vals: list[float] = []
        tot_v = 0.0
        for vid in perp_vids:
            q = kept_p.get(vid)
            if not q or not _is_ok_bbo(q):
                continue
            qv = _f(q.get("vol24hU"))
            if qv < 300_000.0:
                continue
            fx = usdc_usdt_rate if vid in usdc_venues else 1.0
            ask_u = _f(q.get("ask")) * fx
            bid_u = _f(q.get("bid")) * fx
            if ask_u > 0 and bid_u > 0:
                valid_p.append((vid, q, ask_u, bid_u))
                tot_v += qv
                f8 = q.get("funding8hPct")
                if f8 is not None and math.isfinite(_f(f8, float("nan"))):
                    f8_vals.append(float(f8))

        if len(valid_p) >= 2:
            min_ask = min(x[2] for x in valid_p)
            max_bid = max(x[3] for x in valid_p)
            if min_ask > 0:
                sp_bps = (max_bid - min_ask) / min_ask * 10_000.0
                if sp_bps >= 5.0:
                    # Prefer higher spread with real volume weight
                    perp_candidates.append((sp_bps * (1.2 if tot_v >= 10_000_000 else 1.0), sym))
        if len(f8_vals) >= 2:
            f_diff = max(f8_vals) - min(f8_vals)
            if f_diff >= 0.025:
                funding_candidates.append((f_diff, sym))

        # Same-venue basis (both positive carry and severe negative basis anomaly)
        raw_s = all_spot.get(sym) or {}
        if raw_s and kept_p:
            ref_px = _dominant_quote_px(kept_p)
            kept_s, _ = filter_consistent_spot_venues(raw_s, ref_perp_px=ref_px)
            best_b = 0.0
            for vid in ("binance", "okx", "bitget", "mexc", "bybit"):
                if enabled_venues and vid not in enabled_venues:
                    continue
                pq = kept_p.get(vid)
                sq = kept_s.get(vid)
                if pq and sq and _is_ok_bbo(pq) and _is_ok_bbo(sq):
                    if _f(pq.get("vol24hU")) < 300_000.0 or _f(sq.get("vol24hU")) < 200_000.0:
                        continue
                    pos_bps = (_f(pq["bid"]) - _f(sq["ask"])) / _f(sq["ask"]) * 10_000.0
                    rev_bps = (_f(sq["bid"]) - _f(pq["ask"])) / _f(pq["ask"]) * 10_000.0
                    best_b = max(best_b, pos_bps, rev_bps * 0.85)
            if best_b >= 12.0:
                basis_candidates.append((best_b, sym))

    for sym, raw_s in all_spot.items():
        if sym in STABLECOIN_META:
            continue
        ref_p = _dominant_quote_px(all_perp.get(sym) or {}) if all_perp.get(sym) else 0.0
        kept_s, _ = filter_consistent_spot_venues(raw_s, ref_perp_px=ref_p)
        valid_s: list[tuple[str, float, float]] = []
        for vid in spot_vids:
            q = kept_s.get(vid)
            if not q or not _is_ok_bbo(q):
                continue
            if _f(q.get("vol24hU")) < 300_000.0:
                continue
            valid_s.append((vid, _f(q["ask"]), _f(q["bid"])))
        if len(valid_s) >= 2:
            min_a = min(x[1] for x in valid_s)
            max_b = max(x[2] for x in valid_s)
            if min_a > 0:
                sp_bps = (max_b - min_a) / min_a * 10_000.0
                if sp_bps >= 15.0:
                    spot_candidates.append((sp_bps, sym))

    perp_candidates.sort(reverse=True)
    funding_candidates.sort(reverse=True)
    basis_candidates.sort(reverse=True)
    spot_candidates.sort(reverse=True)

    picked: list[str] = []
    seen: set[str] = set()
    for bucket, quota in (
        (perp_candidates, 16),
        (funding_candidates, 10),
        (basis_candidates, 10),
        (spot_candidates, 10),
    ):
        cnt = 0
        for _, sym in bucket:
            if sym not in seen:
                seen.add(sym)
                picked.append(sym)
                cnt += 1
                if cnt >= quota or len(picked) >= limit:
                    break
        if len(picked) >= limit:
            break
    return picked


def get_live_radar_snapshot(extra_syms: list[str] | None = None, mode: str = "scan") -> dict[str, Any]:
    """Return radar snapshot in 'scan' (full-market opportunity scan + majors + watchlist) or 'core' mode."""
    from quant_hub.api.fee_profile import PRIMARY_VENUES, load_fee_profile
    from quant_hub.api.l2_depth import get_cached_l2_summaries

    ensure_radar_bg_started()
    if _FULL_STATE["ts_utc_ms"] == 0:
        _ensure_radar_initialized()

    wl = get_watchlist()
    fee_prof = load_fee_profile()
    enabled_v = {
        vid for vid, vc in (fee_prof.get("venues") or {}).items()
        if isinstance(vc, dict) and vc.get("enabled", True)
    } or set(PRIMARY_VENUES)

    extras: list[str] = []
    for raw_s in (extra_syms or []):
        if not str(raw_s or "").strip():
            continue
        es = resolve_canonical_sym(raw_s) or normalize_sym(raw_s)
        if es:
            extras.append(es)
            _add_on_demand_oi_sym(es)

    with _CACHE_LOCK:
        ts_ms = _FULL_STATE["ts_utc_ms"]
        all_perp = _FULL_STATE["perp"]
        all_spot = _FULL_STATE["spot"]
        venue_totals = _FULL_STATE["venue_totals"]
        stable_mon = list(_FULL_STATE.get("stable_monitor") or [])
        act_alerts = list(_FULL_STATE.get("active_alerts") or [])
        canon_aliases = dict(_FULL_STATE.get("canon_aliases") or {})
        tradfi_set = set(_FULL_STATE.get("tradfi_syms") or set())

    static_rev_aliases: dict[str, set[str]] = {}
    for src_a, dst_c in CANONICAL_SYMBOL_ALIASES.items():
        static_rev_aliases.setdefault(dst_c, set()).add(src_a)

    usdc_usdt_rate = get_usdc_usdt_rate(all_spot)
    mode_norm = "core" if str(mode or "").strip().lower() == "core" else "scan"

    ordered_syms: list[str] = []
    seen = set()
    scan_syms: list[str] = []
    if mode_norm == "scan":
        scan_syms = _select_scan_opportunity_syms(all_perp, all_spot, usdc_usdt_rate, enabled_v, ts_ms, limit=42)
        base_pool = scan_syms + [c["sym"] for c in CORE_COINS[:12]] + wl + extras
    else:
        base_pool = [c["sym"] for c in CORE_COINS] + wl + extras

    for s_item in base_pool:
        if s_item and s_item not in seen:
            seen.add(s_item)
            ordered_syms.append(s_item)
            if len(ordered_syms) >= 85:
                break

    perp_venue_ids = tuple(v["id"] for v in VENUE_META if v.get("hasOi"))
    coins_out = []
    perp_out: dict[str, Any] = {}
    spot_out: dict[str, Any] = {}
    for sym in ordered_syms:
        raw_p = all_perp.get(sym, {})
        raw_s = all_spot.get(sym, {})
        kept_p, excl_p = filter_consistent_perp_venues(raw_p, perp_venue_ids)
        excl_p_vids = {x["venue"] for x in excl_p}
        ref_perp_px = _dominant_quote_px(kept_p) if kept_p else 0.0
        kept_s, excl_s = filter_consistent_spot_venues(raw_s, ref_perp_px=ref_perp_px)
        excl_s_vids = {x["venue"] for x in excl_s}

        if excl_p_vids:
            p_tagged = {
                vid: ({**q, "assetMismatch": True} if vid in excl_p_vids else q)
                for vid, q in raw_p.items()
            }
        else:
            p_tagged = raw_p
        if excl_s_vids:
            s_tagged = {
                vid: ({**q, "assetMismatch": True} if vid in excl_s_vids else q)
                for vid, q in raw_s.items()
            }
        else:
            s_tagged = raw_s

        px = ref_perp_px or _sample_price_for(sym, {sym: kept_p}, {sym: kept_s})
        c_meta = dict(_coin_meta_for(sym, px))
        merged_al = sorted((static_rev_aliases.get(sym) or set()) | {str(a).upper() for a in (canon_aliases.get(sym) or []) if a})
        if merged_al:
            c_meta["aliases"] = merged_al
        coins_out.append(c_meta)
        perp_out[sym] = p_tagged
        spot_out[sym] = s_tagged

    dw_summary: dict[str, Any] = {}
    dw_meta: dict[str, Any] = {}
    try:
        from quant_hub.api.oi_monitor import get_radar_dw_summary
        dw_summary, dw_meta = get_radar_dw_summary(ordered_syms)
    except Exception:
        dw_summary, dw_meta = {}, {}

    l2_cache = get_cached_l2_summaries(ordered_syms, notional_u=fee_prof.get("notional_u"), cat="perp", exec_mode=fee_prof.get("exec_mode"))

    return {
        "ts_utc_ms": ts_ms,
        "mode": mode_norm,
        "scan_count": len(scan_syms),
        "usdc_usdt_rate": usdc_usdt_rate,
        "fee_profile": fee_prof,
        "venues": VENUE_META,
        "coins": coins_out,
        "watchlist": wl,
        "total_universe_coins": len(set(all_perp.keys()) | set(all_spot.keys())),
        "venue_totals": venue_totals,
        "stablecoin_monitor": stable_mon or compute_stablecoin_monitor(all_spot, all_perp),
        "active_alerts": act_alerts,
        "alert_config_summary": public_alert_config(),
        "dw_summary": dw_summary,
        "dw_meta": dw_meta,
        "l2_cache": l2_cache,
        "tradfi_syms": sorted(s for s in tradfi_set if s in perp_out or s in spot_out),
        "perp": perp_out,
        "spot": spot_out,
    }


# ---------------------------------------------------------------------------
# Full-Universe On-Demand Search (750+ Coins + All Stablecoins)
# ---------------------------------------------------------------------------

def search_universe_coins(q: str, limit: int = 20) -> dict[str, Any]:
    ensure_radar_bg_started()
    rmap = _load_rank_map()
    wl_set = set(get_watchlist())
    raw_q = (q or "").strip()
    is_stable_filter = raw_q.upper() in ("STABLE", "STABLECOIN") or "稳定" in raw_q
    q_up = "" if is_stable_filter else normalize_sym(raw_q)
    q_canon = resolve_canonical_sym(q_up) if q_up else ""

    with _CACHE_LOCK:
        all_perp = _FULL_STATE["perp"]
        all_spot = _FULL_STATE["spot"]
        canon_aliases = dict(_FULL_STATE.get("canon_aliases") or {})

    # Build static + live reverse alias index so searching LONGXIA / BINANCELIFE finds 龙虾 / 币安人生 (R8)
    aliases_by_canon: dict[str, set[str]] = {}
    for c_sym, a_list in canon_aliases.items():
        if a_list:
            aliases_by_canon.setdefault(c_sym, set()).update(str(a).upper() for a in a_list if a)
    for src_a, dst_c in CANONICAL_SYMBOL_ALIASES.items():
        aliases_by_canon.setdefault(dst_c, set()).add(src_a)

    all_syms = set(rmap.keys()) | set(all_perp.keys()) | set(all_spot.keys()) | set(STABLECOIN_META.keys())
    matches = []
    for sym in all_syms:
        if not sym or sym == "BUSD":
            continue
        if is_stable_filter and sym not in STABLECOIN_META:
            continue
        sym_aliases = aliases_by_canon.get(sym) or set()
        matched_alias_exact = False
        matched_alias_sub = False
        if q_up:
            if q_up in sym or (q_canon and sym == q_canon):
                pass
            elif any(q_up == al for al in sym_aliases):
                matched_alias_exact = True
            elif any(q_up in al for al in sym_aliases):
                matched_alias_sub = True
            else:
                continue
        p_map = all_perp.get(sym, {})
        s_map = all_spot.get(sym, {})
        v_cnt = len(set(p_map.keys()) | set(s_map.keys()))
        if v_cnt == 0 and sym not in rmap and sym not in STABLECOIN_META:
            continue
        vol_sum = sum(v.get("vol24hU", 0.0) for v in p_map.values()) or sum(v.get("vol24hU", 0.0) for v in s_map.values())
        px = _sample_price_for(sym, all_perp, all_spot)
        rk = rmap.get(sym, 9999)
        exact_boost = (
            0
            if (q_up and (sym == q_up or sym == q_canon or matched_alias_exact))
            else (1 if (q_up and (sym.startswith(q_up) or matched_alias_sub)) else 2)
        )
        matches.append((exact_boost, rk, -vol_sum, sym, px, vol_sum, v_cnt, sorted(sym_aliases)[:4]))

    matches.sort(key=lambda x: (x[0], x[1], x[2], x[3]))
    items = [
        {
            "sym": m[3],
            "aliases": m[7],
            "rank": m[1] if m[1] < 9999 else None,
            "price": m[4],
            "dec": 5 if m[3] in STABLECOIN_META else _infer_decimals(m[4]),
            "is_stable": m[3] in STABLECOIN_META,
            "vol24hU": m[5],
            "live_venues": m[6],
            "in_watchlist": m[3] in wl_set,
        }
        for m in matches[: max(1, min(limit, 50))]
    ]
    return {"query": raw_q, "total_universe": len(all_syms), "items": items}


# ---------------------------------------------------------------------------
# Single-Coin All-Dimension Quant Dossier (NAS Parquet Lake + Live Overlay)
# ---------------------------------------------------------------------------

def _compute_lake_profile(sym: str) -> dict[str, Any]:
    """Compute historical regime, crowding, funding & 10.11 crash drawdown from NAS Parquet files."""
    now = time.time()
    with _CACHE_LOCK:
        cached = _LAKE_PROFILE_CACHE.get(sym)
        if cached and (now - cached[0]) < 60.0:
            _LAKE_PROFILE_CACHE.move_to_end(sym)
            return cached[1]

    s = get_settings()
    clean = s.clean_dir
    rmap = _load_rank_map()
    prof: dict[str, Any] = {
        "sym": sym,
        "rank": rmap.get(sym),
        "lake_1d_venues": [],
        "lake_1m_venues": [],
        "crash_l2_venues": [],
    }

    # 1. Discover all venues in NAS Data Lake that have 1d and 1m Parquet for this coin
    c1d_root = clean / "bars_1d" / "asset=crypto"
    primary_1d_path: Path | None = None
    primary_1d_mult = 1.0
    primary_1d_venue = ""
    cand_stems = [
        f"{sym}USDT",
        f"1000{sym}USDT",
        f"{sym}USDC",
        f"{sym}USD",
        f"{sym}USDC_SOLANA",
        f"{sym}USDT_BSC",
        f"{sym}USDT_ETH",
    ]

    venue_1d_set: set[str] = set()
    if sym == "BTC" and (c1d_root / "BTCUSDT_perp.parquet").exists():
        venue_1d_set.add("binance")
        primary_1d_path = c1d_root / "BTCUSDT_perp.parquet"
        primary_1d_mult = 1.0
        primary_1d_venue = "binance"
    if c1d_root.exists():
        for ex_dir in sorted(c1d_root.glob("exchange=*")):
            ex_name = ex_dir.name.split("=", 1)[-1]
            for mkt_name in ("perp", "spot"):
                mk_dir = ex_dir / f"market={mkt_name}"
                if not mk_dir.exists():
                    continue
                for stem in cand_stems:
                    fp = mk_dir / f"{stem}.parquet"
                    if fp.exists() and fp.stat().st_size > 200:
                        venue_1d_set.add(ex_name)
                        if primary_1d_path is None or (ex_name == "binance" and primary_1d_venue != "binance"):
                            primary_1d_path = fp
                            primary_1d_mult = 1000.0 if stem.startswith("1000") else 1.0
                            primary_1d_venue = ex_name
    prof["lake_1d_venues"] = sorted(venue_1d_set)

    b1m_root = clean / "bars_1m" / "asset=crypto"
    venue_1m_set: set[str] = set()
    if b1m_root.exists():
        for ex_dir in sorted(b1m_root.glob("exchange=*")):
            ex_name = ex_dir.name.split("=", 1)[-1]
            for mkt_name in ("perp", "spot"):
                mk_dir = ex_dir / f"market={mkt_name}"
                if not mk_dir.exists():
                    continue
                for stem in cand_stems:
                    sdir = mk_dir / f"symbol={stem}"
                    if sdir.exists() and any(f for f in sdir.glob("*.parquet") if ".tmp." not in f.name):
                        venue_1m_set.add(ex_name)
    if sym == "BTC" and (b1m_root / "year=2025" / "month=10" / "BTCUSDT_perp.parquet").exists():
        venue_1m_set.add("binance")
    prof["lake_1m_venues"] = sorted(venue_1m_set)

    # 2. Historical Regime from Primary 1d Parquet (ATH, 52W Range, 7d/30d/90d Ret, RV30, AvgVol30, Sparkline)
    if primary_1d_path is not None:
        try:
            tbl = pq.read_table(primary_1d_path, columns=["trade_date", "open", "high", "low", "close", "turnover"])
            if tbl.num_rows > 0:
                idx = pc.sort_indices(tbl, sort_keys=[("trade_date", "ascending")])
                tbl = tbl.take(idx)
                dates = [str(d) for d in tbl.column("trade_date").to_pylist()]
                opens = [float(x or 0.0) / primary_1d_mult for x in tbl.column("open").to_pylist()]
                highs = [float(x or 0.0) / primary_1d_mult for x in tbl.column("high").to_pylist()]
                lows = [float(x or 0.0) / primary_1d_mult for x in tbl.column("low").to_pylist()]
                closes = [float(x or 0.0) / primary_1d_mult for x in tbl.column("close").to_pylist()]
                qvols = [float(x or 0.0) for x in tbl.column("turnover").to_pylist()]

                n = len(closes)
                prof["primary_1d_venue"] = primary_1d_venue
                prof["listing_date"] = dates[0]
                prof["last_lake_date"] = dates[-1]
                prof["total_days"] = n

                ath_i = max(range(n), key=lambda i: highs[i])
                prof["ath_price"] = highs[ath_i]
                prof["ath_date"] = dates[ath_i]

                w52_h = highs[max(0, n - 365):]
                w52_l = [x for x in lows[max(0, n - 365):] if x > 0]
                prof["high_52w"] = max(w52_h) if w52_h else highs[-1]
                prof["low_52w"] = min(w52_l) if w52_l else lows[-1]

                c_last = closes[-1]
                if n > 7 and closes[-8] > 0:
                    prof["ret_7d_pct"] = round((c_last - closes[-8]) / closes[-8] * 100.0, 2)
                if n > 30 and closes[-31] > 0:
                    prof["ret_30d_pct"] = round((c_last - closes[-31]) / closes[-31] * 100.0, 2)
                if n > 90 and closes[-91] > 0:
                    prof["ret_90d_pct"] = round((c_last - closes[-91]) / closes[-91] * 100.0, 2)

                # 30D Annualized Realized Volatility
                c31 = closes[max(0, n - 31):]
                log_rets = [
                    math.log(c31[i] / c31[i - 1])
                    for i in range(1, len(c31))
                    if c31[i] > 0 and c31[i - 1] > 0
                ]
                if len(log_rets) >= 5:
                    mean_r = sum(log_rets) / len(log_rets)
                    var_r = sum((r - mean_r) ** 2 for r in log_rets) / max(1, len(log_rets) - 1)
                    prof["rv_30d_pct"] = round(math.sqrt(var_r) * math.sqrt(365.0) * 100.0, 1)

                q30 = [q for q in qvols[max(0, n - 31):-1] if q > 0]
                if q30:
                    prof["avg_vol_30d_u"] = sum(q30) / len(q30)

                sp_start = max(0, n - 30)
                prof["sparkline_30d"] = [
                    {
                        "d": dates[i][5:],
                        "o": opens[i],
                        "h": highs[i],
                        "l": lows[i],
                        "c": closes[i],
                        "q": qvols[i],
                    }
                    for i in range(sp_start, n)
                ]
        except Exception as exc:
            logger.debug("1d profile read err %s: %s", sym, exc)

    # 3. Derivatives Crowding (Binance 5m Top Trader L/S, Global L/S, Taker Ratio)
    for stem in (f"{sym}USDT", f"1000{sym}USDT"):
        dm_dir = clean / "deriv_metrics" / "exchange=binance" / f"symbol={stem}"
        if dm_dir.exists():
            dm_files = sorted(p for p in dm_dir.glob("*.parquet") if ".tmp." not in p.name)
            if dm_files:
                try:
                    dtbl = pq.read_table(dm_files[-1])
                    if dtbl.num_rows > 0:
                        last_idx = dtbl.num_rows - 1
                        prof["top_ls_pos_ratio"] = round(_f(dtbl.column("top_trader_ls_pos_ratio")[last_idx].as_py()), 3)
                        prof["top_ls_acct_ratio"] = round(_f(dtbl.column("top_trader_ls_acct_ratio")[last_idx].as_py()), 3)
                        prof["global_ls_acct_ratio"] = round(_f(dtbl.column("global_ls_acct_ratio")[last_idx].as_py()), 3)
                        prof["taker_buy_sell_ratio"] = round(_f(dtbl.column("taker_buy_sell_vol_ratio")[last_idx].as_py()), 3)
                        ts_m = int(dtbl.column("ts_utc_ms")[last_idx].as_py() or 0)
                        if ts_m > 0:
                            prof["deriv_metrics_date"] = datetime.fromtimestamp(ts_m / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
                        break
                except Exception:
                    pass

    # 4. Historical Funding Carry (30D average & 90D cumulative %)
    fr_candidates = [
        clean / "funding_rates" / "exchange=binance" / "market=perp" / f"{sym}USDT.parquet",
        clean / "funding_rates" / "exchange=binance" / "market=perp" / f"1000{sym}USDT.parquet",
    ]
    btc_fr_dir = clean / "funding_rates" / "exchange=binance" / f"symbol={sym}USDT"
    if btc_fr_dir.exists():
        fr_candidates.extend(sorted(p for p in btc_fr_dir.glob("*.parquet") if ".tmp." not in p.name)[-2:])
    for fr_path in fr_candidates:
        if fr_path.exists():
            try:
                ftbl = pq.read_table(fr_path, columns=["ts_utc_ms", "funding_rate"])
                if ftbl.num_rows > 0:
                    rates = [float(x or 0.0) * 100.0 for x in ftbl.column("funding_rate").to_pylist()]
                    r90 = rates[-90:]
                    r270 = rates[-270:]
                    if r90:
                        prof["funding_30d_avg_pct"] = round(sum(r90) / len(r90), 4)
                    if r270:
                        prof["funding_90d_cum_pct"] = round(sum(r270), 3)
                    break
            except Exception:
                pass

    # 5. 2025-10-11 Historic Crash Stress-Test Fingerprint (from 2025 1m NVMe Parquet + Cold L2 check)
    pre_ts = int(datetime(2025, 10, 10, 20, 0, tzinfo=timezone.utc).timestamp() * 1000)
    trough_end_ts = int(datetime(2025, 10, 11, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)
    recov_ts = int(datetime(2025, 10, 11, 21, 0, tzinfo=timezone.utc).timestamp() * 1000)
    m25_candidates = [
        (clean / "bars_1m" / "asset=crypto" / "exchange=binance" / "market=perp" / f"symbol={sym}USDT" / "year=2025.parquet", 1.0),
        (clean / "bars_1m" / "asset=crypto" / "exchange=binance" / "market=perp" / f"symbol=1000{sym}USDT" / "year=2025.parquet", 1000.0),
        (clean / "bars_1m" / "asset=crypto" / "year=2025" / "month=10" / f"{sym}USDT_perp.parquet", 1.0),
        (clean / "bars_1m" / "asset=crypto" / "exchange=binance" / "market=spot" / f"symbol={sym}USDT" / "year=2025.parquet", 1.0),
    ]
    for m25, mult_c in m25_candidates:
        if m25.exists():
            try:
                ctbl = pq.read_table(
                    m25,
                    columns=["ts_utc_ms", "open", "low", "close"],
                    filters=[("ts_utc_ms", ">=", pre_ts), ("ts_utc_ms", "<=", recov_ts)],
                )
                if ctbl.num_rows >= 10:
                    ts_l = ctbl.column("ts_utc_ms").to_pylist()
                    o_l = [float(x or 0.0) / mult_c for x in ctbl.column("open").to_pylist()]
                    l_l = [float(x or 0.0) / mult_c for x in ctbl.column("low").to_pylist()]
                    c_l = [float(x or 0.0) / mult_c for x in ctbl.column("close").to_pylist()]
                    pre_px = o_l[0]
                    climax_lows = [l_l[i] for i in range(len(ts_l)) if ts_l[i] <= trough_end_ts and l_l[i] > 0]
                    low_px = min(climax_lows) if climax_lows else min(x for x in l_l if x > 0)
                    end_px = c_l[-1]
                    if pre_px > 0 and low_px > 0:
                        prof["crash_1011_pre_px"] = pre_px
                        prof["crash_1011_low_px"] = low_px
                        prof["crash_1011_max_dd_pct"] = round((low_px - pre_px) / pre_px * 100.0, 2)
                        if pre_px > low_px:
                            prof["crash_1011_rebound_pct"] = round((end_px - low_px) / (pre_px - low_px) * 100.0, 1)
                    break
            except Exception:
                pass

    ev_root = s.cold_root / "events" / "crash_20251011_36h"
    l2_tags: list[str] = []
    if (ev_root / "trades" / "exchange=binance" / "market=perp" / f"{sym}USDT.parquet").exists() or (
        ev_root / "trades" / "exchange=binance" / "market=perp" / f"1000{sym}USDT.parquet"
    ).exists():
        l2_tags.append("Binance逐笔+深度")
    if any((ev_root / "bybit_l2_ob200" / "linear").glob(f"*{sym}USDT*2025-10-10*")):
        l2_tags.append("Bybit-200档L2")
    if any((ev_root / "okx_l2_400lv" / "swap").glob(f"*{sym}-USDT-SWAP*2025-10-10*")):
        l2_tags.append("OKX-400档L2")
    if (ev_root / "gate_l2_orderbooks" / "futures_usdt" / f"{sym}_USDT").exists():
        l2_tags.append("Gate-逐笔L2")
    prof["crash_l2_venues"] = l2_tags

    with _CACHE_LOCK:
        _LAKE_PROFILE_CACHE[sym] = (now, prof)
        _LAKE_PROFILE_CACHE.move_to_end(sym)
        while len(_LAKE_PROFILE_CACHE) > 256:
            _LAKE_PROFILE_CACHE.popitem(last=False)
    return prof


def _merge_live_and_lake(sym: str, all_perp: dict, all_spot: dict) -> dict[str, Any]:
    prof = dict(_compute_lake_profile(sym))
    raw_p_map = all_perp.get(sym, {})
    raw_s_map = all_spot.get(sym, {})
    venue_has_oi = {v["id"]: v["hasOi"] for v in VENUE_META}
    perp_oi_ids = tuple(v["id"] for v in VENUE_META if v["hasOi"])
    p_map, _ = filter_consistent_perp_venues(raw_p_map, perp_oi_ids)
    ref_p = _dominant_quote_px(p_map) if p_map else 0.0
    s_map, _ = filter_consistent_spot_venues(raw_s_map, ref_perp_px=ref_p)

    # Live VWAP mid, total vol, total OI, OI top-3 concentration, best executable spread, basis
    vwap_num, vwap_den = 0.0, 0.0
    tot_vol, tot_oi = 0.0, 0.0
    min_ask, min_ask_v = float("inf"), ""
    max_bid, max_bid_v = -1.0, ""
    min_f, max_f = float("inf"), float("-inf")
    oi_breakdown: list[dict[str, Any]] = []
    chg_vals: list[float] = []

    venue_name_map = {v["id"]: v["name"] for v in VENUE_META}
    venue_fee_map = {v["id"]: v["feeBps"] for v in VENUE_META}

    for vid, q in p_map.items():
        px = _f(q.get("last"))
        vol = _f(q.get("vol24hU"))
        oi = _f(q.get("oiU"))
        if px <= 0:
            continue
        if venue_has_oi.get(vid, False):
            tot_vol += vol
            tot_oi += oi
            vwap_num += px * max(vol, 1.0)
            vwap_den += max(vol, 1.0)
            chg_vals.append(_f(q.get("chgPct")))
            is_exec_ok = (str(q.get("quoteQuality") or "ok") == "ok") and bool(q.get("hasRealBbo", False))
            if is_exec_ok and q.get("ask", 0) > 0 and q["ask"] < min_ask:
                min_ask, min_ask_v = q["ask"], vid
            if is_exec_ok and q.get("bid", 0) > 0 and q["bid"] > max_bid:
                max_bid, max_bid_v = q["bid"], vid
            f8_raw = q.get("funding8hPct")
            if f8_raw is not None:
                try:
                    fp = float(f8_raw)
                    if math.isfinite(fp):
                        min_f = min(min_f, fp)
                        max_f = max(max_f, fp)
                except Exception:
                    pass
            if oi > 0:
                oi_breakdown.append({"venue": venue_name_map.get(vid, vid), "id": vid, "oiU": oi, "vol24hU": vol})

    # Fallback to spot if coin is spot-only
    if vwap_den == 0:
        for vid, q in s_map.items():
            px = _f(q.get("last"))
            vol = _f(q.get("vol24hU"))
            if px > 0:
                tot_vol += vol
                vwap_num += px * max(vol, 1.0)
                vwap_den += max(vol, 1.0)
                chg_vals.append(_f(q.get("chgPct")))
                is_exec_ok = (str(q.get("quoteQuality") or "ok") == "ok") and bool(q.get("hasRealBbo", False))
                if is_exec_ok and q.get("ask", 0) > 0 and q["ask"] < min_ask:
                    min_ask, min_ask_v = q["ask"], vid
                if is_exec_ok and q.get("bid", 0) > 0 and q["bid"] > max_bid:
                    max_bid, max_bid_v = q["bid"], vid

    fair_px = (vwap_num / vwap_den) if vwap_den > 0 else 0.0
    dec = 5 if sym in STABLECOIN_META else _infer_decimals(fair_px)
    oi_breakdown.sort(key=lambda x: x["oiU"], reverse=True)
    for item in oi_breakdown:
        item["sharePct"] = round(item["oiU"] / tot_oi * 100.0, 1) if tot_oi > 0 else 0.0

    raw_bps, net_bps, net_profit_exec_u, net_profit_10k_u, exec_dep_u = 0.0, 0.0, 0.0, 0.0, 0.0
    if min_ask_v and max_bid_v and min_ask < float("inf") and min_ask > 0:
        raw_bps = round((max_bid - min_ask) / min_ask * 10000.0, 2)
        if sym in STABLECOIN_META:
            s_fee = STABLE_FEE_BPS.get(min_ask_v, 2.0) + STABLE_FEE_BPS.get(max_bid_v, 2.0)
            net_bps = round(raw_bps - s_fee, 2)
            ask_d = _f((s_map.get(min_ask_v) or {}).get("askDepthU"), 20_000.0)
            bid_d = _f((s_map.get(max_bid_v) or {}).get("bidDepthU"), 20_000.0)
            exec_dep_u = round(min(ask_d, bid_d, 50_000.0), 0)
            net_profit_exec_u = round(exec_dep_u * (net_bps / 10000.0) - 1.0, 2)
            net_profit_10k_u = round(10_000.0 * (net_bps / 10000.0) - 1.0, 2)
        else:
            ask_d = _f((p_map.get(min_ask_v) or s_map.get(min_ask_v) or {}).get("askDepthU"), 10_000.0)
            bid_d = _f((p_map.get(max_bid_v) or s_map.get(max_bid_v) or {}).get("bidDepthU"), 10_000.0)
            rt = compute_perp_roundtrip_net(min_ask_v, max_bid_v, min_ask, max_bid, min(ask_d, bid_d), sym in MAJORS)
            net_bps = rt["net_bps"]
            exec_dep_u = rt["exec_depth_u"]
            net_profit_exec_u = rt["net_profit_exec_u"]
            net_profit_10k_u = rt["net_profit_10k_u"]

    # Same-venue Perp-Spot basis (prefer Binance -> OKX -> Bybit -> Gate)
    basis_bps = None
    basis_venue = ""
    for bvid in ("binance", "okx", "bybit", "gate", "bitget", "mexc"):
        if bvid in p_map and bvid in s_map and s_map[bvid].get("last", 0) > 0:
            basis_bps = round((p_map[bvid]["last"] - s_map[bvid]["last"]) / s_map[bvid]["last"] * 10000.0, 2)
            basis_venue = venue_name_map.get(bvid, bvid)
            break

    # Dynamic ATH drawdown & 52W position using live fair_px!
    ath_px = _f(prof.get("ath_price"))
    if fair_px > ath_px and fair_px > 0:
        ath_px = fair_px
        prof["ath_price"] = ath_px
    ath_dd_pct = round((fair_px - ath_px) / ath_px * 100.0, 2) if (fair_px > 0 and ath_px > 0) else None

    h52 = max(_f(prof.get("high_52w")), fair_px)
    l52 = _f(prof.get("low_52w"))
    if l52 > 0 and fair_px > 0:
        l52 = min(l52, fair_px)
    pos_52w = round((fair_px - l52) / (h52 - l52) * 100.0, 1) if (h52 > l52 > 0 and fair_px > 0) else None

    # Same-venue RVOL (primary_1d_venue live 24h vol / its 30D avg daily vol)
    rvol = None
    p_venue = prof.get("primary_1d_venue") or "binance"
    avg30 = _f(prof.get("avg_vol_30d_u"))
    same_v_vol = _f((p_map.get(p_venue) or s_map.get(p_venue) or {}).get("vol24hU"))
    if avg30 > 0 and same_v_vol > 0:
        rvol = round(same_v_vol / avg30, 2)

    f_spread = round(max_f - min_f, 4) if (min_f < float("inf") and max_f > float("-inf")) else 0.0

    prof.update(
        {
            "dec": dec,
            "fair_price": fair_px,
            "chg_24h_pct": round(sum(chg_vals) / len(chg_vals), 2) if chg_vals else 0.0,
            "total_vol_24h_u": tot_vol,
            "total_oi_u": tot_oi,
            "vol_oi_turnover": round(tot_vol / tot_oi, 2) if tot_oi > 0 else None,
            "best_buy_venue": venue_name_map.get(min_ask_v, min_ask_v),
            "best_buy_ask": min_ask if min_ask < float("inf") else 0.0,
            "best_sell_venue": venue_name_map.get(max_bid_v, max_bid_v),
            "best_sell_bid": max_bid if max_bid > 0 else 0.0,
            "exec_spread_bps": raw_bps,
            "net_spread_bps": net_bps,
            "exec_depth_u": exec_dep_u,
            "net_profit_exec_u": net_profit_exec_u,
            "net_profit_10k_u": net_profit_10k_u,
            "basis_bps": basis_bps,
            "basis_venue": basis_venue,
            "funding_spread_8h_pct": f_spread,
            "funding_arb_apy_pct": round(f_spread * 3.0 * 365.0, 1),
            "ath_drawdown_pct": ath_dd_pct,
            "pos_52w_pct": pos_52w,
            "rvol_ratio": rvol,
            "oi_breakdown": oi_breakdown[:6],
            "live_perp_quotes": p_map,
            "live_spot_quotes": s_map,
        }
    )
    return prof


def get_watchlist_and_dossier(syms: list[str] | None = None, focus_sym: str = "") -> dict[str, Any]:
    ensure_radar_bg_started()
    if _FULL_STATE["ts_utc_ms"] == 0:
        _ensure_radar_initialized()

    wl = syms if syms is not None else get_watchlist()
    clean_wl = []
    for x in wl:
        xc = _norm_watchlist_sym(str(x))
        if xc and xc not in clean_wl:
            clean_wl.append(xc)
            _add_on_demand_oi_sym(xc)

    focus = _norm_watchlist_sym(focus_sym)
    if not focus and clean_wl:
        focus = clean_wl[0]
    if focus:
        _add_on_demand_oi_sym(focus)

    targets = list(clean_wl)
    if focus and focus not in targets:
        targets.insert(0, focus)

    with _CACHE_LOCK:
        ts_ms = _FULL_STATE["ts_utc_ms"]
        all_perp = _FULL_STATE["perp"]
        all_spot = _FULL_STATE["spot"]

    rows: list[dict[str, Any]] = []
    focus_dossier: dict[str, Any] | None = None
    for sym in targets[:35]:
        merged = _merge_live_and_lake(sym, all_perp, all_spot)
        if sym == focus:
            focus_dossier = merged
        else:
            # Strip heavy sparkline & full quote maps from non-focused summary rows to keep response tiny
            slim = {k: v for k, v in merged.items() if k not in ("sparkline_30d", "live_perp_quotes", "live_spot_quotes")}
            rows.append(slim)
        if sym == focus and sym in clean_wl:
            slim = {k: v for k, v in merged.items() if k not in ("sparkline_30d", "live_perp_quotes", "live_spot_quotes")}
            rows.insert(0 if clean_wl[0] == sym else len(rows), slim)

    # Preserve exact clean_wl order for Watchlist rows and attach aliases for local t3-search
    static_rev_aliases_wl: dict[str, set[str]] = {}
    for src_a, dst_c in CANONICAL_SYMBOL_ALIASES.items():
        static_rev_aliases_wl.setdefault(dst_c, set()).add(src_a)
    with _CACHE_LOCK:
        live_canon_al = dict(_FULL_STATE.get("canon_aliases") or {})
    for r in rows:
        rs = r.get("sym") or ""
        als = sorted((static_rev_aliases_wl.get(rs) or set()) | {str(a).upper() for a in (live_canon_al.get(rs) or []) if a})
        if als:
            r["aliases"] = als
    if focus_dossier is not None:
        fs = focus_dossier.get("sym") or ""
        fals = sorted((static_rev_aliases_wl.get(fs) or set()) | {str(a).upper() for a in (live_canon_al.get(fs) or []) if a})
        if fals:
            focus_dossier["aliases"] = fals
    row_map = {r["sym"]: r for r in rows}
    ordered_rows = [row_map[s_k] for s_k in clean_wl if s_k in row_map]

    return {
        "ts_utc_ms": ts_ms,
        "watchlist": clean_wl,
        "focus_sym": focus,
        "rows": ordered_rows,
        "focus": focus_dossier,
    }
