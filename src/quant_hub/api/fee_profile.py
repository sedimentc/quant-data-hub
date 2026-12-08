"""User-configurable VIP Fee Schedule & Execution Cost Engine for Cross-Exchange Radar.

Persists per-venue Maker/Taker fees (in bps, negative allowed for VIP Maker rebates),
target trade notional (default 100,000 USDT), and execution mode ("mt" | "taker" | "maker")
atomically to `<hot_root>/meta/radar_fee_profile.json`.

Shared by both the radar API (`/v1/live/fee-profile`, `/v1/live/radar`, `/v1/live/orderbook-check`)
and the Feishu alert engine (`alert_engine.py`) so UI and alerts always use the exact same cost basis.
"""

from __future__ import annotations

import copy
import json
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

from quant_hub.config import get_settings

PRIMARY_VENUES: tuple[str, ...] = (
    "binance",
    "okx",
    "bitget",
    "mexc",
    "bybit",
    "hyperliquid",
    "aster",
)

EXTENDED_VENUES: tuple[str, ...] = (
    "gate",
    "kucoin",
    "bingx",
    "htx",
    "coinbase",
    "deribit",
    "dydx",
    "uniswap",
    "pancake",
    "solana",
)

ALL_PROFILE_VENUES: tuple[str, ...] = PRIMARY_VENUES + EXTENDED_VENUES

VALID_EXEC_MODES = {"mt", "taker", "maker"}

DEFAULT_VENUE_FEES: dict[str, dict[str, Any]] = {
    # 7 Primary Venues (enabled by default)
    "binance":     {"perp_maker": 1.8, "perp_taker": 4.0, "spot_maker": 7.5, "spot_taker": 10.0, "enabled": True},
    "okx":         {"perp_maker": 2.0, "perp_taker": 5.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": True},
    "bitget":      {"perp_maker": 2.0, "perp_taker": 6.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": True},
    "mexc":        {"perp_maker": 0.0, "perp_taker": 2.0, "spot_maker": 0.0, "spot_taker": 5.0,  "enabled": True},
    "bybit":       {"perp_maker": 2.0, "perp_taker": 5.5, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": True},
    "hyperliquid": {"perp_maker": 1.0, "perp_taker": 3.5, "spot_maker": 1.0, "spot_taker": 3.5,  "enabled": True},
    "aster":       {"perp_maker": 1.0, "perp_taker": 3.5, "spot_maker": 1.0, "spot_taker": 3.5,  "enabled": True},
    # Extended Venues (optional, off by default for primary arb path)
    "gate":        {"perp_maker": 1.5, "perp_taker": 5.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": False},
    "kucoin":      {"perp_maker": 2.0, "perp_taker": 6.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": False},
    "bingx":       {"perp_maker": 2.0, "perp_taker": 5.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": False},
    "htx":         {"perp_maker": 2.0, "perp_taker": 5.0, "spot_maker": 8.0, "spot_taker": 10.0, "enabled": False},
    "coinbase":    {"perp_maker": 2.5, "perp_taker": 6.0, "spot_maker": 4.0, "spot_taker": 6.0,  "enabled": False},
    "deribit":     {"perp_maker": 0.0, "perp_taker": 5.0, "spot_maker": 0.0, "spot_taker": 5.0,  "enabled": False},
    "dydx":        {"perp_maker": 1.0, "perp_taker": 5.0, "spot_maker": 1.0, "spot_taker": 5.0,  "enabled": False},
    "uniswap":     {"perp_maker": 5.0, "perp_taker": 5.0, "spot_maker": 5.0, "spot_taker": 5.0,  "enabled": False},
    "pancake":     {"perp_maker": 5.0, "perp_taker": 5.0, "spot_maker": 5.0, "spot_taker": 5.0,  "enabled": False},
    "solana":      {"perp_maker": 4.0, "perp_taker": 4.0, "spot_maker": 4.0, "spot_taker": 4.0,  "enabled": False},
}

DEFAULT_FEE_PROFILE: dict[str, Any] = {
    "notional_u": 100_000.0,
    "exec_mode": "mt",  # "mt" (Thin Maker + Thick Taker) | "taker" (4-leg Taker) | "maker" (4-leg Maker)
    "venues": copy.deepcopy(DEFAULT_VENUE_FEES),
    "updated_at_ms": 0,
}

_LOCK = threading.Lock()
_CACHED_PROFILE: dict[str, Any] | None = None
_CACHED_MTIME: float = -1.0


def _profile_path() -> Path:
    return get_settings().hot_root / "meta" / "radar_fee_profile.json"


def _write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def _clamp_fee(val: Any, default: float) -> float:
    try:
        v = float(val)
        if not math.isfinite(v):
            return default
        return round(max(-10.0, min(50.0, v)), 4)
    except Exception:
        return default


def _normalize_profile(raw: dict[str, Any] | None) -> dict[str, Any]:
    out = copy.deepcopy(DEFAULT_FEE_PROFILE)
    if not isinstance(raw, dict):
        return out
    try:
        nu = float(raw.get("notional_u", out["notional_u"]))
        if math.isfinite(nu):
            out["notional_u"] = round(max(1_000.0, min(5_000_000.0, nu)), 2)
    except Exception:
        pass
    em = str(raw.get("exec_mode") or out["exec_mode"]).strip().lower()
    if em in VALID_EXEC_MODES:
        out["exec_mode"] = em
    raw_venues = raw.get("venues")
    if isinstance(raw_venues, dict):
        for vid, defaults in DEFAULT_VENUE_FEES.items():
            rv = raw_venues.get(vid)
            if not isinstance(rv, dict):
                continue
            out["venues"][vid] = {
                "perp_maker": _clamp_fee(rv.get("perp_maker"), defaults["perp_maker"]),
                "perp_taker": _clamp_fee(rv.get("perp_taker"), defaults["perp_taker"]),
                "spot_maker": _clamp_fee(rv.get("spot_maker"), defaults["spot_maker"]),
                "spot_taker": _clamp_fee(rv.get("spot_taker"), defaults["spot_taker"]),
                "enabled": bool(rv.get("enabled", defaults["enabled"])),
            }
    try:
        ts = int(raw.get("updated_at_ms") or 0)
        out["updated_at_ms"] = max(0, ts)
    except Exception:
        out["updated_at_ms"] = 0
    return out


def load_fee_profile() -> dict[str, Any]:
    """Load persisted VIP fee profile with mtime-validated in-memory caching."""
    global _CACHED_PROFILE, _CACHED_MTIME
    p = _profile_path()
    with _LOCK:
        try:
            if p.exists():
                mt = p.stat().st_mtime
                if _CACHED_PROFILE is not None and mt == _CACHED_MTIME:
                    return copy.deepcopy(_CACHED_PROFILE)
                data = json.loads(p.read_text(encoding="utf-8"))
                norm = _normalize_profile(data)
                _CACHED_PROFILE = norm
                _CACHED_MTIME = mt
                return copy.deepcopy(norm)
        except Exception:
            pass
        if _CACHED_PROFILE is not None and _CACHED_MTIME == -1.0:
            return copy.deepcopy(_CACHED_PROFILE)
        norm = copy.deepcopy(DEFAULT_FEE_PROFILE)
        _CACHED_PROFILE = norm
        _CACHED_MTIME = -1.0
        return copy.deepcopy(norm)


def save_fee_profile(payload: dict[str, Any]) -> dict[str, Any]:
    """Validate and atomically persist user VIP fee schedule + target notional."""
    global _CACHED_PROFILE, _CACHED_MTIME
    if not isinstance(payload, dict):
        raise ValueError("Invalid fee profile payload")

    cur = load_fee_profile()

    if "notional_u" in payload and payload["notional_u"] is not None:
        try:
            nu = float(payload["notional_u"])
        except Exception as exc:
            raise ValueError("notional_u must be a number") from exc
        if not math.isfinite(nu) or nu < 1_000.0 or nu > 5_000_000.0:
            raise ValueError("notional_u must be between 1,000 and 5,000,000 USD")
        cur["notional_u"] = round(nu, 2)

    if "exec_mode" in payload and payload["exec_mode"] is not None:
        em = str(payload["exec_mode"]).strip().lower()
        if em not in VALID_EXEC_MODES:
            raise ValueError(f"exec_mode must be one of {sorted(VALID_EXEC_MODES)}")
        cur["exec_mode"] = em

    if isinstance(payload.get("venues"), dict):
        for vid, rv in payload["venues"].items():
            vid_l = str(vid or "").strip().lower()
            if vid_l not in DEFAULT_VENUE_FEES or not isinstance(rv, dict):
                continue
            target = dict(cur["venues"].get(vid_l) or DEFAULT_VENUE_FEES[vid_l])
            for field in ("perp_maker", "perp_taker", "spot_maker", "spot_taker"):
                if field in rv and rv[field] is not None:
                    try:
                        fv = float(rv[field])
                    except Exception as exc:
                        raise ValueError(f"{vid_l}.{field} must be numeric") from exc
                    if not math.isfinite(fv) or fv < -10.0 or fv > 50.0:
                        raise ValueError(f"{vid_l}.{field} must be between -10 and 50 bps")
                    target[field] = round(fv, 4)
            if "enabled" in rv and rv["enabled"] is not None:
                target["enabled"] = bool(rv["enabled"])
            cur["venues"][vid_l] = target

    cur["updated_at_ms"] = int(time.time() * 1000)
    p = _profile_path()
    with _LOCK:
        _write_json_atomic(p, cur)
        _CACHED_PROFILE = copy.deepcopy(cur)
        try:
            _CACHED_MTIME = p.stat().st_mtime
        except Exception:
            _CACHED_MTIME = time.time()
    return cur


def get_venue_fees(vid: str, profile: dict[str, Any] | None = None) -> dict[str, Any]:
    prof = profile if isinstance(profile, dict) else load_fee_profile()
    venues = prof.get("venues") or {}
    v = venues.get(vid) or DEFAULT_VENUE_FEES.get(vid) or {
        "perp_maker": 2.0,
        "perp_taker": 5.0,
        "spot_maker": 8.0,
        "spot_taker": 10.0,
        "enabled": False,
    }
    return v


def compute_perp_rt_fee_bps(
    buy_vid: str,
    sell_vid: str,
    exec_mode: str | None = None,
    buy_vol_u: float = 0.0,
    sell_vol_u: float = 0.0,
    profile: dict[str, Any] | None = None,
) -> dict[str, float]:
    """Compute 4-leg perp round-trip fee bps under selected execution mode."""
    prof = profile if isinstance(profile, dict) else load_fee_profile()
    mode = (exec_mode or prof.get("exec_mode") or "mt").lower()
    bf = get_venue_fees(buy_vid, prof)
    sf = get_venue_fees(sell_vid, prof)

    taker_4 = 2.0 * (float(bf["perp_taker"]) + float(sf["perp_taker"]))
    maker_4 = 2.0 * (float(bf["perp_maker"]) + float(sf["perp_maker"]))

    # M+T: thinner venue quotes Maker, thicker venue hedges Taker (both entry & exit)
    if buy_vol_u > 0 and sell_vol_u > 0 and buy_vol_u < sell_vol_u:
        mt_4 = 2.0 * (float(bf["perp_maker"]) + float(sf["perp_taker"]))
        maker_side = "buy"
    elif buy_vol_u > 0 and sell_vol_u > 0 and sell_vol_u < buy_vol_u:
        mt_4 = 2.0 * (float(bf["perp_taker"]) + float(sf["perp_maker"]))
        maker_side = "sell"
    else:
        opt_a = 2.0 * (float(bf["perp_maker"]) + float(sf["perp_taker"]))
        opt_b = 2.0 * (float(bf["perp_taker"]) + float(sf["perp_maker"]))
        if opt_a <= opt_b:
            mt_4, maker_side = opt_a, "buy"
        else:
            mt_4, maker_side = opt_b, "sell"

    selected = taker_4 if mode == "taker" else (maker_4 if mode == "maker" else mt_4)
    return {
        "selected_bps": round(selected, 3),
        "taker_bps": round(taker_4, 3),
        "mt_bps": round(mt_4, 3),
        "maker_bps": round(maker_4, 3),
        "maker_side": 0.0 if maker_side == "buy" else 1.0,
    }


def compute_spot_transfer_fee_bps(
    buy_vid: str,
    sell_vid: str,
    exec_mode: str | None = None,
    buy_vol_u: float = 0.0,
    sell_vol_u: float = 0.0,
    profile: dict[str, Any] | None = None,
) -> float:
    """Compute 2-leg single-trip spot arbitrage trading fee bps (excludes chain withdrawal fee)."""
    prof = profile if isinstance(profile, dict) else load_fee_profile()
    mode = (exec_mode or prof.get("exec_mode") or "mt").lower()
    bf = get_venue_fees(buy_vid, prof)
    sf = get_venue_fees(sell_vid, prof)
    if mode == "taker":
        return round(float(bf["spot_taker"]) + float(sf["spot_taker"]), 3)
    if mode == "maker":
        return round(float(bf["spot_maker"]) + float(sf["spot_maker"]), 3)
    if buy_vol_u > 0 and sell_vol_u > 0 and buy_vol_u < sell_vol_u:
        return round(float(bf["spot_maker"]) + float(sf["spot_taker"]), 3)
    if buy_vol_u > 0 and sell_vol_u > 0 and sell_vol_u < buy_vol_u:
        return round(float(bf["spot_taker"]) + float(sf["spot_maker"]), 3)
    return round(min(float(bf["spot_maker"]) + float(sf["spot_taker"]), float(bf["spot_taker"]) + float(sf["spot_maker"])), 3)


def compute_basis_rt_fee_bps(
    vid: str,
    exec_mode: str | None = None,
    profile: dict[str, Any] | None = None,
) -> dict[str, float]:
    """Compute 4-leg same-venue Cash-and-Carry (Spot + Perp) round-trip fee bps."""
    prof = profile if isinstance(profile, dict) else load_fee_profile()
    mode = (exec_mode or prof.get("exec_mode") or "mt").lower()
    vf = get_venue_fees(vid, prof)
    taker_4 = 2.0 * (float(vf["spot_taker"]) + float(vf["perp_taker"]))
    maker_4 = 2.0 * (float(vf["spot_maker"]) + float(vf["perp_maker"]))
    # Institutional Cash-and-Carry M+T: passive Maker on Spot + instant Taker hedge on Perp (or cheaper combo)
    mt_4 = 2.0 * min(
        float(vf["spot_maker"]) + float(vf["perp_taker"]),
        float(vf["spot_taker"]) + float(vf["perp_maker"]),
    )
    selected = taker_4 if mode == "taker" else (maker_4 if mode == "maker" else mt_4)
    return {
        "selected_bps": round(selected, 3),
        "taker_bps": round(taker_4, 3),
        "mt_bps": round(mt_4, 3),
        "maker_bps": round(maker_4, 3),
    }
