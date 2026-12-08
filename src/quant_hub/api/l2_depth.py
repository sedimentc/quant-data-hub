"""On-Demand & Top-Candidate L2 Orderbook Depth Penetration (VWAP Slippage) Engine.

Designed for large-ticket arbitrage (default 100,000 USDT) across the 7 primary venues:
  Binance, OKX, Bitget, MEXC, Bybit (Perp + Spot), Hyperliquid, Aster (Perp).

Memory & rate-limit safety (ECS 550MB cgroup):
  - Strictly bounded LRU+TTL cache (max 60 entries, 15s TTL).
  - Single-flight deduplication per (sym, cat) key so concurrent requests share one fetch.
  - Only queries exchanges where the coin is actually listed in `_FULL_STATE`.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from quant_hub.api.fee_profile import (
    PRIMARY_VENUES,
    compute_basis_rt_fee_bps,
    compute_perp_rt_fee_bps,
    compute_spot_transfer_fee_bps,
    load_fee_profile,
)
from quant_hub.config import get_settings

logger = logging.getLogger("l2_depth")

_L2_CACHE_LOCK = threading.Lock()
_L2_CACHE: OrderedDict[tuple[str, str], tuple[float, dict[str, Any]]] = OrderedDict()
_L2_INFLIGHT: dict[tuple[str, str], threading.Event] = {}
_L2_MAX_ENTRIES = 60
_L2_TTL_SEC = 15.0

L2_SUPPORTED_PERP_VENUES = ("binance", "okx", "bybit", "bitget", "mexc", "hyperliquid", "aster")
L2_SUPPORTED_SPOT_VENUES = ("binance", "okx", "bybit", "bitget", "mexc")


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def compute_l2_vwap(
    levels: list[tuple[float, float]],
    target_notional_u: float,
    *,
    mult: float = 1.0,
    fx_rate: float = 1.0,
    is_ask: bool = True,
) -> dict[str, Any]:
    """Walk orderbook levels to compute real VWAP execution price & slippage for target_notional_u.

    `levels` must contain `(raw_price, raw_base_qty)` pairs where `raw_base_qty` is already in
    base contract/token units (multiplied by OKX ctVal or MEXC contractSize before calling).
    """
    m = mult if mult > 0 else 1.0
    fx = fx_rate if (fx_rate and 0.8 <= fx_rate <= 1.2) else 1.0
    target_u = max(100.0, float(target_notional_u or 100_000.0))

    cleaned: list[tuple[float, float]] = []
    for raw_px, raw_qty in levels or []:
        p = _f(raw_px)
        q = _f(raw_qty)
        if p > 0 and q > 0:
            # Canonical unit price in USDT, canonical unit quantity
            px_u = (p / m) * fx
            qty_c = q * m
            cleaned.append((px_u, qty_c))

    if not cleaned:
        return {
            "bestPx": 0.0,
            "vwapPx": 0.0,
            "filledU": 0.0,
            "fillPct": 0.0,
            "fullFill": False,
            "impactBps": None,
            "depth50bpsU": 0.0,
            "depth100bpsU": 0.0,
            "totalBookU": 0.0,
            "levelsUsed": 0,
            "bookLevels": 0,
        }

    # Ensure strictly sorted: asks ascending, bids descending
    cleaned.sort(key=lambda x: x[0], reverse=(not is_ask))
    best_px = cleaned[0][0]
    band_50 = best_px * (1.005 if is_ask else 0.995)
    band_100 = best_px * (1.010 if is_ask else 0.990)

    filled_u = 0.0
    filled_qty = 0.0
    levels_used = 0
    total_book_u = 0.0
    depth_50_u = 0.0
    depth_100_u = 0.0

    for px_u, qty_c in cleaned:
        lvl_u = px_u * qty_c
        total_book_u += lvl_u
        if (is_ask and px_u <= band_50) or (not is_ask and px_u >= band_50):
            depth_50_u += lvl_u
        if (is_ask and px_u <= band_100) or (not is_ask and px_u >= band_100):
            depth_100_u += lvl_u

        if filled_u < target_u:
            levels_used += 1
            rem_u = target_u - filled_u
            if lvl_u >= rem_u:
                filled_u += rem_u
                filled_qty += rem_u / px_u
            else:
                filled_u += lvl_u
                filled_qty += qty_c

    vwap_px = (filled_u / filled_qty) if filled_qty > 0 else 0.0
    if best_px > 0 and vwap_px > 0:
        raw_imp = ((vwap_px - best_px) / best_px * 10_000.0) if is_ask else ((best_px - vwap_px) / best_px * 10_000.0)
        impact_bps = round(max(0.0, raw_imp), 2)
    else:
        impact_bps = None

    fill_pct = min(100.0, round(filled_u / target_u * 100.0, 1)) if target_u > 0 else 0.0
    return {
        "bestPx": best_px,
        "vwapPx": vwap_px,
        "filledU": round(filled_u, 2),
        "fillPct": fill_pct,
        "fullFill": filled_u >= target_u * 0.999,
        "impactBps": impact_bps,
        "depth50bpsU": round(depth_50_u, 2),
        "depth100bpsU": round(depth_100_u, 2),
        "totalBookU": round(total_book_u, 2),
        "levelsUsed": levels_used,
        "bookLevels": len(cleaned),
    }


def _fetch_raw_book(
    vid: str,
    code: str,
    market: str,
    proxy_url: str | None,
    ct_val: float = 1.0,
    mexc_csize: float = 1.0,
) -> tuple[list[tuple[float, float]], list[tuple[float, float]], float, str]:
    """Fetch public L2 orderbook (top 50 levels) for a single (venue, code, market).

    Returns `(bids, asks, mult, error_str)`.
    """
    from quant_hub.api.live_radar import _STATIC_MULT_CACHE, _make_client, _split_symbol_mult

    if not code:
        return [], [], 1.0, "missing_code"

    mult = 1.0
    try:
        if market == "perp":
            if vid in ("binance", "bybit", "bitget", "aster") and code.endswith("USDT"):
                _, mult = _split_symbol_mult(code[:-4])
            elif vid == "okx" and code.endswith("-USDT-SWAP"):
                _, mult = _split_symbol_mult(code[:-10])
            elif vid == "mexc" and code.endswith("_USDT"):
                _, mult = _split_symbol_mult(code[:-5])
            elif vid == "hyperliquid":
                raw_coin = code[:-5] if code.endswith("-USDC") else code
                _, mult = _split_symbol_mult(raw_coin)
    except Exception:
        mult = 1.0

    try:
        with _make_client(proxy_url, timeout=3.8) as c:
            if vid == "binance":
                url = (
                    f"https://fapi.binance.com/fapi/v1/depth?symbol={code}&limit=50"
                    if market == "perp"
                    else f"https://api.binance.com/api/v3/depth?symbol={code}&limit=50"
                )
                r = c.get(url)
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                bids = [(_f(x[0]), _f(x[1])) for x in (j.get("bids") or []) if len(x) >= 2]
                asks = [(_f(x[0]), _f(x[1])) for x in (j.get("asks") or []) if len(x) >= 2]
                return bids, asks, mult, ""

            if vid == "okx":
                r = c.get(f"https://www.okx.com/api/v5/market/books?instId={code}&sz=50")
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                arr = j.get("data") or []
                if not arr:
                    return [], [], mult, "empty_book"
                row = arr[0] or {}
                sz_mul = ct_val if (market == "perp" and ct_val > 0) else 1.0
                bids = [(_f(x[0]), _f(x[1]) * sz_mul) for x in (row.get("bids") or []) if len(x) >= 2]
                asks = [(_f(x[0]), _f(x[1]) * sz_mul) for x in (row.get("asks") or []) if len(x) >= 2]
                return bids, asks, mult, ""

            if vid == "bybit":
                cat = "linear" if market == "perp" else "spot"
                r = c.get(f"https://api.bybit.com/v5/market/orderbook?category={cat}&symbol={code}&limit=50")
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                res = j.get("result") or {}
                bids = [(_f(x[0]), _f(x[1])) for x in (res.get("b") or []) if len(x) >= 2]
                asks = [(_f(x[0]), _f(x[1])) for x in (res.get("a") or []) if len(x) >= 2]
                return bids, asks, mult, ""

            if vid == "bitget":
                if market == "perp":
                    url = f"https://api.bitget.com/api/v2/mix/market/merge-depth?productType=USDT-FUTURES&symbol={code}&limit=50"
                else:
                    url = f"https://api.bitget.com/api/v2/spot/market/merge-depth?symbol={code}&limit=50"
                r = c.get(url)
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                data = j.get("data") or {}
                bids = [(_f(x[0]), _f(x[1])) for x in (data.get("bids") or []) if len(x) >= 2]
                asks = [(_f(x[0]), _f(x[1])) for x in (data.get("asks") or []) if len(x) >= 2]
                return bids, asks, mult, ""

            if vid == "mexc":
                if market == "perp":
                    if mexc_csize <= 0:
                        return [], [], mult, "missing_csize"
                    pref_p = str(_STATIC_MULT_CACHE.get("mexc_perp_dom") or ("https://contract.mexc.com" if proxy_url else "https://contract.mexc.fm"))
                    p_doms = [pref_p] + [d for d in ("https://contract.mexc.com", "https://contract.mexc.fm") if d != pref_p]
                    for dom in p_doms:
                        try:
                            r = c.get(f"{dom}/api/v1/contract/depth/{code}?limit=50", timeout=2.2)
                            if r.status_code == 200:
                                _STATIC_MULT_CACHE["mexc_perp_dom"] = dom
                                data = (r.json() or {}).get("data") or {}
                                bids = [(_f(x[0]), _f(x[1]) * mexc_csize) for x in (data.get("bids") or []) if len(x) >= 2]
                                asks = [(_f(x[0]), _f(x[1]) * mexc_csize) for x in (data.get("asks") or []) if len(x) >= 2]
                                return bids, asks, mult, ""
                        except Exception:
                            continue
                    return [], [], mult, "mexc_perp_depth_err"
                else:
                    pref_s = str(_STATIC_MULT_CACHE.get("mexc_spot_dom") or ("https://api.mexc.com" if proxy_url else "https://api.mexc.fm"))
                    s_doms = [pref_s] + [d for d in ("https://api.mexc.com", "https://api.mexc.fm") if d != pref_s]
                    for dom in s_doms:
                        try:
                            r = c.get(f"{dom}/api/v3/depth?symbol={code}&limit=50", timeout=2.2)
                            if r.status_code == 200:
                                _STATIC_MULT_CACHE["mexc_spot_dom"] = dom
                                j = r.json() or {}
                                bids = [(_f(x[0]), _f(x[1])) for x in (j.get("bids") or []) if len(x) >= 2]
                                asks = [(_f(x[0]), _f(x[1])) for x in (j.get("asks") or []) if len(x) >= 2]
                                return bids, asks, mult, ""
                        except Exception:
                            continue
                    return [], [], mult, "mexc_spot_depth_err"

            if vid == "hyperliquid":
                if market != "perp":
                    return [], [], mult, "spot_unsupported"
                coin = code[:-5] if code.endswith("-USDC") else code
                r = c.post("https://api.hyperliquid.xyz/info", json={"type": "l2Book", "coin": coin})
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                lvls = j.get("levels") or []
                if len(lvls) < 2:
                    return [], [], mult, "empty_l2"
                bids = [(_f(x.get("px")), _f(x.get("sz"))) for x in (lvls[0] or []) if isinstance(x, dict)]
                asks = [(_f(x.get("px")), _f(x.get("sz"))) for x in (lvls[1] or []) if isinstance(x, dict)]
                return bids, asks, mult, ""

            if vid == "aster":
                if market != "perp":
                    return [], [], mult, "spot_unsupported"
                r = c.get(f"https://fapi.asterdex.com/fapi/v1/depth?symbol={code}&limit=50")
                if r.status_code != 200:
                    return [], [], mult, f"http_{r.status_code}"
                j = r.json() or {}
                bids = [(_f(x[0]), _f(x[1])) for x in (j.get("bids") or []) if len(x) >= 2]
                asks = [(_f(x[0]), _f(x[1])) for x in (j.get("asks") or []) if len(x) >= 2]
                return bids, asks, mult, ""

    except Exception as exc:
        return [], [], mult, type(exc).__name__

    return [], [], mult, "unsupported_venue"


def _evaluate_raw_books_for_notional(
    raw_entry: dict[str, Any],
    notional_u: float,
    cat: str,
    profile: dict[str, Any],
    exec_mode: str | None = None,
) -> dict[str, Any]:
    """Project cached raw L2 levels onto any target notional_u & fee_profile (zero network I/O)."""
    fx_usdc = float(raw_entry.get("usdc_usdt_rate") or 1.0)
    mode = (exec_mode or profile.get("exec_mode") or "mt").lower()
    target_u = max(1_000.0, min(5_000_000.0, float(notional_u or profile.get("notional_u") or 100_000.0)))

    perp_books = raw_entry.get("perp_raw") or {}
    spot_books = raw_entry.get("spot_raw") or {}
    vol_map = raw_entry.get("vol_map") or {}

    def _eval_side(books: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for vid, b in books.items():
            if b.get("error"):
                out[vid] = {"ok": False, "error": b["error"], "code": b.get("code", "")}
                continue
            fx = fx_usdc if vid == "hyperliquid" else 1.0
            mult = float(b.get("mult") or 1.0)
            buy_res = compute_l2_vwap(b.get("asks") or [], target_u, mult=mult, fx_rate=fx, is_ask=True)
            sell_res = compute_l2_vwap(b.get("bids") or [], target_u, mult=mult, fx_rate=fx, is_ask=False)
            out[vid] = {
                "ok": bool(buy_res["bestPx"] > 0 and sell_res["bestPx"] > 0),
                "code": b.get("code", ""),
                "fxRate": fx,
                "buy": buy_res,
                "sell": sell_res,
                "vol24hU": float(vol_map.get((vid, "perp" if books is perp_books else "spot"), 0.0)),
            }
        return out

    perp_eval = _eval_side(perp_books) if perp_books else {}
    spot_eval = _eval_side(spot_books) if spot_books else {}

    # Layer-2 L2 BBO cluster sanity guard: isolate any live L2 book whose unit/valuation scale deviates >1.55x
    def _isolate_l2_unit_outliers(side_eval: dict[str, Any], ref_px: float = 0.0, ratio_tol: float = 1.55) -> float:
        items: list[tuple[str, float, float]] = []
        for vid, d in side_eval.items():
            if not d.get("ok"):
                continue
            b_px = float((d.get("buy") or {}).get("bestPx") or 0.0)
            s_px = float((d.get("sell") or {}).get("bestPx") or 0.0)
            mid = (b_px + s_px) * 0.5 if (b_px > 0 and s_px > 0) else (b_px or s_px)
            if mid > 0:
                items.append((vid, mid, float(d.get("vol24hU") or 0.0)))
        if not items:
            return 0.0
        if ref_px > 0:
            kept_mids: list[float] = []
            for vid, mid, _ in items:
                if (max(mid, ref_px) / min(mid, ref_px)) > ratio_tol:
                    side_eval[vid] = {"ok": False, "error": "面值/标的已隔离", "code": side_eval[vid].get("code", "")}
                else:
                    kept_mids.append(mid)
            kept_mids.sort()
            return kept_mids[len(kept_mids) // 2] if kept_mids else ref_px
        if len(items) == 1:
            return items[0][1]
        items.sort(key=lambda x: x[1])
        clusters: list[list[tuple[str, float, float]]] = []
        for it in items:
            if not clusters or (it[1] / clusters[-1][0][1]) > ratio_tol:
                clusters.append([it])
            else:
                clusters[-1].append(it)
        if len(clusters) > 1:
            clusters.sort(key=lambda cl: (len(cl), sum(x[2] for x in cl)), reverse=True)
            keep_vids = {x[0] for x in clusters[0]}
            for vid, _, _ in items:
                if vid not in keep_vids:
                    side_eval[vid] = {"ok": False, "error": "面值/标的已隔离", "code": side_eval[vid].get("code", "")}
            mids = sorted(x[1] for x in clusters[0])
            return mids[len(mids) // 2]
        mids = sorted(x[1] for x in items)
        return mids[len(mids) // 2]

    dom_perp_l2_px = _isolate_l2_unit_outliers(perp_eval, ref_px=0.0, ratio_tol=1.55)
    if spot_eval:
        _isolate_l2_unit_outliers(spot_eval, ref_px=dom_perp_l2_px, ratio_tol=1.55)

    best_pair: dict[str, Any] | None = None
    enabled_set = {
        vid for vid, vcfg in (profile.get("venues") or {}).items()
        if isinstance(vcfg, dict) and vcfg.get("enabled", True)
    }

    if cat in ("perp", "spot"):
        eval_map = perp_eval if cat == "perp" else spot_eval
        ok_vids = [vid for vid, d in eval_map.items() if d.get("ok") and (not enabled_set or vid in enabled_set)]
        if len(ok_vids) < 2:
            ok_vids = [vid for vid, d in eval_map.items() if d.get("ok")]

        best_net = -1e9
        for bv in ok_vids:
            for sv in ok_vids:
                if bv == sv:
                    continue
                bd, sd = eval_map[bv], eval_map[sv]
                bvol = bd.get("vol24hU", 0.0)
                svol = sd.get("vol24hU", 0.0)
                if mode == "taker":
                    buy_px = bd["buy"]["vwapPx"]
                    sell_px = sd["sell"]["vwapPx"]
                    buy_imp = bd["buy"]["impactBps"] or 0.0
                    sell_imp = sd["sell"]["impactBps"] or 0.0
                elif mode == "maker":
                    buy_px = bd["buy"]["bestPx"]
                    sell_px = sd["sell"]["bestPx"]
                    buy_imp = 0.0
                    sell_imp = 0.0
                else:  # "mt": thin side Maker (BBO), thick side Taker (VWAP)
                    if bvol > 0 and svol > 0 and bvol < svol:
                        buy_px = bd["buy"]["bestPx"]
                        sell_px = sd["sell"]["vwapPx"]
                        buy_imp = 0.0
                        sell_imp = sd["sell"]["impactBps"] or 0.0
                    else:
                        buy_px = bd["buy"]["vwapPx"]
                        sell_px = sd["sell"]["bestPx"]
                        buy_imp = bd["buy"]["impactBps"] or 0.0
                        sell_imp = 0.0

                if buy_px <= 0 or sell_px <= 0:
                    continue
                gross_bps = (sell_px - buy_px) / buy_px * 10_000.0
                if cat == "perp":
                    fee_info = compute_perp_rt_fee_bps(bv, sv, mode, bvol, svol, profile)
                    fee_bps = fee_info["selected_bps"]
                else:
                    fee_bps = compute_spot_transfer_fee_bps(bv, sv, mode, bvol, svol, profile)
                net_bps = gross_bps - fee_bps
                min_fill_u = min(bd["buy"]["filledU"], sd["sell"]["filledU"])
                full_fill = bool(bd["buy"]["fullFill"] and sd["sell"]["fullFill"])
                if net_bps > best_net:
                    best_net = net_bps
                    best_pair = {
                        "buyVenue": bv,
                        "sellVenue": sv,
                        "buyPx": buy_px,
                        "sellPx": sell_px,
                        "grossBps": round(gross_bps, 2),
                        "feeBps": round(fee_bps, 2),
                        "netBps": round(net_bps, 2),
                        "netProfitU": round(min_fill_u * (net_bps / 10_000.0), 2),
                        "netProfitTargetU": round(target_u * (net_bps / 10_000.0), 2),
                        "buyImpactBps": round(buy_imp, 2),
                        "sellImpactBps": round(sell_imp, 2),
                        "minFillU": round(min_fill_u, 0),
                        "fullFill": full_fill,
                        "minDepth50bpsU": round(min(bd["buy"]["depth50bpsU"], sd["sell"]["depth50bpsU"]), 0),
                    }
    elif cat == "basis":
        best_pos = -1e9
        for vid in L2_SUPPORTED_SPOT_VENUES:
            pd = perp_eval.get(vid)
            sd = spot_eval.get(vid)
            if not (pd and sd and pd.get("ok") and sd.get("ok")):
                continue
            # Positive Cash-and-Carry: Buy Spot Ask + Short Perp Bid
            if mode == "taker":
                sp_px = sd["buy"]["vwapPx"]
                pp_px = pd["sell"]["vwapPx"]
            elif mode == "maker":
                sp_px = sd["buy"]["bestPx"]
                pp_px = pd["sell"]["bestPx"]
            else:
                # Institutional M+T: passive Maker on Spot, Taker hedge on Perp
                sp_px = sd["buy"]["bestPx"]
                pp_px = pd["sell"]["vwapPx"]
            if sp_px <= 0 or pp_px <= 0:
                continue
            gross_bps = (pp_px - sp_px) / sp_px * 10_000.0
            fee_bps = compute_basis_rt_fee_bps(vid, mode, profile)["selected_bps"]
            net_bps = gross_bps - fee_bps
            min_fill_u = min(sd["buy"]["filledU"], pd["sell"]["filledU"])
            if net_bps > best_pos:
                best_pos = net_bps
                best_pair = {
                    "venue": vid,
                    "direction": "positive" if gross_bps >= 0 else "reverse",
                    "spotPx": sp_px,
                    "perpPx": pp_px,
                    "grossBps": round(gross_bps, 2),
                    "feeBps": round(fee_bps, 2),
                    "netBps": round(net_bps, 2),
                    "netProfitU": round(min_fill_u * (net_bps / 10_000.0), 2),
                    "netProfitTargetU": round(target_u * (net_bps / 10_000.0), 2),
                    "minFillU": round(min_fill_u, 0),
                    "fullFill": bool(sd["buy"]["fullFill"] and pd["sell"]["fullFill"]),
                }

    return {
        "sym": raw_entry.get("sym", ""),
        "cat": cat,
        "notional_u": target_u,
        "exec_mode": mode,
        "usdc_usdt_rate": fx_usdc,
        "fetched_at_ms": raw_entry.get("fetched_at_ms", 0),
        "perp": perp_eval,
        "spot": spot_eval,
        "best_pair": best_pair,
    }


def check_orderbook_depth(
    sym: str,
    notional_u: float | None = None,
    cat: str = "perp",
    exec_mode: str | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Fetch (or reuse 15s cached) real L2 orderbooks across the 7 primary venues and compute VWAP slippage."""
    from quant_hub.api.live_radar import (
        VENUE_META,
        _CACHE_LOCK,
        _FULL_STATE,
        _STATIC_MULT_CACHE,
        _dominant_quote_px,
        filter_consistent_perp_venues,
        filter_consistent_spot_venues,
        get_usdc_usdt_rate,
        normalize_sym,
        resolve_canonical_sym,
    )

    sym_c = resolve_canonical_sym(sym) or normalize_sym(sym)
    cat_l = cat if cat in ("perp", "spot", "basis") else "perp"
    profile = load_fee_profile()
    target_u = float(notional_u) if (notional_u is not None and notional_u > 0) else float(profile.get("notional_u") or 100_000.0)
    cache_key = (sym_c, cat_l)
    now = time.time()

    # 1) Check bounded cache + single-flight deduplication
    wait_ev: threading.Event | None = None
    with _L2_CACHE_LOCK:
        cached = _L2_CACHE.get(cache_key)
        if not force and cached and (now - cached[0]) <= _L2_TTL_SEC:
            _L2_CACHE.move_to_end(cache_key)
            return _evaluate_raw_books_for_notional(cached[1], target_u, cat_l, profile, exec_mode)
        existing_ev = _L2_INFLIGHT.get(cache_key)
        if existing_ev is not None:
            wait_ev = existing_ev
        else:
            ev = threading.Event()
            _L2_INFLIGHT[cache_key] = ev

    if wait_ev is not None:
        wait_ev.wait(timeout=5.0)
        with _L2_CACHE_LOCK:
            cached2 = _L2_CACHE.get(cache_key)
            if cached2:
                return _evaluate_raw_books_for_notional(cached2[1], target_u, cat_l, profile, exec_mode)

    try:
        with _CACHE_LOCK:
            p_map = dict((_FULL_STATE.get("perp") or {}).get(sym_c) or {})
            s_map = dict((_FULL_STATE.get("spot") or {}).get(sym_c) or {})
            all_spot_ref = _FULL_STATE.get("spot") or {}
            fx_usdc = get_usdc_usdt_rate(all_spot_ref)

        ct_map = dict(_STATIC_MULT_CACHE.get("okx_ctval") or {})
        cs_map = dict(_STATIC_MULT_CACHE.get("mexc_csize") or {})
        proxy_url = get_settings().crypto_proxy_url

        perp_oi_ids = {v["id"] for v in VENUE_META if v.get("hasOi")}
        kept_p, excl_p = filter_consistent_perp_venues(p_map, perp_oi_ids)
        excl_p_vids = {x["venue"] for x in excl_p}
        ref_perp_px = _dominant_quote_px(kept_p) if kept_p else 0.0
        _, excl_s = filter_consistent_spot_venues(s_map, ref_perp_px=ref_perp_px)
        excl_s_vids = {x["venue"] for x in excl_s}

        tasks: list[tuple[str, str, str]] = []  # (vid, code, market)
        vol_map: dict[tuple[str, str], float] = {}
        perp_raw: dict[str, Any] = {}
        spot_raw: dict[str, Any] = {}
        if cat_l in ("perp", "basis"):
            for vid in L2_SUPPORTED_PERP_VENUES:
                q = p_map.get(vid)
                if not q or not q.get("code"):
                    continue
                if q.get("assetMismatch") or vid in excl_p_vids:
                    perp_raw[vid] = {"code": str(q["code"]), "mult": 1.0, "bids": [], "asks": [], "error": "面值/标的已隔离"}
                    continue
                tasks.append((vid, str(q["code"]), "perp"))
                vol_map[(vid, "perp")] = _f(q.get("vol24hU"))
        if cat_l in ("spot", "basis"):
            for vid in L2_SUPPORTED_SPOT_VENUES:
                q = s_map.get(vid)
                if not q or not q.get("code"):
                    continue
                if q.get("assetMismatch") or vid in excl_s_vids:
                    spot_raw[vid] = {"code": str(q["code"]), "mult": 1.0, "bids": [], "asks": [], "error": "面值/标的已隔离"}
                    continue
                tasks.append((vid, str(q["code"]), "spot"))
                vol_map[(vid, "spot")] = _f(q.get("vol24hU"))

        if tasks:
            with ThreadPoolExecutor(max_workers=min(7, len(tasks))) as pool:
                futs = {
                    pool.submit(
                        _fetch_raw_book,
                        vid,
                        code,
                        mkt,
                        proxy_url,
                        float(ct_map.get(code, 1.0)) if vid == "okx" else 1.0,
                        float(cs_map.get(code, 0.0)) if vid == "mexc" else 1.0,
                    ): (vid, code, mkt)
                    for vid, code, mkt in tasks
                }
                for fut in as_completed(futs):
                    vid, code, mkt = futs[fut]
                    try:
                        bids, asks, mult, err = fut.result()
                    except Exception as exc:
                        bids, asks, mult, err = [], [], 1.0, type(exc).__name__
                    rec = {
                        "code": code,
                        "mult": mult,
                        "bids": bids[:50],
                        "asks": asks[:50],
                        "error": err,
                    }
                    if mkt == "perp":
                        perp_raw[vid] = rec
                    else:
                        spot_raw[vid] = rec

        raw_entry = {
            "sym": sym_c,
            "fetched_at_ms": int(time.time() * 1000),
            "usdc_usdt_rate": fx_usdc,
            "perp_raw": perp_raw,
            "spot_raw": spot_raw,
            "vol_map": vol_map,
        }
        with _L2_CACHE_LOCK:
            _L2_CACHE[cache_key] = (time.time(), raw_entry)
            _L2_CACHE.move_to_end(cache_key)
            while len(_L2_CACHE) > _L2_MAX_ENTRIES:
                _L2_CACHE.popitem(last=False)
        return _evaluate_raw_books_for_notional(raw_entry, target_u, cat_l, profile, exec_mode)
    finally:
        with _L2_CACHE_LOCK:
            ev_done = _L2_INFLIGHT.pop(cache_key, None)
            if ev_done is not None:
                ev_done.set()


def get_cached_l2_summaries(
    syms: list[str],
    notional_u: float | None = None,
    cat: str = "perp",
    exec_mode: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Return lightweight cached L2 best-pair summaries (zero network I/O) for radar snapshot."""
    profile = load_fee_profile()
    target_u = float(notional_u) if (notional_u is not None and notional_u > 0) else float(profile.get("notional_u") or 100_000.0)
    now = time.time()
    out: dict[str, dict[str, Any]] = {}
    with _L2_CACHE_LOCK:
        for sym in syms:
            for c_mode in (cat,) if cat in ("perp", "spot", "basis") else ("perp",):
                entry = _L2_CACHE.get((sym, c_mode))
                if entry and (now - entry[0]) <= 30.0:
                    res = _evaluate_raw_books_for_notional(entry[1], target_u, c_mode, profile, exec_mode)
                    if res.get("best_pair"):
                        out[sym] = {
                            "cat": c_mode,
                            "fetched_at_ms": res["fetched_at_ms"],
                            "best_pair": res["best_pair"],
                        }
    return out
