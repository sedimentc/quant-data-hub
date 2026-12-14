"""Comprehensive verification suite for Cross-Exchange Radar V2 (Mode C · 7 Primary Venues · 100k L2 VWAP · VIP Fees)."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

# Isolate runtime meta/state into a temporary directory so tests never touch production/local data
_TMP_DIR = Path(tempfile.mkdtemp(prefix="qdh_radar_v2_test_"))
os.environ["QUANT_HOT_ROOT"] = str(_TMP_DIR / "hot")
os.environ["QUANT_COLD_ROOT"] = str(_TMP_DIR / "cold")


def test_fee_profile_and_cost_math() -> None:
    from quant_hub.api.fee_profile import (
        compute_basis_rt_fee_bps,
        compute_perp_rt_fee_bps,
        compute_spot_transfer_fee_bps,
        load_fee_profile,
        save_fee_profile,
    )

    prof0 = load_fee_profile()
    assert prof0["notional_u"] == 100_000.0
    assert prof0["exec_mode"] == "mt"
    assert prof0["venues"]["binance"]["enabled"] is True
    assert prof0["venues"]["hyperliquid"]["enabled"] is True
    assert prof0["venues"]["aster"]["enabled"] is True
    assert prof0["venues"]["gate"]["enabled"] is False

    # Save custom VIP fees including negative Maker rebate (-0.5 bps)
    saved = save_fee_profile({
        "notional_u": 250_000,
        "exec_mode": "mt",
        "venues": {
            "binance": {"perp_maker": -0.5, "perp_taker": 2.0, "spot_maker": 1.0, "spot_taker": 3.0, "enabled": True},
            "okx": {"perp_maker": 0.0, "perp_taker": 2.5, "spot_maker": 1.5, "spot_taker": 4.0, "enabled": True},
        },
    })
    reloaded = load_fee_profile()
    assert reloaded["notional_u"] == 250_000.0
    assert reloaded["venues"]["binance"]["perp_maker"] == -0.5

    # Perp 4-leg: OKX thinner -> OKX maker (0.0) + Binance taker (2.0) => 2 * 2.0 = 4.0 bps
    mt_fee = compute_perp_rt_fee_bps("okx", "binance", "mt", buy_vol_u=5_000_000, sell_vol_u=50_000_000, profile=reloaded)
    assert abs(mt_fee["selected_bps"] - 4.0) < 1e-6, mt_fee
    # Perp 4-leg Taker: 2 * (2.5 + 2.0) = 9.0 bps
    tk_fee = compute_perp_rt_fee_bps("okx", "binance", "taker", profile=reloaded)
    assert abs(tk_fee["selected_bps"] - 9.0) < 1e-6, tk_fee
    # Perp 4-leg Maker with rebate: 2 * (0.0 + (-0.5)) = -1.0 bps (net rebate!)
    mk_fee = compute_perp_rt_fee_bps("okx", "binance", "maker", profile=reloaded)
    assert abs(mk_fee["selected_bps"] - (-1.0)) < 1e-6, mk_fee

    # Spot single-trip transfer: 2 legs (OKX maker 1.5 + Binance taker 3.0 = 4.5 bps)
    sp_mt = compute_spot_transfer_fee_bps("okx", "binance", "mt", buy_vol_u=2_000_000, sell_vol_u=20_000_000, profile=reloaded)
    assert abs(sp_mt - 4.5) < 1e-6, sp_mt

    # Basis round-trip on Binance: min(spot_m 1.0 + perp_t 2.0, spot_t 3.0 + perp_m -0.5) * 2 = 2.5 * 2 = 5.0 bps
    bs_mt = compute_basis_rt_fee_bps("binance", "mt", profile=reloaded)
    assert abs(bs_mt["selected_bps"] - 5.0) < 1e-6, bs_mt

    # Validation bounds
    for bad in ({"notional_u": 100}, {"exec_mode": "yolo"}, {"venues": {"binance": {"perp_maker": -25}}}):
        try:
            save_fee_profile(bad)
            raise AssertionError(f"Expected ValueError for {bad}")
        except ValueError:
            pass
    # Reset back to 100k default for downstream tests
    save_fee_profile({"notional_u": 100_000, "exec_mode": "mt"})
    print("[PASS] test_fee_profile_and_cost_math")


def test_l2_vwap_penetration_math() -> None:
    from quant_hub.api.l2_depth import compute_l2_vwap

    # Full-fill 100k ask book across 3 levels (e.g. Hyperliquid USDC fx=1.001, mult=1)
    asks = [
        (100.0, 400.0),   # 40,040 U @ 100.1
        (100.2, 400.0),   # 40,120.08 U @ 100.3002
        (100.5, 500.0),   # 50,300.25 U @ 100.6005
    ]
    res = compute_l2_vwap(asks, 100_000.0, mult=1.0, fx_rate=1.001, is_ask=True)
    assert res["fullFill"] is True
    assert res["fillPct"] == 100.0
    assert res["levelsUsed"] == 3
    assert abs(res["bestPx"] - 100.1) < 1e-6
    assert res["vwapPx"] > res["bestPx"]
    assert 10.0 < res["impactBps"] < 35.0, res
    assert res["depth50bpsU"] > 100_000.0

    # Thin book: only 35k available for 100k target -> MUST NOT pretend full fill
    thin_bids = [(10.0, 2000.0), (9.98, 1503.006)]  # ~35,000 U
    res_thin = compute_l2_vwap(thin_bids, 100_000.0, is_ask=False)
    assert res_thin["fullFill"] is False
    assert 34_900.0 <= res_thin["filledU"] <= 35_100.0
    assert 34.5 <= res_thin["fillPct"] <= 35.5

    # Layer-2 L2 unit mismatch isolation (e.g. OPENAI: Binance @ 1173, Bitget @ 1194, OKX @ 117.5 1/10th unit, Gate Spot IOU @ 726)
    from quant_hub.api.fee_profile import load_fee_profile
    from quant_hub.api.l2_depth import _evaluate_raw_books_for_notional
    from quant_hub.api.live_radar import filter_consistent_spot_venues

    kept_sp, excl_sp = filter_consistent_spot_venues({"gate": {"code": "OPENAI_USDT", "last": 726.7}}, ref_perp_px=1174.0)
    assert kept_sp == {} and len(excl_sp) == 1 and excl_sp[0]["venue"] == "gate", (kept_sp, excl_sp)

    raw_openai = {
        "sym": "OPENAI",
        "fetched_at_ms": 1796730000000,
        "usdc_usdt_rate": 1.0,
        "perp_raw": {
            "binance": {"code": "OPENAIUSDT", "mult": 1.0, "bids": [(1173.0, 50.0)], "asks": [(1173.5, 50.0)], "error": ""},
            "bitget": {"code": "OPENAIUSDT", "mult": 1.0, "bids": [(1194.2, 50.0)], "asks": [(1194.8, 50.0)], "error": ""},
            "okx": {"code": "OPENAI-USDT-SWAP", "mult": 1.0, "bids": [(117.5, 200.0)], "asks": [(117.6, 200.0)], "error": ""},
        },
        "spot_raw": {
            "gate": {"code": "OPENAI_USDT", "mult": 1.0, "bids": [(720.0, 40.0)], "asks": [(722.0, 40.0)], "error": ""},
        },
        "vol_map": {("binance", "perp"): 26_000_000.0, ("bitget", "perp"): 16_000_000.0, ("okx", "perp"): 1_700_000.0},
    }
    eval_res = _evaluate_raw_books_for_notional(raw_openai, 10_000.0, "perp", load_fee_profile())
    assert eval_res["perp"]["okx"]["ok"] is False and "隔离" in eval_res["perp"]["okx"]["error"], eval_res["perp"]["okx"]
    assert eval_res["spot"]["gate"]["ok"] is False and "隔离" in eval_res["spot"]["gate"]["error"], eval_res["spot"]["gate"]
    bp = eval_res["best_pair"]
    assert bp and bp["buyVenue"] == "binance" and bp["sellVenue"] == "bitget", bp
    assert 150.0 <= bp["grossBps"] <= 200.0, bp

    # On-chain honeypot/dust/unverified pool filtering (SOPH Arbitrum/Polygon & BTW Eth fake 206x pool)
    from quant_hub.api import oi_monitor as om
    mock_soph_meta = {
        "chains": [
            {"chain_id": "ethereum", "label": "Ethereum (ERC20)", "contract": "0x6b7774cb12ed7573a7586e7d0e62a2a563ddd3f0", "cex_verified": True, "chain_price": 0.00067, "chain_liquidity": 853.0, "chain_vol_24h": 556.0, "chain_holders": 4687, "supply_source": "Binance Web3"},
            {"chain_id": "arbitrum", "label": "Arbitrum One", "contract": "0x31dba3c96481fde3cd81c2aaf51f2d8bf618c742", "cex_verified": False, "chain_price": 0.001145, "chain_liquidity": 319.0, "chain_vol_24h": 0.0, "chain_holders": 0, "supply_source": "Binance Web3"},
            {"chain_id": "polygon", "label": "Polygon", "contract": "0xeb971fd26783f32694dbb392dd7289de23109148", "cex_verified": False, "chain_price": 0.000367, "chain_liquidity": 13.6, "chain_vol_24h": 0.0, "chain_holders": 0, "supply_source": "Binance Web3"},
        ]
    }
    mock_btw_meta = {
        "chains": [
            {"chain_id": "bsc", "label": "BNB Smart Chain (BSC)", "contract": "0x444045b0ee1ee319a660a5e3d604ca0ffa35acaa", "cex_verified": True, "chain_price": 4.18, "chain_liquidity": 4_893_233.0, "chain_vol_24h": 1_613_481.0, "chain_holders": 9000, "supply_source": "Binance Web3"},
            {"chain_id": "ethereum", "label": "Ethereum (ERC20)", "contract": "0x3a63de3572c60000000000000000000000000001", "cex_verified": False, "chain_price": 861.51, "chain_liquidity": 624.0, "chain_vol_24h": 0.0, "chain_holders": 59, "supply_source": "Binance Web3"},
        ]
    }
    with patch("quant_hub.api.oi_monitor._get_binance_alpha_catalog", return_value={}), \
         patch("quant_hub.api.oi_monitor._make_client", side_effect=RuntimeError("offline")):
        soph_rows = om.get_coin_onchain_quotes("SOPH", fair_px=0.00067, chain_meta=mock_soph_meta, force=True)
        assert soph_rows == [], f"SOPH dust/unverified pools must be filtered out: {soph_rows}"
        btw_rows = om.get_coin_onchain_quotes("BTW", fair_px=4.18, chain_meta=mock_btw_meta, force=True)
        assert len(btw_rows) == 1 and btw_rows[0]["chain"] == "BSC" and btw_rows[0]["cex_verified"] is True, btw_rows

    print("[PASS] test_l2_vwap_penetration_math (+ assetMismatch L2 + on-chain honeypot/dust filter)")


def test_bybit_dw_hook_and_transfer_matcher() -> None:
    from quant_hub.api import oi_monitor as om

    # Unconfigured when env vars absent (patch get_settings to no-op so local .env is not re-loaded)
    with patch("quant_hub.api.oi_monitor.get_settings", return_value=None), patch.dict(os.environ, {}, clear=False):
        os.environ.pop("BYBIT_API_KEY", None)
        os.environ.pop("BYBIT_API_SECRET", None)
        assert om._bybit_dw_status_flag() == "unconfigured"
        assert om._bybit_signed_headers("") is None

    # Live Bybit chain code normalization checks (ARBI vs ARBINOVA, ZKV2 vs ZKSYNC Lite, CAVAX)
    assert om._dw_chain({"venue": "bybit", "network": "ARBI"}) == "Arbitrum"
    assert om._dw_chain({"venue": "bybit", "network": "ARBINOVA"}) == "Arbitrum Nova"
    assert om._dw_chain({"venue": "bybit", "network": "CAVAX"}) == "Avalanche C"
    assert om._dw_chain({"venue": "bybit", "network": "ZKV2"}) == "zkSync Era"
    assert om._dw_chain({"venue": "bybit", "network": "ZKSYNC"}) == "zkSync Lite"

    # Configured via env vars -> HMAC-SHA256 headers generated properly
    with patch.dict(os.environ, {"BYBIT_API_KEY": "test_k", "BYBIT_API_SECRET": "test_s"}):
        assert om._bybit_dw_status_flag() == "active"
        hdrs = om._bybit_signed_headers("coin=BTC")
        assert hdrs and hdrs["X-BAPI-API-KEY"] == "test_k"
        assert len(hdrs["X-BAPI-SIGN"]) == 64
        assert hdrs["X-BAPI-SIGN-TYPE"] == "2"

    # Parser test
    parsed = om._parse_bybit_coin_rows([
        {
            "coin": "ARB",
            "chains": [
                {
                    "chain": "ARBI",
                    "chainType": "Arbitrum One",
                    "chainDeposit": "1",
                    "chainWithdraw": "0",
                    "withdrawFee": "0.1",
                    "depositMin": "1",
                    "withdrawMin": "2",
                    "confirmation": "50",
                    "contractAddress": "0x912ce59144191c1204e64559fe8253a0e49e6548",
                }
            ],
        }
    ])
    assert "ARB" in parsed and len(parsed["ARB"]) == 1
    assert parsed["ARB"][0]["deposit_open"] is True
    assert parsed["ARB"][0]["withdraw_open"] is False

    # Route matcher tests
    dw_map = {
        "binance": {
            "status": "known", "anyDep": True, "anyWd": True, "allClosed": False,
            "chains": [{"chain": "ARBITRUM", "net": "ARBITRUM", "dep": True, "wd": True, "contract": "0xaaa", "wdFee": "0.2"}],
        },
        "okx": {
            "status": "known", "anyDep": True, "anyWd": True, "allClosed": False,
            "chains": [{"chain": "ARBITRUM", "net": "Arbitrum One", "dep": True, "wd": True, "contract": "0xaaa", "wdFee": "0.1"}],
        },
        "mexc": {
            "status": "known", "anyDep": True, "anyWd": False, "allClosed": False,
            "chains": [{"chain": "ARBITRUM", "net": "ARB", "dep": True, "wd": False, "contract": "0xaaa", "wdFee": "0.2"}],
        },
        "bitget": {
            "status": "known", "anyDep": True, "anyWd": True, "allClosed": False,
            "chains": [{"chain": "ARBITRUM", "net": "ARB", "dep": True, "wd": True, "contract": "0xbbb", "wdFee": "0.2"}],
        },
        "bybit": {"status": "unconfigured", "anyDep": None, "anyWd": None, "allClosed": False, "chains": []},
    }
    assert om.match_transfer_routes(dw_map, "binance", "okx")["status"] == "open"
    assert om.match_transfer_routes(dw_map, "mexc", "okx")["status"] == "blocked"
    # Contract mismatch on same chain name -> MUST block!
    assert om.match_transfer_routes(dw_map, "binance", "bitget")["status"] == "blocked"
    # Bybit unconfigured -> explicit unconfigured!
    assert om.match_transfer_routes(dw_map, "binance", "bybit")["status"] == "unconfigured"
    print("[PASS] test_bybit_dw_hook_and_transfer_matcher")


def _build_mock_radar_state() -> tuple[dict, dict, dict]:
    now_ms = int(time.time() * 1000)
    perp = {
        "BTC": {
            "binance": {"code": "BTCUSDT", "last": 100000.0, "markPx": 100000.0, "indexPx": 100000.0, "bid": 99998.0, "ask": 100002.0, "bidDepthU": 250000.0, "askDepthU": 260000.0, "vol24hU": 18_000_000_000.0, "oiU": 9_000_000_000.0, "fundingPct": 0.01, "funding8hPct": 0.01, "fundingIntervalH": 8.0, "chgPct": 1.8, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "okx": {"code": "BTC-USDT-SWAP", "last": 100180.0, "markPx": 100180.0, "indexPx": 100000.0, "bid": 100175.0, "ask": 100185.0, "bidDepthU": 180000.0, "askDepthU": 180000.0, "vol24hU": 6_000_000_000.0, "oiU": 3_000_000_000.0, "fundingPct": 0.03, "funding8hPct": 0.03, "fundingIntervalH": 8.0, "chgPct": 1.9, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "hyperliquid": {"code": "BTC-USDC", "last": 100050.0, "markPx": 100050.0, "indexPx": 100000.0, "bid": 100040.0, "ask": 100060.0, "bidDepthU": 80000.0, "askDepthU": 80000.0, "depthEstimated": True, "vol24hU": 3_200_000_000.0, "oiU": 1_800_000_000.0, "fundingPct": 0.0025, "funding8hPct": 0.02, "fundingIntervalH": 1.0, "chgPct": 1.85, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "aster": {"code": "BTCUSDT", "last": 100020.0, "markPx": 100020.0, "indexPx": 100000.0, "bid": 100010.0, "ask": 100030.0, "bidDepthU": 90000.0, "askDepthU": 90000.0, "vol24hU": 500_000_000.0, "oiU": 120_000_000.0, "fundingPct": 0.015, "funding8hPct": 0.015, "fundingIntervalH": 8.0, "chgPct": 1.82, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
        },
        "EVAA": {
            "binance": {"code": "EVAAUSDT", "last": 0.500, "markPx": 0.500, "indexPx": 0.500, "bid": 0.4995, "ask": 0.5005, "bidDepthU": 15000.0, "askDepthU": 16000.0, "vol24hU": 25_000_000.0, "oiU": 12_000_000.0, "fundingPct": -0.25, "funding8hPct": -0.50, "fundingIntervalH": 4.0, "chgPct": 18.5, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "mexc": {"code": "EVAA_USDT", "last": 0.525, "markPx": 0.525, "indexPx": 0.500, "bid": 0.524, "ask": 0.526, "bidDepthU": 35000.0, "askDepthU": 35000.0, "depthEstimated": True, "vol24hU": 4_500_000.0, "oiU": 2_000_000.0, "fundingPct": -0.05, "funding8hPct": -0.05, "fundingIntervalH": 8.0, "chgPct": 22.0, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
        },
    }
    spot = {
        "USDC": {
            "binance": {"code": "USDCUSDT", "last": 1.0002, "bid": 1.0001, "ask": 1.0003, "bidDepthU": 5000000.0, "askDepthU": 5000000.0, "vol24hU": 500_000_000.0, "hasRealBbo": True, "quoteQuality": "ok"},
            "okx": {"code": "USDC-USDT", "last": 1.0002, "bid": 1.0001, "ask": 1.0003, "bidDepthU": 2000000.0, "askDepthU": 2000000.0, "vol24hU": 200_000_000.0, "hasRealBbo": True, "quoteQuality": "ok"},
        },
        "BTC": {
            "binance": {"code": "BTCUSDT", "last": 99800.0, "bid": 99795.0, "ask": 99805.0, "bidDepthU": 300000.0, "askDepthU": 300000.0, "vol24hU": 4_000_000_000.0, "chgPct": 1.7, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "okx": {"code": "BTC-USDT", "last": 100120.0, "bid": 100110.0, "ask": 100130.0, "bidDepthU": 150000.0, "askDepthU": 150000.0, "vol24hU": 1_500_000_000.0, "chgPct": 1.8, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
        },
        "EVAA": {
            "binance": {"code": "EVAAUSDT", "last": 0.520, "bid": 0.519, "ask": 0.521, "bidDepthU": 25000.0, "askDepthU": 25000.0, "vol24hU": 8_000_000.0, "chgPct": 19.0, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
            "mexc": {"code": "EVAAUSDT", "last": 0.545, "bid": 0.544, "ask": 0.546, "bidDepthU": 12000.0, "askDepthU": 12000.0, "vol24hU": 2_200_000.0, "chgPct": 21.0, "sourceTradeMs": now_ms, "hasRealBbo": True, "quoteQuality": "ok"},
        },
    }
    dw_bulk = {
        "BTC": {
            "binance": [{"venue": "binance", "venue_name": "Binance", "network": "BTC", "contract": "", "deposit_open": True, "withdraw_open": True, "withdraw_fee": "0.0001"}],
            "okx": [{"venue": "okx", "venue_name": "OKX", "network": "BTC", "contract": "", "deposit_open": True, "withdraw_open": True, "withdraw_fee": "0.0001"}],
        },
        "EVAA": {
            "binance": [{"venue": "binance", "venue_name": "Binance", "network": "BSC", "contract": "0xaa03", "deposit_open": True, "withdraw_open": True, "withdraw_fee": "1"}],
            "mexc": [{"venue": "mexc", "venue_name": "MEXC", "network": "BSC", "contract": "0xaa03", "deposit_open": False, "withdraw_open": False, "withdraw_fee": "1"}],
        },
    }
    return perp, spot, dw_bulk


def test_fastapi_endpoints_and_playwright_ui() -> None:
    from fastapi.testclient import TestClient
    import uvicorn
    from quant_hub.api import l2_depth, live_radar, oi_monitor, server

    perp, spot, dw_bulk = _build_mock_radar_state()
    now_ms = int(time.time() * 1000)

    # Seed isolated in-memory caches so tests run deterministically offline
    with live_radar._CACHE_LOCK:
        live_radar._BG_STARTED = True
        live_radar._FULL_STATE["ts_utc_ms"] = now_ms
        live_radar._FULL_STATE["perp"] = perp
        live_radar._FULL_STATE["spot"] = spot
        live_radar._FULL_STATE["venue_totals"] = {
            "binance": {"vol24hU": 22e9, "oiU": 9e9, "pairs": 500},
            "okx": {"vol24hU": 7.5e9, "oiU": 3e9, "pairs": 300},
            "hyperliquid": {"vol24hU": 3.2e9, "oiU": 1.8e9, "pairs": 150},
            "mexc": {"vol24hU": 6.7e6, "oiU": 2e6, "pairs": 600},
            "aster": {"vol24hU": 500e6, "oiU": 120e6, "pairs": 100},
        }
        live_radar._FULL_STATE["stable_monitor"] = []
        live_radar._FULL_STATE["active_alerts"] = []

    with oi_monitor._DW_LOCK:
        oi_monitor._DW_BULK.clear()
        oi_monitor._DW_BULK.update(dw_bulk)
        oi_monitor._DW_BULK_LAST_TS = time.time()
        for v in ("binance", "okx", "bitget", "mexc"):
            oi_monitor._DW_VENUE_CHECKED_AT[v] = time.time()

    # Seed deterministic L2 book cache for BTC perp so /v1/live/orderbook-check runs offline
    with l2_depth._L2_CACHE_LOCK:
        l2_depth._L2_CACHE[("BTC", "perp")] = (
            time.time(),
            {
                "sym": "BTC",
                "fetched_at_ms": now_ms,
                "usdc_usdt_rate": 1.0002,
                "perp_raw": {
                    "binance": {"code": "BTCUSDT", "mult": 1.0, "bids": [(99998.0, 2.0), (99990.0, 2.0)], "asks": [(100002.0, 2.0), (100010.0, 2.0)], "error": ""},
                    "okx": {"code": "BTC-USDT-SWAP", "mult": 1.0, "bids": [(100175.0, 1.5), (100160.0, 2.0)], "asks": [(100185.0, 1.5), (100200.0, 2.0)], "error": ""},
                    "hyperliquid": {"code": "BTC-USDC", "mult": 1.0, "bids": [(100040.0, 1.2), (100020.0, 1.5)], "asks": [(100060.0, 1.2), (100080.0, 1.5)], "error": ""},
                },
                "spot_raw": {},
                "vol_map": {("binance", "perp"): 18e9, ("okx", "perp"): 6e9, ("hyperliquid", "perp"): 3.2e9},
            },
        )

    # 1) FastAPI TestClient & standalone auth checks
    with patch("quant_hub.api.oi_monitor._bybit_dw_status_flag", return_value="unconfigured"), patch.dict(os.environ, {"OI_STANDALONE_BOARD": "1", "QUANT_API_KEY": "oim_test_secret_123", "OKX_API_KEY": "k", "OKX_API_SECRET": "s", "OKX_API_PASSPHRASE": "p"}):
        client = TestClient(server.app, client=("127.0.0.1", 50000))
        ext_hdr = {"X-Forwarded-For": "203.0.113.10"}

        r_rad = client.get("/v1/live/radar?mode=scan", headers=ext_hdr)
        assert r_rad.status_code == 200
        j_rad = r_rad.json()
        assert j_rad["mode"] == "scan"
        assert abs(j_rad["usdc_usdt_rate"] - 1.0002) < 1e-6
        assert "fee_profile" in j_rad and j_rad["fee_profile"]["notional_u"] == 100_000.0
        assert "dw_summary" in j_rad and "EVAA" in j_rad["dw_summary"]
        assert j_rad["dw_meta"]["bybit_status"] == "unconfigured"
        assert "BTC" in j_rad["l2_cache"]

        r_fp_get = client.get("/v1/live/fee-profile", headers=ext_hdr)
        assert r_fp_get.status_code == 200

        r_l2 = client.get("/v1/live/orderbook-check?sym=BTC&notional=100000&cat=perp", headers=ext_hdr)
        assert r_l2.status_code == 200
        j_l2 = r_l2.json()
        assert j_l2["best_pair"]["buyVenue"] == "binance"
        assert j_l2["best_pair"]["sellVenue"] == "okx"
        assert j_l2["best_pair"]["fullFill"] is True
        assert j_l2["best_pair"]["netBps"] > 0

        # External POST still respects API key guard; local POST succeeds with zero lock
        r_ext_post_no_key = client.post("/v1/live/fee-profile", json={"notional_u": 150000}, headers=ext_hdr)
        assert r_ext_post_no_key.status_code == 401
        r_ext_post_ok = client.post("/v1/live/fee-profile", json={"notional_u": 150000}, headers={**ext_hdr, "X-API-Key": "oim_test_secret_123"})
        assert r_ext_post_ok.status_code == 200
        assert r_ext_post_ok.json()["profile"]["notional_u"] == 150000.0

        r_local_post = client.post("/v1/live/fee-profile", json={"notional_u": 100000, "exec_mode": "mt"})
        assert r_local_post.status_code == 200
    print("[PASS] test_fastapi_endpoints_and_auth_isolation")

    # 2) Real Playwright Desktop (1280x800) & Mobile (390x844) Browser E2E Check
    run_playwright_against_server(server, port=18942)


def run_playwright_assertions(base_url: str) -> None:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception:
            browser = p.chromium.launch(channel="chrome")

        # Desktop 1280x800
        page = browser.new_page(viewport={"width": 1280, "height": 800})
        console_errs: list[str] = []
        page_errs: list[str] = []
        page.on("console", lambda m: console_errs.append(m.text) if m.type == "error" else None)
        page.on("pageerror", lambda e: page_errs.append(str(e)))

        page.goto(f"{base_url}/radar", wait_until="networkidle")
        page.wait_for_selector("tr[data-row-sym='BTC']", timeout=8000)

        ov_d = page.evaluate("document.documentElement.scrollWidth - window.innerWidth")
        assert ov_d <= 0, f"Desktop horizontal overflow: {ov_d}px"

        body_txt = page.locator("#t1-body").inner_text()
        assert "L2实测" in body_txt, f"Expected L2实测 in BTC row: {body_txt[:300]}"
        assert "逼空信号" in body_txt or "MEXC" in body_txt, f"Expected EVAA anomaly signal: {body_txt[:500]}"

        # Open VIP Fee Dialog (no op-key lock!), edit Binance perp_taker=1.5 & OKX perp_maker=-0.5, save!
        page.click("#open-vip-fee")
        page.wait_for_selector("#vip-fee-dialog[open]", timeout=3000)
        page.fill("input[data-vip-vid='binance'][data-vip-field='perp_taker']", "1.5")
        page.fill("input[data-vip-vid='okx'][data-vip-field='perp_maker']", "-0.5")
        page.click("#vip-fee-save")
        page.wait_for_timeout(800)
        assert not page.locator("#op-key-dialog[open]").count(), "Op-key lock must NOT pop up for VIP fee save!"

        ls_prof = json.loads(page.evaluate("localStorage.getItem('qdh_fee_profile_v2')"))
        assert ls_prof["venues"]["okx"]["perp_maker"] == -0.5
        assert ls_prof["venues"]["binance"]["perp_taker"] == 1.5

        # Expand BTC row -> verify L2 penetration strip & OI jump link
        page.click("tr[data-row-sym='BTC']")
        page.wait_for_selector(".l2-strip .l2-card", timeout=5000)
        l2_txt = page.locator(".l2-strip").inner_text()
        assert "100%满额" in l2_txt and "妖币 OI" in l2_txt, l2_txt

        # Test Spot tab (DW open BTC vs DW blocked EVAA) & Basis tab (positive BTC vs reverse EVAA)
        page.click("button[data-cat='spot']")
        page.wait_for_timeout(300)
        spot_txt = page.locator("#t1-body").inner_text()
        assert "充提通" in spot_txt, spot_txt
        assert "停充" in spot_txt or "停提" in spot_txt, spot_txt

        page.click("button[data-cat='basis']")
        page.wait_for_timeout(300)
        basis_txt = page.locator("#t1-body").inner_text()
        assert "同所正套" in basis_txt, basis_txt
        assert "负基差/反套" in basis_txt, basis_txt

        # Test Mode C signal filter (anomaly only)
        page.click("button[data-sig-filter='anomaly']")
        page.wait_for_timeout(200)
        anom_rows = page.locator("#t1-body tr[data-row-sym]").count()
        assert anom_rows == 1, f"Expected 1 anomaly row in basis tab, got {anom_rows}"

        assert not console_errs, f"Desktop console errors: {console_errs}"
        assert not page_errs, f"Desktop page errors: {page_errs}"

        # Mobile 390x844
        mpage = browser.new_page(viewport={"width": 390, "height": 844})
        m_errs: list[str] = []
        mpage.on("pageerror", lambda e: m_errs.append(str(e)))
        mpage.goto(f"{base_url}/radar", wait_until="networkidle")
        mpage.wait_for_selector("tr[data-row-sym='BTC']", timeout=8000)
        ov_m = mpage.evaluate("document.documentElement.scrollWidth - window.innerWidth")
        assert ov_m <= 0, f"Mobile 390px horizontal overflow: {ov_m}px"
        mpage.click("#open-vip-fee")
        mpage.wait_for_selector("#vip-fee-dialog[open]", timeout=3000)
        ov_m_dlg = mpage.evaluate("document.documentElement.scrollWidth - window.innerWidth")
        assert ov_m_dlg <= 0, f"Mobile VIP dialog horizontal overflow: {ov_m_dlg}px"
        assert not m_errs, f"Mobile page errors: {m_errs}"

        browser.close()
    print("[PASS] test_playwright_desktop_1280_and_mobile_390_zero_overflow")


def run_playwright_against_server(server_mod, port: int = 18942) -> None:
    import uvicorn

    try:
        import playwright  # noqa: F401
        has_pw = True
    except Exception:
        has_pw = False

    if not has_pw:
        print("[INFO] Playwright not in current venv; use --serve-mock + system python3 --playwright-only")
        return

    cfg = uvicorn.Config(server_mod.app, host="127.0.0.1", port=port, log_level="error")
    srv = uvicorn.Server(cfg)
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()
    for _ in range(40):
        if srv.started:
            break
        time.sleep(0.1)
    try:
        with patch.dict(os.environ, {"OKX_API_KEY": "k", "OKX_API_SECRET": "s", "OKX_API_PASSPHRASE": "p"}):
            run_playwright_assertions(f"http://127.0.0.1:{port}")
    finally:
        srv.should_exit = True
        th.join(timeout=3.0)


if __name__ == "__main__":
    if "--playwright-only" in sys.argv:
        run_playwright_assertions("http://127.0.0.1:18942")
        raise SystemExit(0)
    if "--serve-mock" in sys.argv:
        import uvicorn
        from quant_hub.api import l2_depth, live_radar, oi_monitor, server
        perp, spot, dw_bulk = _build_mock_radar_state()
        now_ms = int(time.time() * 1000)
        with live_radar._CACHE_LOCK:
            live_radar._BG_STARTED = True
            live_radar._FULL_STATE["ts_utc_ms"] = now_ms
            live_radar._FULL_STATE["perp"] = perp
            live_radar._FULL_STATE["spot"] = spot
            live_radar._FULL_STATE["venue_totals"] = {"binance": {"vol24hU": 22e9, "oiU": 9e9, "pairs": 500}, "okx": {"vol24hU": 7.5e9, "oiU": 3e9, "pairs": 300}}
        with oi_monitor._DW_LOCK:
            oi_monitor._DW_BULK.clear()
            oi_monitor._DW_BULK.update(dw_bulk)
            oi_monitor._DW_BULK_LAST_TS = time.time()
            for v in ("binance", "okx", "bitget", "mexc"):
                oi_monitor._DW_VENUE_CHECKED_AT[v] = time.time()
        with l2_depth._L2_CACHE_LOCK:
            l2_depth._L2_CACHE[("BTC", "perp")] = (
                time.time(),
                {
                    "sym": "BTC", "fetched_at_ms": now_ms, "usdc_usdt_rate": 1.0002,
                    "perp_raw": {
                        "binance": {"code": "BTCUSDT", "mult": 1.0, "bids": [(99998.0, 2.0), (99990.0, 2.0)], "asks": [(100002.0, 2.0), (100010.0, 2.0)], "error": ""},
                        "okx": {"code": "BTC-USDT-SWAP", "mult": 1.0, "bids": [(100175.0, 1.5), (100160.0, 2.0)], "asks": [(100185.0, 1.5), (100200.0, 2.0)], "error": ""},
                        "hyperliquid": {"code": "BTC-USDC", "mult": 1.0, "bids": [(100040.0, 1.2), (100020.0, 1.5)], "asks": [(100060.0, 1.2), (100080.0, 1.5)], "error": ""},
                    },
                    "spot_raw": {},
                    "vol_map": {("binance", "perp"): 18e9, ("okx", "perp"): 6e9, ("hyperliquid", "perp"): 3.2e9},
                },
            )
        os.environ.update({"OKX_API_KEY": "k", "OKX_API_SECRET": "s", "OKX_API_PASSPHRASE": "p"})
        uvicorn.run(server.app, host="127.0.0.1", port=18942, log_level="error")
        raise SystemExit(0)
    test_fee_profile_and_cost_math()
    test_l2_vwap_penetration_math()
    test_bybit_dw_hook_and_transfer_matcher()
    test_fastapi_endpoints_and_playwright_ui()
    print("\nALL_RADAR_V2_VERIFICATION_PASSED")
