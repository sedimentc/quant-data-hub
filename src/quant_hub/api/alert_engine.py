"""Four-Tier Crypto & Stablecoin Arbitrage / Depeg Alert & Net-Profit Engine.

Implements the approved 4-tier monitoring & Feishu push architecture:
  Tier 1 — Tier-A Stablecoins (USDT, USDC)
  Tier 2 — Emerging / Ecosystem Stablecoins (USD1, USDGO, FDUSD, RLUSD, USDE, PYUSD, USDG, USDS, DAI, TUSD, USDD, BFUSD, U)
  Tier 3 — Liquid Majors (BTC, ETH, SOL, BNB, XRP)
  Tier 4 — Active Altcoins (Core 25 + Custom Watchlist + Top 150 by 24h Volume)

Every candidate calculates TRUE after-fee net profit in BOTH `bps` and `USD ($)`:
  - Stablecoin Spot/DEX Arbitrage: deducts buy + sell stablecoin trading fees + chain withdrawal/swap gas ($),
    normalized to unified USD via live Coinbase USDT-USD so USDT's own drift never triggers false cross-venue spreads.
  - Perp Cross-Venue & Perp-Spot Basis Arbitrage: deducts FULL 4-leg round-trip Taker fees (entry + exit) +
    tier slippage buffer (plus displays Maker-exit net bps), computing exact net $ profit on 1-level executable
    orderbook depth AND on a standard $10,000 notional position.
  - Extreme Funding Arbitrage: computes exact breakeven settlements to cover 4-leg fees + 24h net $ profit per $10k.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from quant_hub.config import get_settings

logger = logging.getLogger("alert_engine")

TIER1_STABLES = {"USDT", "USDC"}
TIER2_STABLES = {"USD1", "USDGO", "FDUSD", "RLUSD", "USDE", "PYUSD", "USDG", "USDS", "DAI", "TUSD", "USDD", "BFUSD", "U"}
ALL_STABLES = TIER1_STABLES | TIER2_STABLES
MAJORS = {"BTC", "ETH", "SOL", "BNB", "XRP"}
DEX_VENUES = {"uniswap", "pancake", "solana"}

VENUE_NAMES = {
    "binance": "Binance",
    "okx": "OKX",
    "bybit": "Bybit",
    "gate": "Gate",
    "hyperliquid": "Hyperliquid",
    "coinbase": "Coinbase",
    "bitget": "Bitget",
    "kucoin": "KuCoin",
    "mexc": "MEXC",
    "bingx": "BingX",
    "htx": "HTX",
    "aster": "Aster",
    "deribit": "Deribit",
    "dydx": "dYdX v4",
    "uniswap": "Uniswap",
    "pancake": "PancakeSwap",
    "solana": "Solana DEX",
}

# Realistic stablecoin spot/pool fee schedule (bps per single leg)
STABLE_FEE_BPS: dict[str, float] = {
    "binance": 1.0,
    "mexc": 1.0,
    "uniswap": 1.0,
    "pancake": 1.0,
    "solana": 1.5,
    "coinbase": 1.5,
    "okx": 2.0,
    "bybit": 2.0,
    "gate": 2.0,
    "bitget": 2.0,
    "kucoin": 2.0,
}

# Perp / regular spot fee schedule: (taker_bps, maker_bps) per single leg
PERP_FEE_BPS: dict[str, tuple[float, float]] = {
    "binance": (4.0, 1.8),
    "okx": (5.0, 2.0),
    "bybit": (5.5, 2.0),
    "gate": (5.0, 1.5),
    "hyperliquid": (3.5, 1.0),
    "coinbase": (6.0, 2.5),
    "bitget": (6.0, 2.0),
    "kucoin": (6.0, 2.0),
    "mexc": (2.0, 0.0),
    "deribit": (5.0, 0.0),
    "dydx": (5.0, 1.0),
}

DEFAULT_ALERT_CONFIG: dict[str, Any] = {
    "enabled": True,
    "feishu_webhook_url": "",
    "feishu_app_id": "",
    "feishu_app_secret": "",
    "feishu_receive_id": "",
    "feishu_receive_id_type": "open_id",  # open_id | chat_id
    "cooldown_sec": 1200.0,               # 20 minutes anti-spam cooldown per (sym, kind)
    "require_positive_net_profit": True,
    "min_net_profit_10k_u": 5.0,          # At least +$5 net profit per $10k notional after all fees
    "tiers": {
        "tier1_stable": {
            "label": "① 一线稳定币 (USDT/USDC)",
            "spread_warn_bps": 10.0,
            "spread_crit_bps": 25.0,
            "peg_warn_bps": 20.0,
            "peg_crit_bps": 50.0,
            "min_vol_u": 100_000.0,
            "min_depth_u": 10_000.0,
            "sustain_sec": 15.0,
        },
        "tier2_stable": {
            "label": "② 新兴/生态稳定币 (USD1/USDGO/FDUSD等)",
            "cex_spread_warn_bps": 15.0,
            "cex_spread_crit_bps": 40.0,
            "dex_spread_warn_bps": 25.0,
            "dex_spread_crit_bps": 60.0,
            "peg_warn_bps": 30.0,
            "peg_crit_bps": 80.0,
            "min_vol_u": 30_000.0,
            "min_depth_u": 5_000.0,
            "sustain_sec": 15.0,
        },
        "tier3_major": {
            "label": "③ 主流大盘币 (BTC/ETH/SOL/BNB/XRP)",
            "spread_warn_bps": 25.0,
            "spread_crit_bps": 50.0,
            "basis_warn_bps": 35.0,
            "basis_crit_bps": 80.0,
            "fund_warn_pct": 0.05,
            "fund_crit_pct": 0.12,
            "min_depth_u": 30_000.0,
            "sustain_sec": 15.0,
            "slippage_bps": 2.0,
        },
        "tier4_alt": {
            "label": "④ 活跃山寨币 (观察池 + Top150)",
            "spread_warn_bps": 60.0,
            "spread_crit_bps": 150.0,
            "basis_warn_bps": 80.0,
            "basis_crit_bps": 200.0,
            "fund_warn_pct": 0.18,
            "fund_crit_pct": 0.50,
            "min_vol_u": 500_000.0,
            "min_depth_u": 3_000.0,
            "sustain_sec": 25.0,
            "slippage_bps": 5.0,
        },
    },
    "oi_anomaly": {
        "enabled": True,
        "oi_ratio_warn_pct": 50.0,     # 总持仓量 / 流通量 >= 50% 标黄关注
        "oi_ratio_crit_pct": 80.0,     # 总持仓量 / 流通量 >= 80% 红色强预警推飞书
        "basis_warn_bps": 500.0,       # 跨所/期现最大溢价 >= 5% (500 bps)
        "basis_crit_bps": 1500.0,      # 跨所/期现最大溢价 >= 15% (1500 bps)
        "oi_drop_1h_warn_pct": 12.0,   # 高位 OI 1h 骤降 >= 12% (疑似大户开始止损)
        "oi_drop_1h_crit_pct": 22.0,   # 高位 OI 1h 骤降 >= 22% (大户投降/庄家收网)
        "min_oi_usd": 2_000_000.0,     # 过滤极小盘僵尸合约 (至少 $2M 全网持仓)
        "sustain_sec": 30.0,
    },
}

_STATE_LOCK = threading.Lock()
_CFG_FILE_LOCK = threading.Lock()
_SUSTAIN_START: dict[str, float] = {}          # {alert_key: monotonic_first_seen}
_SENT_HISTORY: dict[str, tuple[float, str]] = {}  # {alert_key: (epoch_sent, level)}
_SENT_HISTORY_LOADED = False
_RECENT_ALERTS: list[dict[str, Any]] = []      # Latest evaluated live candidates/alerts
_TENANT_TOKEN_CACHE: dict[str, Any] = {"token": "", "exp": 0.0}
_PROCESS_START_MONO = time.monotonic()
_STARTUP_SILENCE_SEC = 180.0                   # 3-min post-restart warm-up: evaluate/show UI, suppress push burst
_OI_MAX_PUSH_PER_CYCLE = 3
_OI_ALERT_PREFIXES = ("OI_RATIO:", "OI_CAPITULATION:", "OI_BASIS:")
_FEISHU_WEBHOOK_RE = re.compile(r"^https://open\.feishu\.cn/open-apis/bot/v2/hook/[A-Za-z0-9\-_]{10,128}$")
_PUSH_QUEUE: Any = None
_PUSH_WORKER_STARTED = False
_INFLIGHT_PUSH_KEYS: dict[str, float] = {}     # {alert_key: monotonic_enqueued} prevents double-queue without burning 20m cooldown
_FAIL_BACKOFF_UNTIL: dict[str, float] = {}     # {alert_key: monotonic_retry_after} prevents 1-3s webhook storm on failed/disabled bot
_LAST_PUSH_STATUS: dict[str, Any] = {"ts_ms": 0, "ok": None, "detail": "", "alert_key": ""}


def get_alert_delivery_status() -> dict[str, Any]:
    with _STATE_LOCK:
        return dict(_LAST_PUSH_STATUS)


def _public_base_url() -> str:
    return (os.getenv("OI_PUBLIC_BASE_URL") or "https://phsale.panghu123.cn/oi-monitor").rstrip("/")


def _write_json_atomic(path: Path, data: Any) -> None:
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


def _sent_history_path() -> Path:
    return get_settings().meta_dir / "oi_alert_sent_history.json"


def _ensure_sent_history_loaded_locked() -> None:
    global _SENT_HISTORY_LOADED
    if _SENT_HISTORY_LOADED:
        return
    _SENT_HISTORY_LOADED = True
    p = _sent_history_path()
    if not p.exists():
        return
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        cutoff = time.time() - 48 * 3600
        if isinstance(raw, dict):
            for k, v in raw.items():
                if isinstance(v, list) and len(v) == 2 and float(v[0]) >= cutoff:
                    _SENT_HISTORY[str(k)] = (float(v[0]), str(v[1]))
    except Exception:
        pass


def _save_sent_history_snapshot(snap: dict[str, tuple[float, str]]) -> None:
    cutoff = time.time() - 48 * 3600
    clean = {k: [round(t, 1), lvl] for k, (t, lvl) in snap.items() if t >= cutoff}
    try:
        with _CFG_FILE_LOCK:
            _write_json_atomic(_sent_history_path(), clean)
    except Exception:
        pass


def _enqueue_feishu_push(alert_key: str, level: str, card: dict[str, Any], cfg: dict[str, Any], log_label: str) -> None:
    global _PUSH_QUEUE, _PUSH_WORKER_STARTED
    has_channel = bool(
        (cfg.get("feishu_webhook_url") or "").strip()
        or ((cfg.get("feishu_app_id") or "").strip() and (cfg.get("feishu_app_secret") or "").strip() and (cfg.get("feishu_receive_id") or "").strip())
    )
    if not has_channel:
        return
    import queue

    with _STATE_LOCK:
        if _PUSH_QUEUE is None:
            _PUSH_QUEUE = queue.Queue(maxsize=32)
        if not _PUSH_WORKER_STARTED:
            _PUSH_WORKER_STARTED = True

            def _worker() -> None:
                while True:
                    item = _PUSH_QUEUE.get()
                    try:
                        ak, lvl, cd, c_cfg, lbl = item
                        live_cfg = load_alert_config()
                        if not live_cfg.get("enabled", True):
                            logger.info("Skipped queued Feishu alert %s (global alerts disabled)", ak)
                            continue
                        if ak.startswith(_OI_ALERT_PREFIXES) and not (live_cfg.get("oi_anomaly") or {}).get("enabled", True):
                            logger.info("Skipped queued OI Feishu alert %s (oi_anomaly disabled)", ak)
                            continue
                        ok, msg = send_feishu_card(cd, c_cfg)
                        now_ep = time.time()
                        with _STATE_LOCK:
                            _INFLIGHT_PUSH_KEYS.pop(ak, None)
                            _LAST_PUSH_STATUS.update({
                                "ts_ms": int(now_ep * 1000),
                                "ok": bool(ok),
                                "detail": str(msg or "")[:180],
                                "alert_key": ak,
                            })
                            if ok:
                                _FAIL_BACKOFF_UNTIL.pop(ak, None)
                                _SENT_HISTORY[ak] = (now_ep, lvl)
                                snap = dict(_SENT_HISTORY)
                            else:
                                err_s = str(msg or "")
                                backoff_s = 300.0 if any(c in err_s for c in ("code_19007", "code_19001", "code_9499")) else 60.0
                                _FAIL_BACKOFF_UNTIL[ak] = time.monotonic() + backoff_s
                                snap = None
                        if ok and snap is not None:
                            _save_sent_history_snapshot(snap)
                            logger.info("Sent Feishu alert %s (%s): %s", ak, msg, lbl)
                        else:
                            logger.warning("Feishu alert %s failed (cooldown not consumed, retry backoff %.0fs): %s", ak, backoff_s, msg)
                    except Exception as exc:
                        with _STATE_LOCK:
                            try:
                                _INFLIGHT_PUSH_KEYS.pop(item[0], None)
                            except Exception:
                                pass
                            _LAST_PUSH_STATUS.update({
                                "ts_ms": int(time.time() * 1000),
                                "ok": False,
                                "detail": f"worker_exc:{type(exc).__name__}",
                                "alert_key": str(item[0]) if item else "",
                            })
                        logger.warning("Feishu worker error: %s", type(exc).__name__)
                    finally:
                        _PUSH_QUEUE.task_done()

            threading.Thread(target=_worker, daemon=True, name="feishu-alert-dispatcher").start()
    try:
        with _STATE_LOCK:
            _INFLIGHT_PUSH_KEYS[alert_key] = time.monotonic()
        _PUSH_QUEUE.put_nowait((alert_key, level, card, cfg, log_label))
    except Exception:
        with _STATE_LOCK:
            _INFLIGHT_PUSH_KEYS.pop(alert_key, None)
        logger.warning("Feishu push queue full; dropping %s", alert_key)


def _f(v: Any, default: float = 0.0) -> float:
    try:
        val = float(v)
        return val if math.isfinite(val) else default
    except Exception:
        return default


def _cfg_path() -> Path:
    return get_settings().meta_dir / "radar_alert_config.json"


def load_alert_config() -> dict[str, Any]:
    p = _cfg_path()
    cfg = json.loads(json.dumps(DEFAULT_ALERT_CONFIG))
    if p.exists():
        try:
            saved = json.loads(p.read_text())
            if isinstance(saved, dict):
                for k, v in saved.items():
                    if k == "tiers" and isinstance(v, dict):
                        for tk, tv in v.items():
                            if tk in cfg["tiers"] and isinstance(tv, dict):
                                cfg["tiers"][tk].update(tv)
                    elif k == "oi_anomaly" and isinstance(v, dict):
                        cfg["oi_anomaly"].update(v)
                    else:
                        cfg[k] = v
        except Exception:
            pass
    # Allow environment fallbacks without exposing secrets in responses
    if not cfg.get("feishu_webhook_url"):
        cfg["feishu_webhook_url"] = os.environ.get("FEISHU_ALERT_WEBHOOK", "")
    if not cfg.get("feishu_app_id"):
        cfg["feishu_app_id"] = os.environ.get("FEISHU_APP_ID", "")
    if not cfg.get("feishu_app_secret"):
        cfg["feishu_app_secret"] = os.environ.get("FEISHU_APP_SECRET", "")
    if not cfg.get("feishu_receive_id"):
        cfg["feishu_receive_id"] = os.environ.get("FEISHU_RECEIVE_ID", "")
    return cfg


def public_alert_config() -> dict[str, Any]:
    cfg = load_alert_config()
    wh = str(cfg.get("feishu_webhook_url") or "")
    masked_wh = (wh[:38] + "..." + wh[-6:]) if len(wh) > 46 else ("已配置" if wh else "")
    return {
        "enabled": bool(cfg.get("enabled", True)),
        "has_webhook": bool(wh),
        "masked_webhook": masked_wh,
        "has_app_bot": bool(cfg.get("feishu_app_id") and cfg.get("feishu_app_secret") and cfg.get("feishu_receive_id")),
        "feishu_receive_id": cfg.get("feishu_receive_id") or "",
        "feishu_receive_id_type": cfg.get("feishu_receive_id_type") or "open_id",
        "cooldown_sec": cfg.get("cooldown_sec", 1200.0),
        "require_positive_net_profit": bool(cfg.get("require_positive_net_profit", True)),
        "min_net_profit_10k_u": float(cfg.get("min_net_profit_10k_u", 5.0)),
        "tiers": cfg["tiers"],
        "oi_anomaly": cfg["oi_anomaly"],
        "last_delivery": get_alert_delivery_status(),
    }


def _validate_num_range(val: Any, name: str, lo: float, hi: float) -> float:
    if isinstance(val, bool):
        raise ValueError(f"{name} 必须为数值")
    try:
        num = float(val)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} 必须为有效数值") from exc
    if not math.isfinite(num) or num < lo or num > hi:
        raise ValueError(f"{name} 超出允许范围 [{lo}, {hi}]")
    return num


def _validate_webhook_url(val: str) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    if not _FEISHU_WEBHOOK_RE.match(s):
        raise ValueError("feishu_webhook_url 必须以 https://open.feishu.cn/open-apis/bot/v2/hook/ 开头")
    return s


def build_ephemeral_test_config(overrides: dict[str, Any] | None = None) -> dict[str, Any]:
    """Build an in-memory config copy for alert-test WITHOUT mutating persisted config."""
    cfg = load_alert_config()
    if isinstance(overrides, dict):
        raw_wh = overrides.get("feishu_webhook_url")
        if raw_wh is not None and str(raw_wh).strip():
            s = str(raw_wh).strip()
            if "..." not in s:
                cfg["feishu_webhook_url"] = _validate_webhook_url(s)
    return cfg


_OI_ANOMALY_BOUNDS: dict[str, tuple[float, float]] = {
    "oi_ratio_warn_pct": (5.0, 500.0),
    "oi_ratio_crit_pct": (10.0, 1000.0),
    "basis_warn_bps": (20.0, 50000.0),
    "basis_crit_bps": (50.0, 100000.0),
    "oi_drop_1h_warn_pct": (1.0, 95.0),
    "oi_drop_1h_crit_pct": (2.0, 99.0),
    "min_oi_usd": (0.0, 1e10),
    "sustain_sec": (5.0, 3600.0),
}

_TIER_NUM_BOUNDS: dict[str, tuple[float, float]] = {
    "spread_warn_bps": (1.0, 50000.0),
    "spread_crit_bps": (2.0, 100000.0),
    "min_depth_u": (0.0, 1e9),
    "min_vol_u": (0.0, 1e11),
    "sustain_sec": (2.0, 3600.0),
    "slippage_bps": (0.0, 1000.0),
}


def save_alert_config(updates: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(updates, dict):
        raise ValueError("payload must be a JSON object")
    allowed_top = {
        "enabled", "cooldown_sec", "require_positive_net_profit", "min_net_profit_10k_u",
        "feishu_webhook_url", "feishu_app_id", "feishu_app_secret",
        "feishu_receive_id", "feishu_receive_id_type", "tiers", "oi_anomaly",
    }
    unknown_top = set(updates.keys()) - allowed_top
    if unknown_top:
        raise ValueError(f"未知配置字段: {', '.join(sorted(unknown_top)[:5])}")

    with _CFG_FILE_LOCK:
        cur = load_alert_config()
        if "enabled" in updates and updates["enabled"] is not None:
            cur["enabled"] = bool(updates["enabled"])
        if "require_positive_net_profit" in updates and updates["require_positive_net_profit"] is not None:
            cur["require_positive_net_profit"] = bool(updates["require_positive_net_profit"])
        if "cooldown_sec" in updates and updates["cooldown_sec"] is not None:
            cur["cooldown_sec"] = _validate_num_range(updates["cooldown_sec"], "cooldown_sec", 60.0, 86400.0)
        if "min_net_profit_10k_u" in updates and updates["min_net_profit_10k_u"] is not None:
            cur["min_net_profit_10k_u"] = _validate_num_range(updates["min_net_profit_10k_u"], "min_net_profit_10k_u", 0.0, 10000.0)
        if "feishu_receive_id" in updates and updates["feishu_receive_id"] is not None:
            cur["feishu_receive_id"] = str(updates["feishu_receive_id"]).strip()[:120]
        if "feishu_receive_id_type" in updates and updates["feishu_receive_id_type"] is not None:
            rt = str(updates["feishu_receive_id_type"]).strip()
            if rt not in ("open_id", "user_id", "union_id", "chat_id"):
                raise ValueError("invalid feishu_receive_id_type")
            cur["feishu_receive_id_type"] = rt
        if "feishu_webhook_url" in updates and updates["feishu_webhook_url"] is not None:
            val = str(updates["feishu_webhook_url"]).strip()
            if not val.endswith("...") and "..." not in val:
                cur["feishu_webhook_url"] = _validate_webhook_url(val)
        if "feishu_app_id" in updates and updates["feishu_app_id"]:
            cur["feishu_app_id"] = str(updates["feishu_app_id"]).strip()[:80]
        if "feishu_app_secret" in updates and updates["feishu_app_secret"]:
            cur["feishu_app_secret"] = str(updates["feishu_app_secret"]).strip()[:120]
        if "tiers" in updates and updates["tiers"] is not None:
            if not isinstance(updates["tiers"], dict):
                raise ValueError("tiers 必须为对象")
            for tk, tv in updates["tiers"].items():
                if tk not in cur["tiers"] or not isinstance(tv, dict):
                    raise ValueError(f"无效 tier 配置: {tk}")
                for fk, fv in tv.items():
                    if fk == "enabled":
                        cur["tiers"][tk]["enabled"] = bool(fv)
                    elif fk in _TIER_NUM_BOUNDS:
                        lo, hi = _TIER_NUM_BOUNDS[fk]
                        cur["tiers"][tk][fk] = _validate_num_range(fv, f"tiers.{tk}.{fk}", lo, hi)
                    else:
                        raise ValueError(f"未知 tier 字段: {fk}")
        if "oi_anomaly" in updates and updates["oi_anomaly"] is not None:
            if not isinstance(updates["oi_anomaly"], dict):
                raise ValueError("oi_anomaly 必须为对象")
            for ok_k, ok_v in updates["oi_anomaly"].items():
                if ok_k == "enabled":
                    cur["oi_anomaly"]["enabled"] = bool(ok_v)
                elif ok_k in _OI_ANOMALY_BOUNDS:
                    lo, hi = _OI_ANOMALY_BOUNDS[ok_k]
                    cur["oi_anomaly"][ok_k] = _validate_num_range(ok_v, f"oi_anomaly.{ok_k}", lo, hi)
                else:
                    raise ValueError(f"未知 oi_anomaly 字段: {ok_k}")

        _write_json_atomic(_cfg_path(), cur)
    with _STATE_LOCK:
        _FAIL_BACKOFF_UNTIL.clear()
    if not cur.get("enabled", True) or not (cur.get("oi_anomaly") or {}).get("enabled", True):
        _clear_oi_alert_runtime_state()
    return public_alert_config()


def _chain_gas_usd(v1: str, v2: str) -> float:
    if "uniswap" in (v1, v2):
        return 2.00
    if any(v in DEX_VENUES for v in (v1, v2)):
        return 0.20
    return 1.00  # Conservative TRC20/BSC/Solana CEX withdrawal friction ($0 if pre-funded dual inventory)


def _get_usdt_usd_rate(all_spot: dict[str, dict[str, Any]]) -> float:
    cb_usdt = (all_spot.get("USDT") or {}).get("coinbase") or {}
    px = _f(cb_usdt.get("last"))
    return px if 0.96 <= px <= 1.04 else 1.0


def _normalize_stable_quote_usd(sym: str, vid: str, q: dict[str, Any], usdt_usd: float) -> tuple[float, float, float]:
    """Convert raw stablecoin (last, bid, ask) to unified true USD so USDT self-drift never creates fake spreads."""
    code = str(q.get("code") or "").upper()
    last_p = _f(q.get("last"))
    bid_p = _f(q.get("bid"), last_p)
    ask_p = _f(q.get("ask"), last_p)
    # GeckoTerminal pools already report USD prices; Coinbase *-USD is already fiat USD
    if vid in DEX_VENUES or code.endswith("-USD"):
        mult = 1.0
    elif "USDT" in code and sym != "USDT":
        mult = usdt_usd
    else:
        mult = 1.0
    return last_p * mult, bid_p * mult, ask_p * mult


def _get_usdc_usdt_rate(all_spot: dict[str, dict[str, Any]]) -> float:
    usdc = all_spot.get("USDC") or {}
    rates: list[float] = []
    for vid in ("binance", "okx", "bybit", "bitget", "mexc"):
        q = usdc.get(vid)
        if not isinstance(q, dict):
            continue
        b, a = _f(q.get("bid")), _f(q.get("ask"))
        px = (b + a) / 2.0 if (b > 0 and a > 0) else _f(q.get("last"))
        if 0.95 <= px <= 1.05:
            rates.append(px)
    if not rates:
        return 1.0
    rates.sort()
    return rates[len(rates) // 2]


def compute_perp_roundtrip_net(
    buy_vid: str,
    sell_vid: str,
    buy_ask: float,
    sell_bid: float,
    exec_depth_u: float,
    is_major: bool,
    slippage_bps: float | None = None,
    *,
    profile: dict[str, Any] | None = None,
    buy_vol_u: float = 0.0,
    sell_vol_u: float = 0.0,
) -> dict[str, float]:
    from quant_hub.api.fee_profile import compute_perp_rt_fee_bps, load_fee_profile

    prof = profile if isinstance(profile, dict) else load_fee_profile()
    target_u = float(prof.get("notional_u") or 100_000.0)
    exec_mode = str(prof.get("exec_mode") or "mt").lower()
    if buy_ask <= 0 or sell_bid <= 0:
        return {
            "gross_bps": 0.0,
            "fee_bps": 0.0,
            "net_bps": 0.0,
            "net_maker_bps": 0.0,
            "exec_depth_u": 0.0,
            "net_profit_exec_u": 0.0,
            "net_profit_10k_u": 0.0,
            "net_profit_target_u": 0.0,
            "target_notional_u": target_u,
        }
    gross_bps = (sell_bid - buy_ask) / buy_ask * 10000.0
    slip = slippage_bps if slippage_bps is not None else (2.0 if is_major else 5.0)
    fee_calc = compute_perp_rt_fee_bps(buy_vid, sell_vid, exec_mode, buy_vol_u, sell_vol_u, prof)
    mode_slip = slip if exec_mode == "taker" else (slip * 0.5 if exec_mode == "mt" else 0.0)
    rt_fee_bps = fee_calc["selected_bps"] + mode_slip
    mk_fee_bps = fee_calc["maker_bps"]
    net_bps = gross_bps - rt_fee_bps
    net_mk_bps = gross_bps - mk_fee_bps
    capped_depth = min(max(exec_depth_u, 0.0), max(target_u, 100_000.0 if is_major else 30_000.0))
    return {
        "gross_bps": round(gross_bps, 2),
        "fee_bps": round(rt_fee_bps, 2),
        "net_bps": round(net_bps, 2),
        "net_maker_bps": round(net_mk_bps, 2),
        "exec_depth_u": round(capped_depth, 0),
        "net_profit_exec_u": round(capped_depth * (net_bps / 10000.0), 2),
        "net_profit_10k_u": round(10_000.0 * (net_bps / 10000.0), 2),
        "net_profit_target_u": round(target_u * (net_bps / 10000.0), 2),
        "target_notional_u": target_u,
    }


def build_feishu_card(alert: dict[str, Any]) -> dict[str, Any]:
    is_crit = alert.get("level") == "critical"
    template = "red" if is_crit else "orange"
    badge = "🔴 紧急强提醒" if is_crit else "🟡 关注级提醒"
    t_str = datetime.now(timezone.utc).astimezone().strftime("%H:%M:%S")

    lines = [
        f"**标的 / 类别**：`{alert['sym']}` · {alert['tier_label']}",
        f"**触发信号**：**{alert['headline']}**（已持续 `{alert['sustained_sec']:.0f}s`）",
        f"**执行路径**：{alert['path_desc']}",
        f"**毛空间 vs 摩擦成本**：毛空间 `{alert['gross_bps']:+.1f} bps` ｜ 全流程手续费+滑点 `-{alert['fee_bps']:.1f} bps`"
        + (f" + 链上Gas `${alert['gas_u']:.2f}`" if alert.get("gas_u", 0) > 0 else ""),
        f"**💰 扣费净收益率**：**`{alert['net_bps']:+.1f} bps`**"
        + (f" *(挂单平仓可达 `{alert['net_maker_bps']:+.1f} bps`)*" if alert.get("net_maker_bps") is not None else ""),
        f"**💵 扣费净利润测算**：\n"
        f"  • 按一档真实可吃深度 (`${alert['exec_depth_u']:,.0f}`)：**净赚 `${alert['net_profit_exec_u']:+,.2f}`**\n"
        f"  • 按标准 `$10,000` 仓位：**净赚 `${alert['net_profit_10k_u']:+,.2f}`**",
    ]
    if alert.get("extra_note"):
        lines.append(f"**补充信息**：{alert['extra_note']}")
    lines.append(f"🔗 [打开实时监控看板查看盘口明细]({_public_base_url()}) · `{t_str}`")

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": template,
            "title": {
                "tag": "plain_text",
                "content": f"{badge}｜{alert['sym']} {alert['kind_label']}（标准$1万净赚 ${alert['net_profit_10k_u']:+,.2f}）",
            },
        },
        "elements": [
            {"tag": "markdown", "content": "\n".join(lines)},
        ],
    }


def _quote_funding_8h_pct(q: dict[str, Any]) -> float | None:
    """Return canonical 8h-normalized funding rate (%) or None when rate or settlement interval is unknown."""
    raw8 = q.get("funding8hPct")
    if raw8 is not None:
        try:
            v8 = float(raw8)
            if math.isfinite(v8):
                return v8
        except Exception:
            pass
    fp = q.get("fundingPct")
    iv = q.get("fundingIntervalH")
    if fp is not None and iv is not None:
        try:
            fp_f, iv_f = float(fp), float(iv)
            if math.isfinite(fp_f) and math.isfinite(iv_f) and 0.0 < iv_f <= 24.0:
                return round(fp_f * (8.0 / iv_f), 4)
        except Exception:
            pass
    return None


def send_feishu_card(card: dict[str, Any], cfg: dict[str, Any] | None = None) -> tuple[bool, str]:
    c = cfg or load_alert_config()
    wh = str(c.get("feishu_webhook_url") or "").strip()
    if wh:
        if not _FEISHU_WEBHOOK_RE.match(wh):
            return False, "webhook_invalid_host"
        try:
            r = httpx.post(wh, json={"msg_type": "interactive", "card": card}, timeout=6.0)
            j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
            if r.status_code == 200 and (j.get("code", 0) == 0):
                return True, "webhook_ok"
            err_msg = str(j.get("msg") or j.get("StatusMessage") or "").strip().replace("\n", " ")[:120]
            suffix = f":{err_msg}" if err_msg else ""
            return False, f"webhook_err:http_{r.status_code}_code_{j.get('code', 'unknown')}{suffix}"
        except Exception as exc:
            return False, f"webhook_exc:{type(exc).__name__}"

    app_id = str(c.get("feishu_app_id") or "").strip()
    app_secret = str(c.get("feishu_app_secret") or "").strip()
    recv_id = str(c.get("feishu_receive_id") or "").strip()
    recv_type = str(c.get("feishu_receive_id_type") or "open_id").strip()
    if app_id and app_secret and recv_id:
        try:
            now = time.time()
            tok = _TENANT_TOKEN_CACHE["token"]
            if not tok or now >= _TENANT_TOKEN_CACHE["exp"]:
                tr = httpx.post(
                    "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
                    json={"app_id": app_id, "app_secret": app_secret},
                    timeout=6.0,
                ).json()
                tok = tr.get("tenant_access_token") or ""
                if not tok:
                    tmsg = str(tr.get("msg") or "").strip()[:100]
                    return False, f"token_err:{tr.get('code', 'unknown')}{(':' + tmsg) if tmsg else ''}"
                _TENANT_TOKEN_CACHE["token"] = tok
                _TENANT_TOKEN_CACHE["exp"] = now + float(tr.get("expire", 7000)) - 300

            mr = httpx.post(
                f"https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type={recv_type}",
                headers={"Authorization": f"Bearer {tok}"},
                json={"receive_id": recv_id, "msg_type": "interactive", "content": json.dumps(card, ensure_ascii=False)},
                timeout=6.0,
            ).json()
            if mr.get("code") == 0:
                return True, "app_bot_ok"
            mmsg = str(mr.get("msg") or "").strip()[:100]
            return False, f"app_bot_err:{mr.get('code', 'unknown')}{(':' + mmsg) if mmsg else ''}"
        except Exception as exc:
            return False, f"app_bot_exc:{type(exc).__name__}"

    return False, "no_feishu_channel_configured"


def evaluate_market_alerts(
    all_perp: dict[str, dict[str, Any]],
    all_spot: dict[str, dict[str, Any]],
    watchlist: list[str],
    stable_meta: dict[str, dict[str, Any]],
    core_syms: set[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Evaluate all 4 tiers, compute after-fee net profits, update stablecoin monitor & push Feishu alerts."""
    cfg = load_alert_config()
    tiers_cfg = cfg["tiers"]
    usdt_usd = _get_usdt_usd_rate(all_spot)
    now_mono = time.monotonic()
    now_epoch = time.time()
    req_pos = bool(cfg.get("require_positive_net_profit", True))
    min_net_10k = float(cfg.get("min_net_profit_10k_u", 5.0))
    cooldown = float(cfg.get("cooldown_sec", 1200.0))

    stable_rows: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    # -----------------------------------------------------------------------
    # TIER 1 & TIER 2: Stablecoins (USD-normalized spread + peg deviation)
    # -----------------------------------------------------------------------
    for sym, meta in stable_meta.items():
        is_t1 = sym in TIER1_STABLES
        tcfg = tiers_cfg["tier1_stable"] if is_t1 else tiers_cfg["tier2_stable"]
        min_vol = float(tcfg.get("min_vol_u", 30_000.0))
        min_dep = float(tcfg.get("min_depth_u", 5_000.0))
        sustain_req = float(tcfg.get("sustain_sec", 15.0))

        qmap = dict(all_perp.get(sym) or {})
        qmap.update(all_spot.get(sym) or {})
        now_ms_st = int(now_epoch * 1000)
        valid: dict[str, tuple[dict[str, Any], float, float, float]] = {}
        for vid, q in qmap.items():
            fts = int(_f(q.get("fetchedAtMs"), 0.0))
            if fts > 0 and (now_ms_st - fts) > 300_000:
                continue
            lp, bp, ap = _normalize_stable_quote_usd(sym, vid, q, usdt_usd)
            if 0.80 <= lp <= 1.20 and _f(q.get("vol24hU")) >= 1_000.0:
                valid[vid] = (q, lp, bp, ap)
        if not valid:
            continue

        # Executable stablecoin pool: strictly real BBO CEX venues only (exclude synthetic DEX / non-BBO, R5)
        real_liq = {
            vid: tup
            for vid, tup in valid.items()
            if vid not in DEX_VENUES
            and not tup[0].get("isSyntheticQuote")
            and bool(tup[0].get("hasRealBbo", False))
            and str(tup[0].get("quoteQuality") or "ok") == "ok"
            and _f(tup[0].get("vol24hU")) >= min_vol
            and min(_f(tup[0].get("bidDepthU"), 0.0), _f(tup[0].get("askDepthU"), 0.0)) >= min_dep
        }
        use_pool = real_liq if real_liq else valid

        w_num, w_den, tot_vol = 0.0, 0.0, 0.0
        for vid, (q, _, _, _) in valid.items():
            tot_vol += _f(q.get("vol24hU"))

        min_ask, ask_v, ask_dep = float("inf"), "", 0.0
        max_bid, bid_v, bid_dep = -1.0, "", 0.0
        low_px, low_v, high_px, high_v = float("inf"), "", -1.0, ""

        for vid, (q, lp, bp, ap) in use_pool.items():
            vol = max(_f(q.get("vol24hU")), 1.0)
            w_num += lp * vol
            w_den += vol
            if lp < low_px:
                low_px, low_v = lp, vid
            if lp > high_px:
                high_px, high_v = lp, vid

        # Cross-venue executable spread strictly computed on real_liq (both legs real BBO)
        for vid, (q, lp, bp, ap) in real_liq.items():
            if 0 < ap < min_ask:
                min_ask, ask_v, ask_dep = ap, vid, _f(q.get("askDepthU"), 0.0)
            if bp > max_bid:
                max_bid, bid_v, bid_dep = bp, vid, _f(q.get("bidDepthU"), 0.0)

        vwap_usd = (w_num / w_den) if w_den > 0 else 1.0
        peg_dev_bps = round((vwap_usd - 1.0) * 10000.0, 1)
        has_real_pair = 0 < min_ask < float("inf") and max_bid > 0 and len(real_liq) >= 2 and ask_v != bid_v
        exec_spread_bps = round((max_bid - min_ask) / min_ask * 10000.0, 1) if has_real_pair else 0.0
        fee_bps = STABLE_FEE_BPS.get(ask_v, 2.0) + STABLE_FEE_BPS.get(bid_v, 2.0) if has_real_pair else 2.0
        gas_u = _chain_gas_usd(ask_v, bid_v) if has_real_pair else 0.0
        net_bps = round(exec_spread_bps - fee_bps, 1) if has_real_pair else 0.0
        exec_dep_u = round(min(max(min(ask_dep, bid_dep), 5_000.0), 50_000.0), 0) if has_real_pair else 0.0
        net_exec_u = round(exec_dep_u * (net_bps / 10000.0) - gas_u, 2) if has_real_pair else 0.0
        net_10k_u = round(10_000.0 * (net_bps / 10000.0) - gas_u, 2) if has_real_pair else 0.0

        # Threshold evaluation
        if is_t1:
            sp_warn, sp_crit = float(tcfg["spread_warn_bps"]), float(tcfg["spread_crit_bps"])
        else:
            sp_warn = float(tcfg["cex_spread_warn_bps"])
            sp_crit = float(tcfg["cex_spread_crit_bps"])
        pg_warn, pg_crit = float(tcfg["peg_warn_bps"]), float(tcfg["peg_crit_bps"])

        ui_level = "ok"
        reasons: list[str] = []

        # 1) Peg deviation check (requires at least 1 real CEX BBO venue so synthetic DEX cannot trigger false depeg)
        if abs(peg_dev_bps) >= pg_warn and len(real_liq) >= 1:
            p_lvl = "critical" if abs(peg_dev_bps) >= pg_crit else "warn"
            ui_level = p_lvl
            reasons.append(f"USD锚定偏离 {peg_dev_bps:+.1f}bp")
            repeg_fee = STABLE_FEE_BPS.get(low_v if peg_dev_bps < 0 else high_v, 1.5)
            repeg_net_bps = round(abs(peg_dev_bps) - repeg_fee, 1)
            repeg_10k_u = round(10_000.0 * (repeg_net_bps / 10000.0), 2)
            akey = f"STABLE_PEG:{sym}"
            seen_keys.add(akey)
            cand = {
                "key": akey,
                "sym": sym,
                "tier": "tier1_stable" if is_t1 else "tier2_stable",
                "tier_label": tcfg["label"],
                "kind": "depeg",
                "kind_label": "锚定偏离预警",
                "level": p_lvl,
                "headline": f"全网USD均价 {vwap_usd:.5f}（偏离 $1.0000 达 {peg_dev_bps:+.1f} bps）",
                "path_desc": f"最低 `{VENUE_NAMES.get(low_v, low_v)}` `{low_px:.5f}` ｜ 最高 `{VENUE_NAMES.get(high_v, high_v)}` `{high_px:.5f}`",
                "gross_bps": abs(peg_dev_bps),
                "fee_bps": repeg_fee,
                "gas_u": 0.0,
                "net_bps": repeg_net_bps,
                "net_maker_bps": None,
                "exec_depth_u": 10_000.0,
                "net_profit_exec_u": repeg_10k_u,
                "net_profit_10k_u": repeg_10k_u,
                "sustain_req": sustain_req,
                "extra_note": f"若回归 $1.0000 锚定值，每 $10,000 仓位扣单边手续费后潜在回归净空间 `${repeg_10k_u:+,.2f}`（USDT/USD 基准 `{usdt_usd:.5f}`）",
            }
            candidates.append(cand)

        # 2) Cross-venue executable spread check (strictly requires >=2 real BBO venues, R5)
        if has_real_pair and exec_spread_bps >= sp_warn and (not req_pos or (net_bps > 0 and net_10k_u >= min_net_10k)):
            s_lvl = "critical" if exec_spread_bps >= sp_crit else "warn"
            if s_lvl == "critical" or ui_level == "ok":
                ui_level = s_lvl
            reasons.append(f"跨所净利 +{net_bps:.1f}bp")
            akey = f"STABLE_ARB:{sym}"
            seen_keys.add(akey)
            candidates.append(
                {
                    "key": akey,
                    "sym": sym,
                    "tier": "tier1_stable" if is_t1 else "tier2_stable",
                    "tier_label": tcfg["label"],
                    "kind": "stable_arb",
                    "kind_label": "稳定币跨所搬砖",
                    "level": s_lvl,
                    "headline": f"跨所可吃毛差 +{exec_spread_bps:.1f} bps → 扣费净赚 +{net_bps:.1f} bps",
                    "path_desc": f"买入 `{VENUE_NAMES.get(ask_v, ask_v)}` Ask1 `{min_ask:.5f}` → 卖出 `{VENUE_NAMES.get(bid_v, bid_v)}` Bid1 `{max_bid:.5f}`",
                    "gross_bps": exec_spread_bps,
                    "fee_bps": fee_bps,
                    "gas_u": gas_u,
                    "net_bps": net_bps,
                    "net_maker_bps": None,
                    "exec_depth_u": exec_dep_u,
                    "net_profit_exec_u": net_exec_u,
                    "net_profit_10k_u": net_10k_u,
                    "sustain_req": sustain_req,
                    "extra_note": f"已按实时 USDT/USD (`{usdt_usd:.5f}`) 统一美金口径剔除伪差价",
                }
            )

        stable_rows.append(
            {
                "sym": sym,
                "name": meta["name"],
                "featured": meta["featured"],
                "vwap": round(vwap_usd, 5),
                "peg_dev_bps": peg_dev_bps,
                "spread_bps": exec_spread_bps,
                "exec_spread_bps": exec_spread_bps,
                "fee_bps": round(fee_bps, 1),
                "net_bps": net_bps,
                "net_profit_10k_u": net_10k_u,
                "net_profit_exec_u": net_exec_u,
                "low_venue": VENUE_NAMES.get(ask_v or low_v, ask_v or low_v),
                "low_px": round(min_ask if min_ask < float("inf") else low_px, 5),
                "high_venue": VENUE_NAMES.get(bid_v or high_v, bid_v or high_v),
                "high_px": round(max_bid if max_bid > 0 else high_px, 5),
                "vol24hU": tot_vol,
                "venue_count": len(valid),
                "level": ui_level,
                "reason": " · ".join(reasons),
            }
        )

    lvl_ord = {"critical": 0, "warn": 1, "ok": 2}
    stable_rows.sort(key=lambda x: (lvl_ord.get(x["level"], 2), 0 if x["featured"] else 1, -x["vol24hU"]))

    # -----------------------------------------------------------------------
    # TIER 3 (Majors) & TIER 4 (Core + Watchlist + Top 150 Active Altcoins)
    # -----------------------------------------------------------------------
    vol_rank: list[tuple[float, str]] = []
    for sym, pm in all_perp.items():
        if sym in ALL_STABLES:
            continue
        v_tot = sum(_f(q.get("vol24hU")) for vid, q in pm.items() if vid not in DEX_VENUES and vid != "coinbase")
        if v_tot > 0:
            vol_rank.append((v_tot, sym))
    vol_rank.sort(reverse=True)
    monitored_non_stables = set(MAJORS) | set(core_syms) | set(watchlist) | {s for _, s in vol_rank[:150]}

    for sym in monitored_non_stables:
        if sym in ALL_STABLES:
            continue
        is_maj = sym in MAJORS
        tcfg = tiers_cfg["tier3_major"] if is_maj else tiers_cfg["tier4_alt"]
        min_vol = float(tcfg.get("min_vol_u", 0.0 if is_maj else 500_000.0))
        min_dep = float(tcfg.get("min_depth_u", 30_000.0 if is_maj else 3_000.0))
        sustain_req = float(tcfg.get("sustain_sec", 15.0 if is_maj else 25.0))
        slip = float(tcfg.get("slippage_bps", 2.0 if is_maj else 5.0))

        pm_raw = all_perp.get(sym) or {}
        sm = all_spot.get(sym) or {}
        from quant_hub.api.live_radar import filter_consistent_perp_venues
        perp_vids = tuple(vid for vid in pm_raw.keys() if vid not in DEX_VENUES and vid != "coinbase")
        pm, _ = filter_consistent_perp_venues(pm_raw, perp_vids)
        now_ms_al = int(now_epoch * 1000)
        valid_p = {
            vid: q
            for vid, q in pm.items()
            if vid not in DEX_VENUES
            and vid != "coinbase"
            and not q.get("assetMismatch")
            and str(q.get("quoteQuality") or "ok") == "ok"
            and bool(q.get("hasRealBbo", False))
            and not (q.get("sourceTradeMs") and (now_ms_al - int(q["sourceTradeMs"])) > 300_000)
            and _f(q.get("last")) > 0
            and _f(q.get("vol24hU")) >= min_vol
            and min(_f(q.get("bidDepthU")), _f(q.get("askDepthU"))) >= min_dep
        }
        if len(valid_p) >= 2:
            from quant_hub.api.fee_profile import compute_perp_rt_fee_bps, load_fee_profile

            fee_prof = load_fee_profile()
            usdc_usdt = _get_usdc_usdt_rate(all_spot)
            usdc_vids = {"hyperliquid", "dydx", "deribit"}
            asks = [(_f(q.get("ask")) * (usdc_usdt if vid in usdc_vids else 1.0), vid) for vid, q in valid_p.items() if _f(q.get("ask")) > 0]
            bids = [(_f(q.get("bid")) * (usdc_usdt if vid in usdc_vids else 1.0), vid) for vid, q in valid_p.items() if _f(q.get("bid")) > 0]
            if not asks or not bids:
                continue
            min_a, av = min(asks)
            max_b, bv = max(bids)
            if av != bv and min_a > 0:
                ts_a = valid_p[av].get("sourceTradeMs")
                ts_b = valid_p[bv].get("sourceTradeMs")
                if ts_a and ts_b and abs(int(ts_a) - int(ts_b)) > 120_000:
                    continue
                edep = min(_f(valid_p[av].get("askDepthU")), _f(valid_p[bv].get("bidDepthU")))
                net_info = compute_perp_roundtrip_net(
                    av, bv, min_a, max_b, edep, is_maj, slip,
                    profile=fee_prof,
                    buy_vol_u=_f(valid_p[av].get("vol24hU")),
                    sell_vol_u=_f(valid_p[bv].get("vol24hU")),
                )
                sp_w, sp_c = float(tcfg["spread_warn_bps"]), float(tcfg["spread_crit_bps"])
                if net_info["gross_bps"] >= sp_w and (not req_pos or (net_info["net_bps"] > 0 and net_info["net_profit_10k_u"] >= min_net_10k)):
                    lvl = "critical" if net_info["gross_bps"] >= sp_c else "warn"
                    akey = f"PERP_ARB:{sym}"
                    seen_keys.add(akey)
                    f_b = _quote_funding_8h_pct(valid_p[bv])
                    f_a = _quote_funding_8h_pct(valid_p[av])
                    f_bonus_txt = f"；8h顺向费率差 `{f_b - f_a:+.4f}%`" if (f_b is not None and f_a is not None) else ""
                    tgt_u = float(net_info.get("target_notional_u") or 100_000.0)
                    ref_p_mid = (min_a + max_b) * 0.5
                    aligned_sp = [
                        svid for svid, sq in sm.items()
                        if not sq.get("assetMismatch")
                        and _f(sq.get("last")) > 0
                        and 0.75 <= (_f(sq.get("last")) / ref_p_mid) <= 1.33
                    ]
                    has_sp_anchor = any(svid in ("binance", "okx", "bybit", "bitget", "mexc") for svid in aligned_sp) or len(aligned_sp) >= 2
                    iso_prefix = "🟠 [孤立盘·无现货锚] " if not has_sp_anchor else ""
                    iso_note = "；⚠️ 全网无公开现货锚(各所自编指数)，无费率强制压平机制，仅宜低倍做波段回归" if not has_sp_anchor else ""
                    candidates.append(
                        {
                            "key": akey,
                            "sym": sym,
                            "tier": "tier3_major" if is_maj else "tier4_alt",
                            "tier_label": tcfg["label"],
                            "kind": "perp_arb",
                            "kind_label": "孤立盘均值回归(无现货锚)" if not has_sp_anchor else "跨所合约套利",
                            "level": lvl,
                            "headline": f"{iso_prefix}跨所可吃毛差 +{net_info['gross_bps']:.1f} bps → 扣VIP费净赚 +{net_info['net_bps']:.1f} bps",
                            "path_desc": f"做多 `{VENUE_NAMES.get(av, av)}` Ask1 `{min_a:g}` → 做空 `{VENUE_NAMES.get(bv, bv)}` Bid1 `{max_b:g}`",
                            "gross_bps": net_info["gross_bps"],
                            "fee_bps": net_info["fee_bps"],
                            "gas_u": 0.0,
                            "net_bps": net_info["net_bps"],
                            "net_maker_bps": net_info["net_maker_bps"],
                            "exec_depth_u": net_info["exec_depth_u"],
                            "net_profit_exec_u": net_info["net_profit_exec_u"],
                            "net_profit_10k_u": net_info["net_profit_10k_u"],
                            "net_profit_target_u": net_info["net_profit_target_u"],
                            "sustain_req": sustain_req,
                            "extra_note": f"按已配 VIP 费率({fee_prof.get('exec_mode','mt').upper()})及目标 `${tgt_u:,.0f}` 测算净赚 `${net_info['net_profit_target_u']:+,.0f}`{f_bonus_txt}{iso_note}",
                        }
                    )

            # Extreme Funding Rate Arbitrage check (strictly 8h-normalized funding rates only, R1)
            f_items = []
            for vid, q in valid_p.items():
                f8 = _quote_funding_8h_pct(q)
                if f8 is not None:
                    f_items.append((f8, vid))
            if len(f_items) >= 2:
                min_f, fl_v = min(f_items)
                max_f, fs_v = max(f_items)
                f_diff_pct = max_f - min_f
                fw, fc = float(tcfg["fund_warn_pct"]), float(tcfg["fund_crit_pct"])
                if f_diff_pct >= fw and fl_v != fs_v:
                    f_bps_8h = f_diff_pct * 100.0
                    f_rt = compute_perp_rt_fee_bps(
                        fl_v, fs_v, fee_prof.get("exec_mode", "mt"),
                        _f(valid_p[fl_v].get("vol24hU")), _f(valid_p[fs_v].get("vol24hU")), fee_prof,
                    )
                    rt_fee = f_rt["selected_bps"] + (slip * 0.5 if fee_prof.get("exec_mode", "mt") != "maker" else 0.0)
                    net_24h_bps = round(f_bps_8h * 3.0 - rt_fee, 1)
                    net_24h_10k = round(10_000.0 * (net_24h_bps / 10000.0), 2)
                    edep = min(_f(valid_p[fl_v].get("askDepthU")), _f(valid_p[fs_v].get("bidDepthU")), 30_000.0)
                    if not req_pos or net_24h_10k >= min_net_10k:
                        lvl = "critical" if f_diff_pct >= fc else "warn"
                        akey = f"FUND_ARB:{sym}"
                        seen_keys.add(akey)
                        be_cnt = math.ceil(rt_fee / max(f_bps_8h, 0.1))
                        candidates.append(
                            {
                                "key": akey,
                                "sym": sym,
                                "tier": "tier3_major" if is_maj else "tier4_alt",
                                "tier_label": tcfg["label"],
                                "kind": "funding_arb",
                                "kind_label": "资金费率套利",
                                "level": lvl,
                                "headline": f"跨所折算8h费率差 +{f_diff_pct:.4f}%（年化 {f_diff_pct*3*365:.0f}%，{be_cnt}次结算回本）",
                                "path_desc": f"做多 `{VENUE_NAMES.get(fl_v, fl_v)}` (8h折 `{min_f:+.4f}%`) + 做空 `{VENUE_NAMES.get(fs_v, fs_v)}` (8h折 `{max_f:+.4f}%`)",
                                "gross_bps": round(f_bps_8h * 3.0, 1),
                                "fee_bps": round(rt_fee, 1),
                                "gas_u": 0.0,
                                "net_bps": net_24h_bps,
                                "net_maker_bps": None,
                                "exec_depth_u": round(edep, 0),
                                "net_profit_exec_u": round(edep * (net_24h_bps / 10000.0), 2),
                                "net_profit_10k_u": net_24h_10k,
                                "sustain_req": sustain_req,
                                "extra_note": f"已按各所真实结算周期折算8h基准及VIP费率测算；次日起每$1万每天净收 `+${f_bps_8h*3.0:,.1f}`",
                            }
                        )

        # Same-venue Perp-Spot Positive Basis (Cash-and-Carry: Buy Spot Ask1 + Short Perp Bid1)
        from quant_hub.api.fee_profile import compute_basis_rt_fee_bps, load_fee_profile as _lfp_b
        _b_prof = _lfp_b()
        for bvid in ("binance", "okx", "bybit", "bitget", "mexc", "gate"):
            if (
                bvid in valid_p
                and bvid in sm
                and bool(sm[bvid].get("hasRealBbo", False))
                and str(sm[bvid].get("quoteQuality") or "ok") == "ok"
                and not sm[bvid].get("assetMismatch")
                and _f(sm[bvid].get("ask")) > 0
                and _f(valid_p[bvid].get("bid")) > 0
            ):
                sp_ask = _f(sm[bvid]["ask"])
                pp_bid = _f(valid_p[bvid]["bid"])
                b_gross = (pp_bid - sp_ask) / sp_ask * 10000.0
                bw, bc = float(tcfg["basis_warn_bps"]), float(tcfg["basis_crit_bps"])
                if b_gross >= bw:
                    bf_info = compute_basis_rt_fee_bps(bvid, _b_prof.get("exec_mode", "mt"), _b_prof)
                    rt_b_fee = bf_info["selected_bps"] + (slip * 0.5 if _b_prof.get("exec_mode", "mt") != "maker" else 0.0)
                    net_b_bps = round(b_gross - rt_b_fee, 1)
                    net_b_10k = round(10_000.0 * (net_b_bps / 10000.0), 2)
                    edep = min(_f(sm[bvid].get("askDepthU"), 10_000), _f(valid_p[bvid].get("bidDepthU"), 10_000), 30_000.0)
                    if not req_pos or (net_b_bps > 0 and net_b_10k >= min_net_10k):
                        lvl = "critical" if b_gross >= bc else "warn"
                        akey = f"BASIS_ARB:{sym}:{bvid}"
                        seen_keys.add(akey)
                        candidates.append(
                            {
                                "key": akey,
                                "sym": sym,
                                "tier": "tier3_major" if is_maj else "tier4_alt",
                                "tier_label": tcfg["label"],
                                "kind": "basis_arb",
                                "kind_label": "同所期现正套",
                                "level": lvl,
                                "headline": f"{VENUE_NAMES.get(bvid, bvid)} 期现溢价 +{b_gross:.1f} bps → 扣VIP费净赚 +{net_b_bps:.1f} bps",
                                "path_desc": f"`{VENUE_NAMES.get(bvid, bvid)}` 买入现货 `{sp_ask:g}` + 做空永续 `{pp_bid:g}`",
                                "gross_bps": round(b_gross, 1),
                                "fee_bps": round(rt_b_fee, 1),
                                "gas_u": 0.0,
                                "net_bps": net_b_bps,
                                "net_maker_bps": round(b_gross - bf_info["maker_bps"], 1),
                                "exec_depth_u": round(edep, 0),
                                "net_profit_exec_u": round(edep * (net_b_bps / 10000.0), 2),
                                "net_profit_10k_u": net_b_10k,
                                "sustain_req": sustain_req,
                                "extra_note": "同所无提币风险，已按用户配置的现货+永续VIP费率测算",
                            }
                        )
                        break

    # -----------------------------------------------------------------------
    # Sustained-Duration Tracking & Cooldown-Deduplicated Feishu Dispatch
    # -----------------------------------------------------------------------
    active_out: list[dict[str, Any]] = []
    to_push: list[dict[str, Any]] = []

    with _STATE_LOCK:
        _ensure_sent_history_loaded_locked()
        for k in list(_SUSTAIN_START.keys()):
            if k.startswith(_OI_ALERT_PREFIXES):
                continue
            if k not in seen_keys:
                del _SUSTAIN_START[k]

        in_warmup = (now_mono - _PROCESS_START_MONO) < _STARTUP_SILENCE_SEC
        for c in candidates:
            k = c["key"]
            if k not in _SUSTAIN_START:
                _SUSTAIN_START[k] = now_mono
            sustained = max(2.5, now_mono - _SUSTAIN_START[k])
            c["sustained_sec"] = round(sustained, 1)
            c["confirmed"] = sustained >= c["sustain_req"]
            active_out.append(c)

            if c["confirmed"] and not in_warmup and cfg.get("enabled", True):
                if now_mono < _FAIL_BACKOFF_UNTIL.get(k, 0.0):
                    continue
                inflight_t = _INFLIGHT_PUSH_KEYS.get(k, 0.0)
                if inflight_t and (now_mono - inflight_t) < 45.0:
                    continue
                prev = _SENT_HISTORY.get(k)
                should_send = False
                if prev is None:
                    should_send = True
                else:
                    last_t, last_lvl = prev
                    if (now_epoch - last_t) >= cooldown:
                        should_send = True
                    elif last_lvl == "warn" and c["level"] == "critical":
                        should_send = True  # Immediate escalation!
                if should_send:
                    # Do NOT stamp _SENT_HISTORY before send succeeds; worker stamps only on ok=True (隐患 C)
                    to_push.append(c)

        active_out.sort(key=lambda x: (0 if x["level"] == "critical" else 1, -x["net_profit_10k_u"]))
        _RECENT_ALERTS[:] = active_out[:30]

    for alert_item in to_push[:3]:
        _enqueue_feishu_push(
            alert_item["key"],
            alert_item["level"],
            build_feishu_card(alert_item),
            cfg,
            f"net_10k=${alert_item['net_profit_10k_u']:.2f}",
        )

    return stable_rows, active_out[:25]


def get_active_alerts() -> list[dict[str, Any]]:
    with _STATE_LOCK:
        return list(_RECENT_ALERTS)


_RECENT_OI_ALERTS: list[dict[str, Any]] = []


def build_oi_feishu_card(alert: dict[str, Any]) -> dict[str, Any]:
    from urllib.parse import quote

    is_crit = alert.get("level") == "critical"
    template = "red" if is_crit else "orange"
    badge = "🔴 合约 OI 高危异动" if is_crit else "🟡 合约 OI 异动关注"
    t_str = datetime.now(timezone.utc).astimezone().strftime("%H:%M:%S")
    sym = alert["sym"]
    ratio = alert.get("oi_ratio_pct")
    ratio_text = f"{ratio:.1f}%" if ratio is not None else "无数据"
    mb = alert.get("max_basis_bps")
    basis_txt = f"`{mb:+.0f} bps`（`{mb/100:+.2f}%`）" if mb is not None else "`无基准`"
    b_desc = f" · {alert['basis_desc']}" if alert.get("basis_desc") else ""
    min_f = alert.get("min_funding_pct")
    max_f = alert.get("max_funding_pct")
    f_txt = f"`{min_f:+.4f}% ~ {max_f:+.4f}%`" if (min_f is not None and max_f is not None) else "`—`"
    lines = [
        f"**异动标的**：`{sym}` ｜ 现价 `${alert.get('price', 0):g}`（24h `{alert.get('chg_24h_pct', 0):+.1f}%`）",
        f"**触发信号**：**{alert['headline']}**",
        f"**持仓占比（单边 OI）**：已覆盖交易所 OI `{alert.get('oi_coin_fmt', '无数据')}`（`${alert.get('oi_usd', 0)/1e6:,.2f}M`）÷ 有效流通 `{alert.get('circ_fmt', '—')}` = **`{ratio_text}`**",
        f"**分所 OI 分布**：{alert.get('venue_breakdown_txt', '—')}",
        f"**基差与资金费率**：最大价差 {basis_txt}{b_desc} ｜ 当期费率区间 {f_txt}",
    ]
    if alert.get("oi_chg_1h_pct") is not None:
        m1 = alert.get("oi_chg_1h_meta") or {}
        excl_nm = m1.get("excluded_major_names") or []
        excl_s = f" · 不含{'/'.join(excl_nm)}" if excl_nm else ""
        m_txt = f"（实测 {m1.get('actual_minutes')}m · {m1.get('common_venue_count')}/{m1.get('total_venue_count')}所 · 覆盖 {m1.get('oi_coverage_pct')}%{excl_s}）" if m1 else ""
        lines.append(f"**1h 持仓变化**：`{alert['oi_chg_1h_pct']:+.1f}%`{m_txt}")
    if alert.get("dw_warning"):
        lines.append(f"**🚧 充提通道警告**：{alert['dw_warning']}")
    if alert.get("extra_note"):
        lines.append(f"**核验提示**：{alert['extra_note']}")
    lines.append(f"🔗 [打开 OI 异动监控详情页]({_public_base_url()}#coin={quote(sym, safe='')}) · `{t_str}`")
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": template,
            "title": {"tag": "plain_text", "content": f"{badge}｜{sym} {alert['kind_label']}"},
        },
        "elements": [{"tag": "markdown", "content": "\n".join(lines)}],
    }


def _clear_oi_alert_runtime_state() -> None:
    with _STATE_LOCK:
        _RECENT_OI_ALERTS.clear()
        for k in list(_SUSTAIN_START.keys()):
            if k.startswith(_OI_ALERT_PREFIXES):
                del _SUSTAIN_START[k]


def evaluate_oi_anomaly_alerts(overview_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Evaluate OI/Circulating Ratio, Extreme Basis + Positive Funding Trap, and High-OI Capitulation Drop."""
    cfg = load_alert_config()
    ocfg = cfg.get("oi_anomaly") or DEFAULT_ALERT_CONFIG["oi_anomaly"]
    if not cfg.get("enabled", True) or not ocfg.get("enabled", True):
        _clear_oi_alert_runtime_state()
        return []

    oi_w = float(ocfg.get("oi_ratio_warn_pct", 50.0))
    oi_c = float(ocfg.get("oi_ratio_crit_pct", 80.0))
    bs_w = float(ocfg.get("basis_warn_bps", 500.0))
    bs_c = float(ocfg.get("basis_crit_bps", 1500.0))
    dr_w = float(ocfg.get("oi_drop_1h_warn_pct", 12.0))
    dr_c = float(ocfg.get("oi_drop_1h_crit_pct", 22.0))
    min_oi_u = float(ocfg.get("min_oi_usd", 2_000_000.0))
    sustain_req = float(ocfg.get("sustain_sec", 30.0))
    cooldown = float(cfg.get("cooldown_sec", 1200.0))

    now_mono = time.monotonic()
    now_epoch = time.time()
    candidates: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    def _fmt_num(v: float) -> str:
        if v >= 1e9:
            return f"{v/1e9:.2f}B"
        if v >= 1e6:
            return f"{v/1e6:.2f}M"
        if v >= 1e3:
            return f"{v/1e3:.1f}K"
        return f"{v:.1f}"

    for r in overview_rows:
        sym = str(r.get("sym") or "")
        if not sym or sym in ALL_STABLES or sym in MAJORS:
            continue
        oi_usd = _f(r.get("total_oi_usd"))
        oi_coin = _f(r.get("total_oi_coin"))
        eff_circ = _f(r.get("effective_circ_supply"))
        oi_ratio = r.get("oi_to_circ_pct")
        raw_mb = r.get("max_basis_bps")
        max_basis = float(raw_mb) if raw_mb is not None else None
        basis_mode = str(r.get("basis_mode") or "none")
        basis_desc = str(r.get("basis_desc") or "")
        pos_prem_pos_fund = bool(r.get("pos_premium_pos_funding"))
        min_f = r.get("min_funding_pct")
        max_f = r.get("max_funding_pct")
        oi_chg_1h = r.get("oi_chg_1h_pct")
        oi_chg_1h_meta = r.get("oi_chg_1h_meta")
        is_hf = bool(r.get("is_high_freq"))
        if oi_usd < min_oi_u and not is_hf:
            continue

        top_vs = r.get("venue_oi_list") or []
        v_txt = " / ".join(f"{x['name']} ${x['oi_usd']/1e6:.1f}M ({x['share_pct']:.0f}%)" for x in top_vs[:4]) or "—"
        dw_s = r.get("dw_summary") or {}
        dw_parts = []
        if not r.get("is_stock_rwa") and not r.get("asset_identity_conflict"):
            if dw_s.get("severe_wd_blocked") and dw_s.get("closed_withdraw_list"):
                dw_parts.append("多所提现暂停: " + ", ".join(dw_s["closed_withdraw_list"][:4]))
            if dw_s.get("severe_dep_blocked") and dw_s.get("closed_deposit_list"):
                dw_parts.append("多所充值暂停: " + ", ".join(dw_s["closed_deposit_list"][:4]))
        base_meta = {
            "sym": sym,
            "price": _f(r.get("fair_price")),
            "chg_24h_pct": _f(r.get("chg_24h_pct")),
            "oi_usd": oi_usd,
            "oi_coin_fmt": ("≈ " if any(v.get("oi_coin_estimated") for v in top_vs) else "") + f"{_fmt_num(oi_coin)} {sym}",
            "circ_fmt": f"{_fmt_num(eff_circ)} {sym}" if eff_circ > 0 else "无数据",
            "oi_ratio_pct": float(oi_ratio) if oi_ratio is not None else None,
            "venue_breakdown_txt": v_txt,
            "max_basis_bps": max_basis,
            "basis_mode": basis_mode,
            "basis_desc": basis_desc,
            "min_funding_pct": min_f,
            "max_funding_pct": max_f,
            "oi_chg_1h_pct": oi_chg_1h,
            "oi_chg_1h_meta": oi_chg_1h_meta,
            "dw_warning": " ｜ ".join(dw_parts),
        }

        oi_partial_missing = bool(r.get("oi_partial_missing"))
        basis_ref_only = bool(r.get("basis_reference_only"))

        # 1. OI / Circulating Supply >= 50% / 80% (M5: suppress on partial missing total)
        if not oi_partial_missing and oi_ratio is not None and oi_ratio >= oi_w:
            lvl = "critical" if oi_ratio >= oi_c else "warn"
            akey = f"OI_RATIO:{sym}"
            seen_keys.add(akey)
            extra = "全网单边合约名义持仓相对流通规模偏高，请结合现货深度、指数成分与充提通道状态综合评估风险。"
            if pos_prem_pos_fund:
                extra = "⚠️ 高 OI/流通占比 + 期现正溢价 + 触发合约腿当期正资金费率，请核对买一卖一深度与交割周期。"
            candidates.append(
                {
                    **base_meta,
                    "key": akey,
                    "kind": "oi_circ_surge",
                    "kind_label": f"OI/流通 {oi_ratio:.0f}%",
                    "level": lvl,
                    "headline": f"全网单边合约 OI 达有效流通量 {oi_ratio:.1f}%（超 {oi_c if lvl=='critical' else oi_w:.0f}% 阈值）",
                    "extra_note": extra,
                }
            )

        # 2. High-OI 1h Sharp Drop (M4/M5: suppress when coverage < 50% or row has missing venues)
        cov_ok = (oi_chg_1h_meta is None) or (float(oi_chg_1h_meta.get("oi_coverage_pct", 100.0)) >= 50.0)
        if not oi_partial_missing and oi_chg_1h is not None and cov_ok and oi_chg_1h <= -dr_w and ((oi_ratio is not None and oi_ratio >= 40.0) or is_hf):
            lvl = "critical" if oi_chg_1h <= -dr_c else "warn"
            akey = f"OI_CAPITULATION:{sym}"
            seen_keys.add(akey)
            candidates.append(
                {
                    **base_meta,
                    "key": akey,
                    "kind": "oi_capitulation_drop",
                    "kind_label": f"1h OI {oi_chg_1h:.1f}%",
                    "level": lvl,
                    "headline": f"1小时共同覆盖交易所单边 OI 下降 {oi_chg_1h:.1f}%",
                    "extra_note": "请核对实测时间间隔、共同覆盖所比例与价格/基差同步变化，区分真实平仓与单所数据缺口。",
                }
            )

        # 3. Extreme Basis (M1: only transferable primary basis, never isolated closed-D/W island spots or reference-only)
        if max_basis is not None and not basis_ref_only and abs(max_basis) >= bs_w:
            lvl = "critical" if abs(max_basis) >= bs_c else "warn"
            akey = f"OI_BASIS:{sym}"
            seen_keys.add(akey)
            mode_lbl = "跨所合约价差" if basis_mode == "cross_perp" else ("期现正溢价" if max_basis >= 0 else "期现折价")
            trap_flag = "（触发合约腿当期正费率）" if pos_prem_pos_fund else ""
            candidates.append(
                {
                    **base_meta,
                    "key": akey,
                    "kind": "basis_funding_trap",
                    "kind_label": f"{mode_lbl} {max_basis/100:+.1f}%",
                    "level": lvl,
                    "headline": f"{mode_lbl}达 {max_basis:+.0f} bps（{max_basis/100:+.2f}% · {basis_desc}）{trap_flag}",
                    "extra_note": "请核对详情页「触发两腿盘口深度」「指数价格成分构成」与分链充提通道状态。",
                }
            )

    active_out: list[dict[str, Any]] = []
    to_push: list[dict[str, Any]] = []
    in_warmup = (now_mono - _PROCESS_START_MONO) < _STARTUP_SILENCE_SEC
    with _STATE_LOCK:
        _ensure_sent_history_loaded_locked()
        for k in list(_SUSTAIN_START.keys()):
            if k.startswith(_OI_ALERT_PREFIXES) and k not in seen_keys:
                del _SUSTAIN_START[k]

        for c in candidates:
            k = c["key"]
            if k not in _SUSTAIN_START:
                _SUSTAIN_START[k] = now_mono
            sustained = max(5.0, now_mono - _SUSTAIN_START[k])
            c["sustained_sec"] = round(sustained, 1)
            c["confirmed"] = sustained >= sustain_req
            active_out.append(c)

            if c["confirmed"] and not in_warmup and cfg.get("enabled", True):
                if now_mono < _FAIL_BACKOFF_UNTIL.get(k, 0.0):
                    continue
                inflight_t = _INFLIGHT_PUSH_KEYS.get(k, 0.0)
                if inflight_t and (now_mono - inflight_t) < 45.0:
                    continue
                prev = _SENT_HISTORY.get(k)
                should_send = False
                if prev is None:
                    should_send = True
                else:
                    last_t, last_lvl = prev
                    if (now_epoch - last_t) >= cooldown or (last_lvl == "warn" and c["level"] == "critical"):
                        should_send = True
                if should_send:
                    to_push.append(c)

        active_out.sort(key=lambda x: (0 if x["level"] == "critical" else 1, -(x.get("oi_ratio_pct") or 0.0)))
        _RECENT_OI_ALERTS[:] = active_out[:40]
        to_push.sort(key=lambda x: (0 if x["level"] == "critical" else 1, -(x.get("oi_ratio_pct") or 0.0)))
        selected_push = to_push[:_OI_MAX_PUSH_PER_CYCLE]

    for a in selected_push:
        _enqueue_feishu_push(a["key"], a["level"], build_oi_feishu_card(a), cfg, a.get("kind_label", ""))

    return active_out[:30]


def get_active_oi_alerts() -> list[dict[str, Any]]:
    cfg = load_alert_config()
    if not cfg.get("enabled", True) or not (cfg.get("oi_anomaly") or {}).get("enabled", True):
        return []
    with _STATE_LOCK:
        return list(_RECENT_OI_ALERTS)
