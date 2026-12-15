#!/usr/bin/env python3
"""24/7 BTW (Bitway) Unwind & Short-Window Watcher -> Feishu Card Alert.

Monitors live OI coin/USD across Bitget, Binance, and Gate (87%+ of global BTW OI),
transferable spot volume & price drop, and funding/basis convergence via local
oi-monitor API, then sends interactive Feishu cards through alert_engine's
configured webhook/app-bot channel.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure repo src/ is importable when run standalone or via systemd
_SCRIPT_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _SCRIPT_DIR.parent
_SRC_DIR = _REPO_ROOT / "src"
if str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from quant_hub.api.alert_engine import load_alert_config, send_feishu_card  # noqa: E402

CORE_VENUES = ("bitget", "binance", "gate")
CORE_LABELS = {"bitget": "Bitget", "binance": "Binance", "gate": "Gate"}
FUNDING_CHECK_VENUES = ("binance", "bitget", "bybit")
PUBLIC_BOARD_URL = "https://phsale.panghu123.cn/oi-monitor/"


def _f(v: Any, default: float = 0.0) -> float:
    try:
        x = float(v)
        return x if (x == x and abs(x) != float("inf")) else default
    except Exception:
        return default


def _fmt_usd(v: float) -> str:
    av = abs(v)
    if av >= 1e8:
        return f"${v / 1e8:.2f}亿"
    if av >= 1e6:
        return f"${v / 1e6:.2f}M"
    if av >= 1e3:
        return f"${v / 1e3:.1f}K"
    return f"${v:.0f}"


def _fmt_coin(v: float) -> str:
    av = abs(v)
    if av >= 1e6:
        return f"{v / 1e6:.2f}M枚"
    if av >= 1e3:
        return f"{v / 1e3:.1f}K枚"
    return f"{v:.0f}枚"


def _pct_chg(cur: float, ref: float) -> float | None:
    if ref <= 0 or cur <= 0:
        return None
    return round((cur - ref) / ref * 100.0, 2)


def _write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def fetch_btw_snapshot(api_url: str) -> dict[str, Any]:
    with urllib.request.urlopen(api_url, timeout=15) as r:
        d = json.loads(r.read().decode("utf-8"))

    perp_map: dict[str, dict[str, Any]] = {}
    for row in d.get("venues_perp") or []:
        vid = str(row.get("venue") or "").strip().lower()
        if vid:
            perp_map[vid] = row

    missing_core = [
        v for v in CORE_VENUES
        if v not in perp_map
        or _f(perp_map[v].get("oi_coin")) <= 0
        or str(perp_map[v].get("oi_status") or "ok") == "missing"
    ]
    if missing_core:
        raise RuntimeError(f"core_oi_incomplete:{','.join(missing_core)}")

    core_oi: dict[str, dict[str, float]] = {}
    for v in CORE_VENUES:
        r = perp_map[v]
        core_oi[v] = {
            "oi_coin": round(_f(r.get("oi_coin")), 2),
            "oi_usd": round(_f(r.get("oi_usd")), 2),
            "oi_share_pct": round(_f(r.get("oi_share_pct")), 1),
            "vol_24h_usd": round(_f(r.get("vol_24h_usd")), 2),
            "funding_daily_pct": round(_f(r.get("funding_daily_pct")), 3),
            "last": round(_f(r.get("last")), 6),
        }

    # Transferable CEX spot (exclude closed/island venues like MEXC)
    spot_rows = [s for s in (d.get("venues_spot") or []) if s.get("dw_transferable")]
    cex_spot_vol = sum(_f(s.get("vol_24h_usd")) for s in spot_rows)
    spot_px = _f(d.get("ref_spot_consensus")) or _f(d.get("ref_spot_min"))
    if spot_px <= 0 and spot_rows:
        spot_px = sum(_f(s.get("last")) for s in spot_rows) / len(spot_rows)

    alpha_rows = [o for o in (d.get("venues_onchain") or []) if o.get("is_alpha")]
    alpha_vol = sum(_f(o.get("vol_24h_usd")) for o in alpha_rows)
    dex_vol = sum(_f(o.get("vol_24h_usd")) for o in (d.get("venues_onchain") or []) if not o.get("is_alpha"))

    fr_vals = [
        _f(perp_map[v].get("funding_daily_pct"))
        for v in FUNDING_CHECK_VENUES
        if v in perp_map and perp_map[v].get("funding_daily_pct") is not None
    ]
    avg_fr_day = round(sum(fr_vals) / len(fr_vals), 3) if fr_vals else 0.0
    gate_fr_day = round(_f((perp_map.get("gate") or {}).get("funding_daily_pct")), 3)

    return {
        "ts": int(time.time()),
        "fair_price": round(_f(d.get("fair_price")), 5),
        "spot_price": round(spot_px, 5),
        "basis_bps": round(_f(d.get("max_basis_bps")), 1),
        "total_oi_coin": round(_f(d.get("total_oi_coin")), 2),
        "total_oi_usd": round(_f(d.get("total_oi_usd")), 2),
        "core3_oi_coin": round(sum(core_oi[v]["oi_coin"] for v in CORE_VENUES), 2),
        "core3_oi_usd": round(sum(core_oi[v]["oi_usd"] for v in CORE_VENUES), 2),
        "core": core_oi,
        "cex_spot_vol_24h": round(cex_spot_vol, 2),
        "alpha_vol_24h": round(alpha_vol, 2),
        "dex_vol_24h": round(dex_vol, 2),
        "spot_total_vol_24h": round(cex_spot_vol + alpha_vol, 2),
        "avg_fr_day": avg_fr_day,
        "gate_fr_day": gate_fr_day,
        "bybit_fr_day": round(_f((perp_map.get("bybit") or {}).get("funding_daily_pct")), 3),
        "binance_fr_day": round(_f((perp_map.get("binance") or {}).get("funding_daily_pct")), 3),
        "bitget_fr_day": round(_f((perp_map.get("bitget") or {}).get("funding_daily_pct")), 3),
    }


def _find_sample_near(samples: list[dict[str, Any]], target_ts: int, min_age_sec: int) -> dict[str, Any] | None:
    if not samples:
        return None
    now_ts = samples[-1]["ts"]
    eligible = [s for s in samples if (now_ts - s["ts"]) >= min_age_sec]
    if not eligible:
        return None
    return min(eligible, key=lambda s: abs(s["ts"] - target_ts))


def _evaluate_signals(snap: dict[str, Any], state: dict[str, Any]) -> tuple[str | None, list[str], dict[str, Any]]:
    """Return (level: None|'warn'|'crit', reasons, metrics)."""
    baseline = state["baseline"]
    samples: list[dict[str, Any]] = state.get("samples") or []
    now_ts = snap["ts"]

    s_1h = _find_sample_near(samples, now_ts - 3600, min_age_sec=900)
    s_4h = _find_sample_near(samples, now_ts - 14400, min_age_sec=3600)

    # Peak spot price over last 1h & 4h for measuring drops from intraday spikes
    recent_1h = [s for s in samples if (now_ts - s["ts"]) <= 3600]
    recent_4h = [s for s in samples if (now_ts - s["ts"]) <= 14400]
    peak_spot_1h = max([snap["spot_price"]] + [s["spot_price"] for s in recent_1h]) if recent_1h else snap["spot_price"]
    peak_spot_4h = max([snap["spot_price"]] + [s["spot_price"] for s in recent_4h]) if recent_4h else snap["spot_price"]

    ref_windows: list[tuple[str, dict[str, Any]]] = [("基准", baseline)]
    if s_1h:
        ref_windows.append(("1h", s_1h))
    if s_4h:
        ref_windows.append(("4h", s_4h))

    per_venue_vs_base: dict[str, float] = {}
    per_venue_vs_1h: dict[str, float | None] = {}
    for v in CORE_VENUES:
        cur_c = snap["core"][v]["oi_coin"]
        base_c = baseline["core"][v]["oi_coin"]
        per_venue_vs_base[v] = _pct_chg(cur_c, base_c) or 0.0
        per_venue_vs_1h[v] = _pct_chg(cur_c, s_1h["core"][v]["oi_coin"]) if s_1h else None

    core3_vs_base = _pct_chg(snap["core3_oi_coin"], baseline["core3_oi_coin"]) or 0.0
    core3_vs_1h = _pct_chg(snap["core3_oi_coin"], s_1h["core3_oi_coin"]) if s_1h else None
    core3_vs_4h = _pct_chg(snap["core3_oi_coin"], s_4h["core3_oi_coin"]) if s_4h else None

    spot_vs_base = _pct_chg(snap["spot_price"], baseline["spot_price"]) or 0.0
    spot_from_1h_hi = _pct_chg(snap["spot_price"], peak_spot_1h) or 0.0
    spot_from_4h_hi = _pct_chg(snap["spot_price"], peak_spot_4h) or 0.0
    worst_spot_drop = min(spot_vs_base, spot_from_1h_hi, spot_from_4h_hi)

    spot_vol_1h_delta = (snap["spot_total_vol_24h"] - s_1h["spot_total_vol_24h"]) if s_1h else 0.0
    base_spot_vol = max(baseline.get("spot_total_vol_24h", 0.0), 1.0)
    spot_vol_expanded = (
        snap["spot_total_vol_24h"] >= max(base_spot_vol * 1.40, 6_000_000.0)
        or spot_vol_1h_delta >= 800_000.0
    )

    metrics = {
        "per_venue_vs_base": per_venue_vs_base,
        "per_venue_vs_1h": per_venue_vs_1h,
        "core3_vs_base": core3_vs_base,
        "core3_vs_1h": core3_vs_1h,
        "core3_vs_4h": core3_vs_4h,
        "spot_vs_base": spot_vs_base,
        "spot_from_1h_hi": spot_from_1h_hi,
        "spot_vol_1h_delta": round(spot_vol_1h_delta, 2),
        "spot_vol_expanded": spot_vol_expanded,
    }

    crit_reasons: list[str] = []
    warn_reasons: list[str] = []

    # Check synchronized OI unwind across Bitget / Binance / Gate (by COIN count, immune to price illusion!)
    for w_label, ref in ref_windows:
        chgs = {v: (_pct_chg(snap["core"][v]["oi_coin"], ref["core"][v]["oi_coin"]) or 0.0) for v in CORE_VENUES}
        c3_chg = _pct_chg(snap["core3_oi_coin"], ref["core3_oi_coin"]) or 0.0
        n_neg = sum(1 for x in chgs.values() if x <= -1.0)
        n_drop_5 = sum(1 for x in chgs.values() if x <= -5.0)
        n_drop_8 = sum(1 for x in chgs.values() if x <= -8.0)

        # CRITICAL: all 3 venues unwinding synchronously + spot dumping with volume (or steep dump)
        oi_heavy_unwind = (n_neg == 3 and (n_drop_8 >= 2 or c3_chg <= -10.0)) or (w_label == "基准" and n_neg == 3 and c3_chg <= -15.0)
        spot_heavy_dump = (worst_spot_drop <= -5.0 and spot_vol_expanded) or (worst_spot_drop <= -7.5)
        if oi_heavy_unwind and spot_heavy_dump:
            crit_reasons.append(
                f"三所 OI 币数较{w_label}同步大幅撤退（合计 {c3_chg:+.1f}%：BG {chgs['bitget']:+.1f}% / BN {chgs['binance']:+.1f}% / Gate {chgs['gate']:+.1f}%）"
                f" + 现货放量下挫（最大回撤 {worst_spot_drop:+.1f}%，现货24h量 {_fmt_usd(snap['spot_total_vol_24h'])}）"
            )
            break

        # WARN: early synchronized unwind (>=2 venues down >=5% & core3 down >=5% + spot down >=3%)
        if n_drop_5 >= 2 and c3_chg <= -5.0 and worst_spot_drop <= -3.0:
            warn_reasons.append(
                f"三所 OI 币数较{w_label}开始同步减仓（合计 {c3_chg:+.1f}%：BG {chgs['bitget']:+.1f}% / BN {chgs['binance']:+.1f}% / Gate {chgs['gate']:+.1f}%）"
                f" 且现货回落 {worst_spot_drop:+.1f}%"
            )
            break

    # Extra WARN: Bitget whale vault (45%+ of market) rapid solo unwind >= 10% in 1h with spot drop >= 3%
    if not crit_reasons and not warn_reasons and per_venue_vs_1h.get("bitget") is not None:
        if (per_venue_vs_1h["bitget"] or 0.0) <= -10.0 and worst_spot_drop <= -3.0:
            warn_reasons.append(
                f"头号持仓所 Bitget 1h OI 币数骤降 {per_venue_vs_1h['bitget']:+.1f}%，同时现货下跌 {worst_spot_drop:+.1f}%"
            )

    # Extra WARN: Funding rate & basis convergence (short carry cost drops sharply)
    if snap["avg_fr_day"] >= -0.80 and snap["basis_bps"] >= -80.0:
        warn_reasons.append(
            f"做空资费大幅收敛（BN/BG/Bybit 日均 {snap['avg_fr_day']:+.2f}%/天，基差收窄至 {snap['basis_bps']:+.1f} bps）"
        )

    if crit_reasons:
        return "crit", crit_reasons, metrics
    if warn_reasons:
        return "warn", warn_reasons, metrics
    return None, [], metrics


def build_card(
    kind: str,
    snap: dict[str, Any],
    baseline: dict[str, Any],
    reasons: list[str],
    metrics: dict[str, Any] | None = None,
) -> dict[str, Any]:
    now_str = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")
    if kind == "startup":
        template = "blue"
        title = "🛰️ BTW 庄家撤退专项监控已启动（24/7 云端巡检）"
    elif kind == "crit":
        template = "red"
        title = "🔴 BTW 强信号｜三所 OI 同步大幅撤退 + 现货放量下跌"
    else:
        template = "orange"
        title = "🟡 BTW 早期预警｜OI 减仓松动 / 资费结构变化"

    m = metrics or {}
    v_base = m.get("per_venue_vs_base") or {}
    v_1h = m.get("per_venue_vs_1h") or {}

    def _venue_line(vid: str) -> str:
        c = snap["core"][vid]
        d_b = v_base.get(vid)
        d_1 = v_1h.get(vid)
        chg_parts = []
        if d_1 is not None:
            chg_parts.append(f"1h `{d_1:+.1f}%`")
        if d_b is not None and kind != "startup":
            chg_parts.append(f"较基准 `{d_b:+.1f}%`")
        chg_txt = (" ｜ " + " / ".join(chg_parts)) if chg_parts else ""
        return f"  • **{CORE_LABELS[vid]}**：`{_fmt_usd(c['oi_usd'])}`（`{_fmt_coin(c['oi_coin'])}`，占比 {c['oi_share_pct']:.1f}%）{chg_txt}"

    lines = []
    if reasons:
        lines.append("**触发原因**：")
        for r in reasons:
            lines.append(f"  • {r}")
        lines.append("---")

    lines.extend([
        f"**实时价格与基差**：合约 `${snap['fair_price']:.4f}` ｜ 可流通现货 `${snap['spot_price']:.4f}` ｜ 期现基差 `{snap['basis_bps']:+.1f} bps`",
        f"**核心三所 OI 合计**：`{_fmt_usd(snap['core3_oi_usd'])}`（`{_fmt_coin(snap['core3_oi_coin'])}` / 全网 `{_fmt_usd(snap['total_oi_usd'])}`）",
        _venue_line("bitget"),
        _venue_line("binance"),
        _venue_line("gate"),
        f"**现货与 Alpha 成交 (24h)**：Bitget+Gate `{_fmt_usd(snap['cex_spot_vol_24h'])}` ｜ Binance Alpha `{_fmt_usd(snap['alpha_vol_24h'])}` ｜ 合计 `{_fmt_usd(snap['spot_total_vol_24h'])}`",
        f"**做空资费成本 (日化)**：BN `{snap['binance_fr_day']:+.2f}%` ｜ BG `{snap['bitget_fr_day']:+.2f}%` ｜ Bybit `{snap['bybit_fr_day']:+.2f}%` ｜ Gate `{snap['gate_fr_day']:+.2f}%`",
    ])

    if kind == "startup":
        lines.extend([
            "---",
            "**自动盯盘规则（每 2 分钟巡检，按 OI 币数防假跌误报）**：",
            "  • 🟡 **一级预警**：三所中 ≥2 家 OI 币数同步降 ≥5% + 现货跌 ≥3%；或 Bitget 1h 独降 ≥10%；或主所负资费收敛至 -0.8%/天以内且基差收窄至 -80bps 内",
            "  • 🔴 **二级强信号**：Bitget / Binance / Gate **三所 OI 币数全部下降**（≥2 家降 ≥8% 或三所合计降 ≥10%）**且** 现货放量下跌 ≥5%（或急跌 ≥7.5%）",
        ])

    lines.append(f"🔗 [打开 OI 监控看板查看 BTW 详情]({PUBLIC_BOARD_URL}) · `{now_str}`")

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": template,
            "title": {"tag": "plain_text", "content": title},
        },
        "elements": [{"tag": "markdown", "content": "\n".join(lines)}],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="BTW OI unwind & spot dump Feishu watcher")
    parser.add_argument("--api-url", default="http://127.0.0.1:18768/v1/oi/detail?sym=BTW")
    parser.add_argument("--state-file", default="/var/lib/oi-monitor/hot/meta/btw_watcher_state.json")
    parser.add_argument("--notify-startup", action="store_true", help="Send a startup confirmation card to Feishu")
    parser.add_argument("--reset-baseline", action="store_true", help="Reset baseline to current snapshot")
    parser.add_argument("--dry-run", action="store_true", help="Evaluate without sending Feishu message")
    args = parser.parse_args()

    state_path = Path(args.state_file)
    state: dict[str, Any] = {}
    if state_path.exists():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            state = {}

    snap = fetch_btw_snapshot(args.api_url)
    if args.reset_baseline or not state.get("baseline"):
        state["baseline"] = snap
        state["samples"] = []
        state["last_alert_ts"] = 0
        state["last_alert_level"] = ""

    # Append sample and keep 6 hours (21600s)
    samples: list[dict[str, Any]] = state.get("samples") or []
    samples.append(snap)
    cutoff = snap["ts"] - 21600
    state["samples"] = [s for s in samples if s.get("ts", 0) >= cutoff][-240:]

    cfg = load_alert_config()

    if args.notify_startup:
        card = build_card("startup", snap, state["baseline"], [], None)
        if args.dry_run:
            print("DRY_RUN startup card ready")
        else:
            ok, msg = send_feishu_card(card, cfg)
            print(f"STARTUP_FEISHU ok={ok} msg={msg}")
            if not ok:
                return 2
        _write_json_atomic(state_path, state)
        return 0

    level, reasons, metrics = _evaluate_signals(snap, state)
    now_ts = snap["ts"]
    last_ts = int(state.get("last_alert_ts") or 0)
    last_lv = str(state.get("last_alert_level") or "")

    should_send = False
    if level == "crit":
        cooldown = 1200  # 20 min for repeated crit, immediate if upgrading from warn/none
        if last_lv != "crit" or (now_ts - last_ts) >= cooldown:
            should_send = True
    elif level == "warn":
        cooldown = 1800  # 30 min cooldown
        if (now_ts - last_ts) >= cooldown:
            should_send = True

    if should_send and level:
        card = build_card(level, snap, state["baseline"], reasons, metrics)
        if args.dry_run:
            print(f"DRY_RUN alert level={level} reasons={reasons}")
        else:
            ok, msg = send_feishu_card(card, cfg)
            print(f"ALERT_FEISHU level={level} ok={ok} msg={msg}")
            if ok:
                state["last_alert_ts"] = now_ts
                state["last_alert_level"] = level
    else:
        print(
            f"OK_QUIET px={snap['fair_price']} spot={snap['spot_price']} "
            f"core3_coin={snap['core3_oi_coin']:.0f} ({metrics['core3_vs_base']:+.2f}%) "
            f"spot_vol={snap['spot_total_vol_24h']:.0f} avg_fr={snap['avg_fr_day']:+.2f}% level={level}"
        )

    _write_json_atomic(state_path, state)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
