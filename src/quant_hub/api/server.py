"""Unified /v1 Multi-Asset Quant Data API Gateway (FastAPI + DuckDB + Polars).

Provides a single consistent HTTP API across:
- Full Crypto Universe (`1d` & `1m` across 975 Perps + 784 Spot pairs)
- 2025-10-11 Historic Crash 36h Microstructure Forensics (All-market trades, 30s bookDepth, 5m OI/LS, Gate L2 books)
- BTC 9-Category Genesis Provenance
- US & HK Stocks, SEC EDGAR Point-in-Time Financials/Valuation, and FX rates.
Supports `format=json` (default), `format=csv`, and zero-copy `format=parquet` binary streams.
"""

from __future__ import annotations

import hmac
import io
import ipaddress
import json
import os
import re
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb
import httpx
import orjson
import polars as pl
import pyarrow.parquet as pq
from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.responses import HTMLResponse, JSONResponse, Response

from quant_hub.api.live_radar import (
    ensure_radar_bg_started,
    get_live_radar_snapshot,
    get_watchlist,
    get_watchlist_and_dossier,
    search_universe_coins,
    update_watchlist,
)
from quant_hub.config import get_settings
from quant_hub.jobs.healthcheck import summarize_dir
from quant_hub.query.duck_client import QuantLakeClient

app = FastAPI(
    title="Quant Data Hub Unified API",
    version="1.3.0",
    description="个人 NAS 多资产本地投研数据湖统一 `/v1` 接口（加密17所分K/日K/衍生品 + 中证1000全合约日K/1m持仓/500ms Tick/MO期权 + A/港/美全市场股票 + PIT财报）",
    docs_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

_TRUSTED_NETS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in (
        "127.0.0.0/8",
        "10.0.0.0/8",
        "172.16.0.0/12",
        "192.168.0.0/16",
        "100.64.0.0/10",
        "::1/128",
        "fc00::/7",
        "fe80::/10",
        "fd7a:115c:a1e0::/48",
    )
)


def _load_api_key() -> str:
    env_key = (os.getenv("QUANT_API_KEY") or "").strip()
    if env_key:
        return env_key
    key_file = get_settings().meta_dir / "api_access_key.txt"
    if key_file.exists():
        return key_file.read_text(encoding="utf-8").strip()
    return ""


def _is_trusted_ip(raw_ip: str) -> bool:
    try:
        addr = ipaddress.ip_address(raw_ip.strip())
        return any(addr in net for net in _TRUSTED_NETS)
    except ValueError:
        return False


def _is_external_request(request: Request) -> bool:
    if request.headers.get("tailscale-funnel-request"):
        return True
    fwd_host = request.headers.get("x-forwarded-host", "")
    if ":10000" in fwd_host:
        return True
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        for part in xff.split(","):
            ip_s = part.strip()
            if ip_s and not _is_trusted_ip(ip_s):
                return True
    client_host = request.client.host if request.client else ""
    if client_host and not _is_trusted_ip(client_host):
        return True
    return False


_OI_STANDALONE_ALLOWED_PATHS = {
    "/oi-monitor",
    "/console",
    "/radar",
    "/docs",
    "/openapi.json",
    "/v1/status",
    "/v1/oi/overview",
    "/v1/oi/detail",
    "/v1/oi/klines",
    "/v1/oi/dw-status",
    "/v1/oi/history",
    "/v1/oi/static/lightweight-charts.js",
    "/v1/oi/highfreq",
    "/v1/oi/supply-override",
    "/v1/oi/dw-note",
    "/v1/oi/storage-status",
    "/v1/live/radar",
    "/v1/live/universe",
    "/v1/live/watchlist",
    "/v1/live/dossier",
    "/v1/live/alert-config",
    "/v1/live/fee-profile",
    "/v1/live/orderbook-check",
}


@app.get("/docs", include_in_schema=False)
def swagger_ui_docs() -> HTMLResponse:
    # Use relative ./openapi.json so Swagger works both at /docs and behind subpath proxy /oi-monitor/docs
    return get_swagger_ui_html(
        openapi_url="./openapi.json",
        title="Quant Data Hub Unified API · 文档",
    )


@app.middleware("http")
async def _api_key_guard(request: Request, call_next):
    if request.method == "OPTIONS" or request.url.path == "/healthz":
        return await call_next(request)
    if (
        os.getenv("OI_STANDALONE_BOARD") == "1"
        and request.method in ("GET", "HEAD")
        and request.url.path in _OI_STANDALONE_ALLOWED_PATHS
    ):
        return await call_next(request)
    if _is_external_request(request):
        expected = _load_api_key()
        if not expected:
            return JSONResponse(
                {"detail": "External write/admin access requires QUANT_API_KEY configured"},
                status_code=503,
            )
        token = (request.headers.get("x-api-key") or "").strip()
        if not token:
            auth = (request.headers.get("authorization") or "").strip()
            if auth.lower().startswith("bearer "):
                token = auth[7:].strip()
        if not token or not hmac.compare_digest(token, expected):
            return JSONResponse(
                {
                    "detail": "Unauthorized: pass X-API-Key header or Authorization: Bearer <key>",
                },
                status_code=401,
            )
    return await call_next(request)


@app.get("/healthz")
def healthz() -> dict:
    return {"ok": True, "service": "quant-data-hub", "version": "1.3.0"}


@app.get("/v1/auth/info")
def auth_info(request: Request) -> dict:
    """Internal-only endpoint (LAN / Tailscale :8088) returning external gateway URL & API key."""
    if _is_external_request(request):
        raise HTTPException(403, "Endpoint restricted to internal LAN / Tailscale access")
    key = _load_api_key()
    pub_url = "https://mac-mini-1.tail3e8fb9.ts.net:10000"
    ts_url = "http://100.108.78.8:8088"
    return {
        "tailscale_base_url": ts_url,
        "lan_base_url": "http://192.168.110.79:8088",
        "public_https_base_url": pub_url,
        "auth_modes": [
            "Header: X-API-Key: <api_key>",
            "Header: Authorization: Bearer <api_key>",
            "Query:  ?api_key=<api_key>",
        ],
        "api_key": key,
        "curl_public_example": f'curl -H "X-API-Key: {key}" "{pub_url}/v1/bars?sid=FUT:CFFEX:IM2612&interval=1m&start=2026-12-01&end=2026-12-02&limit=5"',
        "curl_tailscale_example": f'curl "{ts_url}/v1/bars?sid=FUT:CFFEX:IM2612&interval=1m&start=2026-12-01&end=2026-12-02&limit=5"',
    }


def _normalize_equity_sid(sid: str) -> tuple[str, str]:
    """Normalize equity SID aliases across CN / HK / US markets."""
    parts = sid.strip().upper().split(":")
    if len(parts) < 3:
        raise HTTPException(400, f"Invalid equity sid: {sid}")
    mkt_raw, raw_code = parts[1], parts[2].strip()
    if mkt_raw in ("CN", "SSE", "SZSE", "BSE", "A"):
        if "." not in raw_code and len(raw_code) == 6 and raw_code.isdigit():
            if raw_code.startswith(("5", "6", "9")):
                raw_code = f"{raw_code}.SH"
            elif raw_code.startswith(("4", "8")):
                raw_code = f"{raw_code}.BJ"
            else:
                raw_code = f"{raw_code}.SZ"
        return "cn", f"EQ:CN:{raw_code}"
    if mkt_raw in ("HK", "HKEX"):
        clean_hk = raw_code.replace(".HK", "")
        if clean_hk.isdigit():
            clean_hk = clean_hk.zfill(5)
        return "hk", f"EQ:HKEX:{clean_hk}"
    clean_us = raw_code.replace(".US", "")
    return "us", f"EQ:US:{clean_us}"


@app.on_event("startup")
def _on_startup() -> None:
    ensure_radar_bg_started()
    from quant_hub.collectors.oi_anomaly_collector import ensure_oi_collector_started
    from quant_hub.api.oi_monitor import ensure_dw_watcher_started, refresh_supply_universe
    ensure_oi_collector_started()
    refresh_supply_universe(blocking=False)
    ensure_dw_watcher_started(interval_sec=180)
    if os.getenv("OI_LIGHTWEIGHT", "") != "1":
        threading.Thread(target=_warm_status_disk_cache, daemon=True, name="status-disk-warmup").start()

INTERVAL_MS_MAP = {
    "1s": 1_000,
    "5s": 5_000,
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
}


def _new_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET memory_limit='1200MB'; SET threads=4;")
    return con


def _parse_ts_ms(val: str) -> int:
    s = val.strip()
    if s.isdigit():
        n = int(s)
        return n if n > 100_000_000_000 else n * 1000
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        dt = datetime.fromisoformat(s + "T00:00:00+00:00")
        return int(dt.timestamp() * 1000)
    s_norm = s.replace(" ", "T")
    if s_norm.endswith("Z"):
        s_norm = s_norm[:-1] + "+00:00"
    elif "+" not in s_norm[10:] and "-" not in s_norm[10:]:
        s_norm += "+00:00"
    return int(datetime.fromisoformat(s_norm).timestamp() * 1000)


def _parse_crypto_sid(sid: str) -> tuple[str, str, str]:
    """Parse multi-venue crypto sid, normalizing native aliases seamlessly.

    Examples:
    - CRYPTO:BINANCE:ETHUSDT-PERP -> ('binance', 'ETHUSDT', 'perp')
    - CRYPTO:OKX:BTC-USDT-SWAP    -> ('okx', 'BTCUSDT', 'perp')
    - CRYPTO:DERIBIT:BTC-PERPETUAL-> ('deribit', 'BTCUSD', 'perp')
    - CRYPTO:HYPERLIQUID:BTC-PERP -> ('hyperliquid', 'BTC', 'perp')
    """
    parts = sid.upper().split(":")
    if len(parts) < 3:
        raise HTTPException(400, f"Invalid crypto sid: {sid}")
    exch = parts[1].lower()
    raw = parts[2].strip()
    if raw.endswith("-SWAP"):
        sym = raw[:-5].replace("-", "").replace("_", "")
        return exch, sym, "perp"
    if raw.endswith("-PERPETUAL"):
        left = raw[:-10]
        sym = left.replace("_", "") if "_" in left else f"{left}USD"
        return exch, sym.replace("-", ""), "perp"
    if "-" in raw:
        sym, tag = raw.rsplit("-", 1)
        tag_l = tag.lower()
        if tag_l in ("perp", "spot", "mark", "index", "premium"):
            clean_sym = sym.replace("-", "")
            if exch not in ("uniswap", "pancakeswap", "curve", "aerodrome", "raydium", "jupiter"):
                clean_sym = clean_sym.replace("_", "")
            return exch, clean_sym, tag_l
    return exch, raw.replace("-", ""), "perp"


def _dir_any_stats(root: Path, suffix: str = ".parquet") -> dict:
    if not root.exists():
        return {"files": 0, "size_mb": 0.0}
    files = [f for f in root.rglob(f"*{suffix}") if f.is_file() and ".tmp." not in f.name]
    total_b = sum(f.stat().st_size for f in files)
    return {"files": len(files), "size_mb": round(total_b / (1024 * 1024), 2)}


def _dir_stats_excluding(root: Path, exclude_top_dirs: tuple[str, ...], suffix: str = ".parquet") -> dict:
    if not root.exists():
        return {"files": 0, "size_mb": 0.0}
    excl = set(exclude_top_dirs)
    files = []
    for f in root.rglob(f"*{suffix}"):
        if not f.is_file() or ".tmp." in f.name:
            continue
        try:
            rel_parts = f.relative_to(root).parts
        except ValueError:
            continue
        if rel_parts and rel_parts[0] in excl:
            continue
        files.append(f)
    total_b = sum(f.stat().st_size for f in files)
    return {"files": len(files), "size_mb": round(total_b / (1024 * 1024), 2)}


def _read_json_safe(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _format_df_response(df: pl.DataFrame, fmt: str, filename: str = "data") -> Response:
    if fmt == "parquet":
        buf = io.BytesIO()
        pq.write_table(df.to_arrow(), buf, compression="zstd")
        return Response(
            content=buf.getvalue(),
            media_type="application/octet-stream",
            headers={"Content-Disposition": f'attachment; filename="{filename}.parquet"'},
        )
    if fmt == "csv":
        return Response(
            content=df.write_csv(),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}.csv"'},
        )
    records = df.to_dicts()
    payload = orjson.dumps(
        {"count": len(records), "data": records},
        option=orjson.OPT_SERIALIZE_NUMPY | orjson.OPT_NON_STR_KEYS,
        default=str,
    )
    return Response(content=payload, media_type="application/json")


def _query_to_polars(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> pl.DataFrame:
    rel = con.sql(sql, params=params) if params else con.sql(sql)
    tbl = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.arrow()
    return pl.from_arrow(tbl)


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
@app.get("/console", response_class=HTMLResponse, include_in_schema=False)
def index_dashboard() -> HTMLResponse:
    html = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'><rect width='32' height='32' rx='6' fill='%230ea5e9'/><text x='16' y='22' text-anchor='middle' font-size='16' fill='white' font-family='sans-serif' font-weight='bold'>QH</text></svg>" />
<title>Quant Data Hub · 全市场数据采集总控台</title>
<style>
  :root {
    --bg: #0b1120;
    --surface: #111827;
    --surface-2: #162033;
    --surface-head: #0f172a;
    --surface-sub: #0d1526;
    --border: #263348;
    --border-strong: #384a66;
    --text: #f1f5f9;
    --text-dim: #94a3b8;
    --text-muted: #64748b;
    --accent: #38bdf8;
    --green: #34d399;
    --teal: #2dd4bf;
    --amber: #fbbf24;
    --violet: #a78bfa;
    --rose: #fb7185;
  }
  * { box-sizing: border-box; }
  html { color-scheme: dark; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Microsoft YaHei", system-ui, sans-serif;
    background: var(--bg);
    color: var(--text);
    margin: 0;
    padding: 20px 16px 44px;
    line-height: 1.45;
  }
  .wrap { max-width: 1380px; margin: 0 auto; }
  a { color: var(--accent); text-decoration: none; }
  a:hover { text-decoration: underline; }

  /* Header */
  .header {
    display: flex;
    justify-content: space-between;
    align-items: flex-end;
    flex-wrap: wrap;
    gap: 12px;
    padding-bottom: 14px;
    border-bottom: 1px solid var(--border);
    margin-bottom: 16px;
  }
  h1 {
    margin: 0;
    font-size: 20px;
    font-weight: 700;
    letter-spacing: -0.01em;
    color: #f8fafc;
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
  }
  .sub { color: var(--text-dim); font-size: 13px; margin-top: 6px; }
  /* Prominent Site Navigation Bar */
  .site-nav { margin-top: 10px; }
  .nav-list {
    display: flex; flex-wrap: wrap; align-items: center; gap: 8px;
    list-style: none; margin: 0; padding: 0;
  }
  .nav-pill {
    display: inline-flex; align-items: center; gap: 6px;
    min-block-size: 32px; padding-block: 5px; padding-inline: 12px;
    border-radius: 8px; font-size: 12.5px; font-weight: 700;
    border: 1px solid #334a6b; background: #162238; color: #e2e8f0;
    text-decoration: none; white-space: nowrap;
    transition: background-color 0.14s, border-color 0.14s, color 0.14s, transform 0.12s;
  }
  .nav-pill:hover {
    text-decoration: none; background: #1e3150; border-color: #38bdf8; color: #f8fafc;
    transform: translateY(-1px);
  }
  .nav-pill:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  .nav-pill.nav-oi { border-color: rgba(245, 158, 11, 0.55); background: rgba(245, 158, 11, 0.12); color: #fde68a; }
  .nav-pill.nav-oi:hover { background: rgba(245, 158, 11, 0.22); border-color: #fbbf24; color: #fffbeb; }
  .nav-pill.nav-radar { border-color: rgba(16, 185, 129, 0.5); background: rgba(16, 185, 129, 0.12); color: #a7f3d0; }
  .nav-pill.nav-radar:hover { background: rgba(16, 185, 129, 0.22); border-color: #34d399; color: #ecfdf5; }
  .nav-pill.nav-docs { border-color: rgba(167, 139, 250, 0.5); background: rgba(167, 139, 250, 0.12); color: #ddd6fe; }
  .nav-pill.nav-docs:hover { background: rgba(167, 139, 250, 0.22); border-color: #c4b5fd; color: #f5f3ff; }
  .nav-pill[aria-current="page"] {
    background: rgba(14, 165, 233, 0.24); border-color: #38bdf8; color: #ffffff;
    box-shadow: inset 0 -2px 0 #38bdf8, 0 0 0 1px rgba(56, 189, 248, 0.25);
  }
  @media (forced-colors: active) {
    .nav-pill[aria-current="page"] { border: 2px solid Highlight; text-decoration: underline; }
  }
  .live-status {
    font-size: 12.5px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .pulse-dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--green);
    display: inline-block;
    flex-shrink: 0;
  }

  /* Top KPI Strip */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(230px, 1fr));
    gap: 12px;
    margin-bottom: 16px;
  }
  .kpi-card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 13px 15px;
  }
  .kpi-label { font-size: 12px; color: var(--text-dim); margin-bottom: 4px; }
  .kpi-val {
    font-size: 19px;
    font-weight: 700;
    color: #f8fafc;
    font-variant-numeric: tabular-nums;
  }
  .kpi-sub { font-size: 12px; color: var(--text-muted); margin-top: 3px; font-variant-numeric: tabular-nums; }

  /* Market Filter Bar */
  .filter-bar {
    position: sticky;
    top: 0;
    z-index: 20;
    background: var(--bg);
    border-bottom: 1px solid var(--border);
    padding: 10px 0;
    margin-bottom: 18px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    flex-wrap: wrap;
  }
  .market-pills {
    display: flex;
    align-items: center;
    gap: 4px;
    overflow-x: auto;
    max-inline-size: 100%;
    scrollbar-width: thin;
    padding-bottom: 2px;
  }
  .filter-btn {
    position: relative;
    appearance: none;
    background: transparent;
    color: var(--text-dim);
    border: 1px solid transparent;
    border-radius: 6px;
    padding: 7px 12px;
    font-size: 13.5px;
    font-weight: 600;
    white-space: nowrap;
    cursor: pointer;
    font-family: inherit;
    transition: color 0.15s ease, background 0.15s ease;
  }
  .filter-btn:hover { color: var(--text); background: var(--surface); }
  .filter-btn:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  .filter-btn[aria-pressed="true"] {
    color: #f8fafc;
    background: var(--surface-2);
  }
  .filter-btn[aria-pressed="true"]::after {
    content: "";
    position: absolute;
    inset: auto 8px 0;
    border-block-end: 3px solid var(--accent);
  }
  .pill-cnt {
    font-size: 11px;
    color: var(--text-muted);
    font-weight: 600;
    margin-left: 5px;
    font-variant-numeric: tabular-nums;
  }
  .filter-btn[aria-pressed="true"] .pill-cnt { color: var(--accent); }

  .filter-actions {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .ghost-btn {
    appearance: none;
    background: var(--surface);
    color: var(--text-dim);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 5px 10px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    font-family: inherit;
    white-space: nowrap;
  }
  .ghost-btn:hover { color: var(--text); border-color: var(--border-strong); }
  .only-active-label {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 12.5px;
    color: var(--text-dim);
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  .only-active-label input { accent-color: var(--accent); width: 15px; height: 15px; cursor: pointer; }

  /* Market Sections */
  .market-section {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    margin-bottom: 18px;
    overflow: hidden;
  }
  .market-section[hidden] { display: none; }
  .sec-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    padding: 13px 16px;
    background: var(--surface-2);
    border-bottom: 1px solid var(--border);
  }
  .sec-title-wrap { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .sec-accent { width: 4px; height: 19px; border-radius: 2px; flex-shrink: 0; }
  .ac-crypto { background: var(--accent); }
  .ac-equity { background: var(--green); }
  .ac-futures { background: var(--amber); }
  .ac-sys { background: var(--violet); }
  .sec-head h2 { margin: 0; font-size: 15.5px; font-weight: 700; color: #f8fafc; }
  .sec-meta {
    font-size: 12px;
    color: var(--text-dim);
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    font-variant-numeric: tabular-nums;
  }
  .meta-chip {
    background: var(--surface-head);
    border: 1px solid var(--border);
    border-radius: 4px;
    padding: 2px 8px;
    white-space: nowrap;
  }

  /* Collapsible Data-Type Groups (modern-web-guidance: search-hidden-content) */
  details.dtype-group {
    border-bottom: 1px solid var(--border);
    background: var(--surface);
  }
  details.dtype-group:last-child { border-bottom: none; }
  details.dtype-group[hidden] { display: none; }

  summary.dtype-summary {
    list-style: none;
    cursor: pointer;
    padding: 12px 16px;
    display: grid;
    grid-template-columns: minmax(200px, 1.2fr) minmax(170px, 1.45fr) minmax(128px, max-content) minmax(185px, 1.1fr) 96px 96px;
    gap: 12px;
    align-items: center;
    user-select: none;
    transition: background 0.12s ease;
  }
  summary.dtype-summary::-webkit-details-marker { display: none; }
  summary.dtype-summary:hover { background: #162235; }
  details.dtype-group[open] > summary.dtype-summary {
    background: #142034;
    border-bottom: 1px solid var(--border);
  }
  summary.dtype-summary:focus-visible { outline: 2px solid var(--accent); outline-offset: -2px; }

  .sum-left { display: flex; align-items: center; gap: 8px; min-width: 0; }
  .chev {
    color: var(--accent);
    font-size: 12px;
    width: 14px;
    flex-shrink: 0;
    display: inline-block;
    transition: transform 0.15s ease;
  }
  details.dtype-group[open] > summary.dtype-summary .chev { transform: rotate(90deg); }
  .sum-title { font-weight: 700; font-size: 14px; color: #f8fafc; overflow-wrap: anywhere; }
  .sum-desc { font-size: 12.5px; color: var(--text-dim); min-width: 0; overflow-wrap: anywhere; }
  .sum-stat { text-align: right; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12.5px; font-variant-numeric: tabular-nums; white-space: nowrap; }

  @media (max-width: 960px) {
    summary.dtype-summary {
      grid-template-columns: minmax(0, 1fr) auto;
      gap: 8px 10px;
      padding: 12px 14px;
    }
    .sum-left { grid-column: 1; }
    .sum-badge-slot { grid-column: 2; justify-self: end; }
    .sum-desc { grid-column: 1 / -1; font-size: 12px; }
    .sum-prog-slot { grid-column: 1 / -1; }
    .sum-files-slot { grid-column: 1; text-align: left; color: var(--text-dim); }
    .sum-size-slot { grid-column: 2; text-align: right; }
  }

  .dtype-body {
    background: var(--surface-sub);
    padding: 12px 14px 14px;
  }

  /* Perp / Spot Sub-group Blocks */
  .sub-block {
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--surface);
    margin-bottom: 12px;
    overflow: hidden;
  }
  .sub-block:last-child { margin-bottom: 0; }
  .sub-block-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    padding: 8px 12px;
    background: var(--surface-head);
    border-bottom: 1px solid var(--border);
  }
  .sub-block-title {
    font-size: 12.5px;
    font-weight: 700;
    color: #e2e8f0;
    display: flex;
    align-items: center;
    gap: 7px;
  }
  .mkt-pill {
    font-size: 10.5px;
    font-weight: 700;
    padding: 1px 6px;
    border-radius: 4px;
    letter-spacing: 0.02em;
  }
  .mp-perp { background: rgba(56, 189, 248, 0.16); color: #7dd3fc; border: 1px solid rgba(56, 189, 248, 0.35); }
  .mp-spot { background: rgba(52, 211, 153, 0.15); color: #6ee7b7; border: 1px solid rgba(52, 211, 153, 0.35); }
  .mp-extra { background: rgba(251, 191, 36, 0.15); color: #fcd34d; border: 1px solid rgba(251, 191, 36, 0.35); }
  .sub-block-meta {
    font-size: 11.5px;
    color: var(--text-muted);
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-variant-numeric: tabular-nums;
  }

  /* Responsive Table (modern-web-guidance: responsive-table) */
  .table-wrapper {
    overflow: auto;
    max-inline-size: 100%;
    max-block-size: min(620px, 75vh);
    container-type: inline-size;
  }
  .table-wrapper:focus-visible { outline: 2px solid var(--accent); outline-offset: -2px; }
  table.task-table {
    width: 100%;
    border-collapse: separate;
    border-spacing: 0;
    font-size: 12.5px;
  }
  table.task-table thead {
    position: sticky;
    inset-block-start: 0;
    z-index: 2;
  }
  table.task-table thead th {
    text-align: left;
    padding: 8px 11px;
    color: var(--text-dim);
    font-weight: 600;
    font-size: 11.5px;
    background: #0c1322;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  table.task-table thead th.col-idx,
  table.task-table tbody td.col-idx {
    width: 38px;
    min-width: 38px;
    max-width: 38px;
    box-sizing: border-box;
    text-align: center;
    padding-inline: 5px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-variant-numeric: tabular-nums;
    font-size: 11.5px;
    color: var(--text-dim);
  }
  table.task-table thead th.col-idx {
    position: sticky;
    inset-inline-start: 0;
    z-index: 3;
    background: #0c1322;
    border-right: 1px solid #1b2538;
  }
  table.task-table tbody td.col-idx {
    position: sticky;
    inset-inline-start: 0;
    z-index: 1;
    background: var(--surface);
    border-right: 1px solid #1b2538;
    vertical-align: middle;
  }
  table.task-table tbody th[scope="row"] {
    position: sticky;
    inset-inline-start: 38px;
    z-index: 1;
    background: var(--surface);
    text-align: left;
    font-weight: 400;
    padding: 9px 11px;
    border-bottom: 1px solid #1b2538;
    vertical-align: top;
    min-width: 195px;
  }
  table.task-table tbody td {
    padding: 9px 11px;
    border-bottom: 1px solid #1b2538;
    vertical-align: top;
  }
  table.task-table tbody tr:last-child th,
  table.task-table tbody tr:last-child td { border-bottom: none; }
  table.task-table tbody tr:hover th[scope="row"],
  table.task-table tbody tr:hover td { background: #152134; }
  table.task-table tbody tr[hidden] { display: none; }

  @container (width < 680px) {
    table.task-table,
    table.task-table thead,
    table.task-table tbody,
    table.task-table tr,
    table.task-table th,
    table.task-table td {
      display: block;
    }
    table.task-table thead { display: none; }
    table.task-table tbody { padding: 8px; }
    table.task-table tbody tr {
      margin-block-end: 10px;
      border: 1px solid var(--border);
      border-radius: 6px;
      overflow: hidden;
      background: var(--surface);
    }
    table.task-table tbody tr:last-child { margin-block-end: 0; }
    table.task-table tbody td.col-idx {
      position: static;
      width: auto;
      min-width: 0;
      max-width: none;
      background: var(--surface-2);
      border-right: none;
      border-bottom: none;
      padding: 6px 10px 0;
      text-align: left;
    }
    table.task-table tbody th[scope="row"] {
      position: sticky;
      inset-block-start: 0;
      inset-inline-start: auto;
      z-index: 2;
      background: var(--surface-2);
      border-bottom: 1px solid var(--border);
      min-width: 0;
      padding: 4px 10px 8px;
    }
    table.task-table tbody td {
      padding: 6px 10px;
      border-bottom: 1px solid #1b2538;
      display: grid;
      grid-template-columns: 72px minmax(0, 1fr);
      gap: 8px;
      align-items: start;
    }
    table.task-table tbody td > * { min-width: 0; max-width: 100%; }
    .note { min-width: 0; overflow-wrap: anywhere; }
    .prog-cell { min-width: 0; }
    table.task-table tbody td.mono { white-space: normal; overflow-wrap: anywhere; }
    table.task-table tbody td:last-child { border-bottom: none; }
    table.task-table tbody td::before {
      font-weight: 600;
      font-size: 11.5px;
      color: var(--text-muted);
    }
    table.task-table tbody td:nth-child(1)::before { content: "序号: "; }
    table.task-table tbody td:nth-child(3)::before { content: var(--label-2) ": "; }
    table.task-table tbody td:nth-child(4)::before { content: var(--label-3) ": "; }
    table.task-table tbody td:nth-child(5)::before { content: var(--label-4) ": "; }
    table.task-table tbody td:nth-child(6)::before { content: var(--label-5) ": "; }
    table.task-table tbody td:nth-child(7)::before { content: var(--label-6) ": "; }
  }

  /* Data-type & Venue Badges */
  .dtype {
    display: inline-block;
    padding: 2px 7px;
    border-radius: 4px;
    font-size: 11px;
    font-weight: 700;
    white-space: nowrap;
    border: 1px solid transparent;
    flex-shrink: 0;
  }
  .dt-1d { background: rgba(56, 189, 248, 0.14); color: #7dd3fc; border-color: rgba(56, 189, 248, 0.35); }
  .dt-1m { background: rgba(52, 211, 153, 0.14); color: #6ee7b7; border-color: rgba(52, 211, 153, 0.35); }
  .dt-trade { background: rgba(251, 191, 36, 0.14); color: #fcd34d; border-color: rgba(251, 191, 36, 0.35); }
  .dt-depth { background: rgba(167, 139, 250, 0.15); color: #c4b5fd; border-color: rgba(167, 139, 250, 0.35); }
  .dt-deriv { background: rgba(251, 113, 133, 0.14); color: #fda4af; border-color: rgba(251, 113, 133, 0.35); }
  .dt-pit { background: rgba(45, 212, 191, 0.14); color: #5eead4; border-color: rgba(45, 212, 191, 0.35); }
  .dt-tick { background: rgba(249, 115, 22, 0.16); color: #fdba74; border-color: rgba(249, 115, 22, 0.38); }
  .dt-opt { background: rgba(192, 132, 252, 0.15); color: #d8b4fe; border-color: rgba(192, 132, 252, 0.35); }
  .dt-live { background: rgba(20, 184, 166, 0.18); color: #5eead4; border-color: rgba(45, 212, 191, 0.45); }
  .dt-sys { background: rgba(148, 163, 184, 0.14); color: #cbd5e1; border-color: rgba(148, 163, 184, 0.32); }

  .vtype {
    display: inline-block;
    padding: 1px 5px;
    border-radius: 3px;
    font-size: 10px;
    font-weight: 700;
    margin-right: 5px;
    vertical-align: middle;
  }
  .vt-cex { background: rgba(56, 189, 248, 0.12); color: #7dd3fc; border: 1px solid rgba(56, 189, 248, 0.25); }
  .vt-dex { background: rgba(167, 139, 250, 0.14); color: #c4b5fd; border: 1px solid rgba(167, 139, 250, 0.28); }
  .vt-mkt { background: rgba(148, 163, 184, 0.12); color: #cbd5e1; border: 1px solid rgba(148, 163, 184, 0.25); }

  .row-head-top { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .title-cn { font-weight: 600; color: #f8fafc; font-size: 13px; }
  .code-tag {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 11px;
    color: var(--text-muted);
    margin-top: 2px;
    word-break: break-all;
  }
  .note { color: var(--text-dim); font-size: 12px; line-height: 1.48; min-width: 190px; }

  /* Purchase / Official Channel Chips */
  .buy-wrap { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 4px; max-width: 100%; min-width: 0; }
  .buy-link {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    font-size: 11.5px;
    line-height: 1.35;
    padding: 3px 7px;
    border-radius: 4px;
    background: rgba(56, 189, 248, 0.10);
    color: #7dd3fc;
    border: 1px solid rgba(56, 189, 248, 0.28);
    text-decoration: none;
    white-space: normal;
    overflow-wrap: anywhere;
    max-width: 100%;
  }
  .buy-link:hover { background: rgba(56, 189, 248, 0.20); text-decoration: none; }

  /* Status Badges */
  .badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 600;
    white-space: nowrap;
  }
  .b-done { background: rgba(16, 185, 129, 0.16); color: #34d399; border: 1px solid rgba(52, 211, 153, 0.35); }
  .b-run { background: rgba(56, 189, 248, 0.16); color: #38bdf8; border: 1px solid rgba(56, 189, 248, 0.38); }
  .b-live { background: rgba(20, 184, 166, 0.18); color: #2dd4bf; border: 1px solid rgba(45, 212, 191, 0.42); }
  .b-warn { background: rgba(245, 158, 11, 0.16); color: #fbbf24; border: 1px solid rgba(251, 191, 36, 0.38); }
  .b-wait { background: rgba(148, 163, 184, 0.14); color: #94a3b8; border: 1px solid rgba(148, 163, 184, 0.28); }
  .b-none { background: rgba(100, 116, 139, 0.12); color: #94a3b8; border: 1px solid rgba(100, 116, 139, 0.28); }

  /* Native <progress> (modern-web-guidance: progress) */
  .prog-cell { min-width: 185px; }
  .prog-body { width: 100%; min-width: 0; }
  .prog-top {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    gap: 8px;
    font-size: 11.5px;
    margin-bottom: 4px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-variant-numeric: tabular-nums;
  }
  .prog-cnt { color: var(--text-dim); font-size: 11px; }
  progress.task-progress {
    --progress-bar-radius: 999px;
    --progress-bar-fill: #475569;
    appearance: none;
    border: 0 solid;
    overflow: clip;
    display: block;
    width: 100%;
    height: 6px;
    border-radius: var(--progress-bar-radius);
    background: var(--surface-head);
    box-shadow: inset 0 1px 2px rgb(0 0 0 / 0.4);
  }
  progress.task-progress.p-done { --progress-bar-fill: #10b981; }
  progress.task-progress.p-run { --progress-bar-fill: #38bdf8; }
  progress.task-progress.p-live { --progress-bar-fill: #14b8a6; }
  progress.task-progress.p-warn { --progress-bar-fill: #f59e0b; }
  progress.task-progress.p-wait { --progress-bar-fill: #64748b; }
  progress.task-progress.p-none { --progress-bar-fill: #475569; }
  progress.task-progress::-webkit-progress-bar { background: transparent; }
  progress.task-progress::-webkit-progress-value {
    background: var(--progress-bar-fill);
    border-radius: var(--progress-bar-radius);
    transition: inline-size 0.3s ease;
  }
  progress.task-progress::-moz-progress-bar {
    background: var(--progress-bar-fill);
    border-radius: var(--progress-bar-radius);
    transition: inline-size 0.3s ease;
  }
  .prog-detail {
    font-size: 11px;
    color: var(--text-dim);
    margin-top: 3px;
    line-height: 1.36;
    overflow-wrap: anywhere;
  }

  .mono {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }

  .api-list {
    margin: 0;
    padding: 8px 14px 10px 26px;
    font-size: 12.5px;
    color: #cbd5e1;
  }
  .api-list li {
    margin: 7px 0;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    overflow-wrap: anywhere;
  }
  .nas-banner {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 11px 15px;
    border-radius: 10px;
    margin-bottom: 16px;
    font-size: 13px;
    line-height: 1.5;
    border: 1px solid rgba(245, 158, 11, 0.45);
    background: rgba(245, 158, 11, 0.12);
    color: #fde68a;
  }
  .nas-banner.is-offline {
    border-color: rgba(248, 113, 113, 0.55);
    background: rgba(239, 68, 68, 0.14);
    color: #fecaca;
  }
  .nas-banner[hidden] { display: none; }
</style>
</head>
<body>
<div class="wrap">
  <header class="header">
    <div>
      <h1>Quant Data Hub · 全市场数据采集总控台 <span class="badge b-done">/v1 API 在线</span></h1>
      <div class="sub">多资产本地 / 云端投研数据湖总览 · 点开任意数据类型查看交易所 / 链上（合约 vs 现货）明细</div>
      <nav class="site-nav" aria-label="系统导航">
        <ul class="nav-list">
          <li><a id="nav-console" class="nav-pill" href="/" aria-current="page">🗄️ 数据湖总控台</a></li>
          <li><a id="nav-oi" class="nav-pill nav-oi" href="/oi-monitor">🔥 妖币 OI 异常监控</a></li>
          <li><a id="nav-radar" class="nav-pill nav-radar" href="/radar">📡 跨所价差雷达</a></li>
          <li><a id="nav-docs" class="nav-pill nav-docs" href="/docs" target="_blank" rel="noopener">📘 API 文档 ↗</a></li>
        </ul>
      </nav>
    </div>
    <div class="live-status" id="last-update" role="status" aria-live="polite"><span class="pulse-dot"></span><span>正在连接实时状态...</span></div>
  </header>

  <div id="nas-status-banner" class="nas-banner" role="alert" hidden></div>

  <section class="kpi-grid" aria-label="核心运行指标">
    <div class="kpi-card">
      <div class="kpi-label">进行中采集 &amp; 实时录盘</div>
      <div class="kpi-val" id="kpi-active">--</div>
      <div class="kpi-sub" id="kpi-active-sub">正在读取后台队列...</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">GM7 4TB NVMe 热湖总计</div>
      <div class="kpi-val" id="kpi-hot">--</div>
      <div class="kpi-sub" id="kpi-hot-sub">日K / 分K / 期货 / 财报 / 衍生品</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">WD 8TB 红盘冷湖 &amp; 灾备</div>
      <div class="kpi-val" id="kpi-cold">--</div>
      <div class="kpi-sub" id="kpi-cold-sub">10.11 暴跌专案 + 跨盘灾备</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">国内期货 500ms Tick 队列</div>
      <div class="kpi-val" id="kpi-tick-q">--</div>
      <div class="kpi-sub" id="kpi-tick-q-sub">10 天防封风控（13 GB/天）</div>
    </div>
  </section>

  <nav class="filter-bar" aria-label="按市场筛选与折叠控制">
    <div class="market-pills" role="group" aria-label="市场分类筛选">
      <button type="button" class="filter-btn" data-market="all" aria-pressed="true">全部市场</button>
      <button type="button" class="filter-btn" data-market="crypto" aria-pressed="false">加密货币<span class="pill-cnt" id="cnt-crypto"></span></button>
      <button type="button" class="filter-btn" data-market="equities" aria-pressed="false">全球股票<span class="pill-cnt" id="cnt-equities"></span></button>
      <button type="button" class="filter-btn" data-market="futures" aria-pressed="false">国内期货与期权<span class="pill-cnt" id="cnt-futures"></span></button>
      <button type="button" class="filter-btn" data-market="system" aria-pressed="false">系统同步与接口</button>
    </div>
    <div class="filter-actions">
      <button type="button" class="ghost-btn" id="btn-expand-all">全部展开</button>
      <button type="button" class="ghost-btn" id="btn-collapse-all">全部折叠</button>
      <label class="only-active-label">
        <input type="checkbox" id="toggle-only-pending"/>
        <span>仅看进行中 / 待处理</span>
      </label>
    </div>
  </nav>

  <!-- ==================== 市场一：加密货币 ==================== -->
  <section class="market-section" data-section="crypto" id="sec-crypto">
    <div class="sec-head">
      <div class="sec-title-wrap">
        <span class="sec-accent ac-crypto" aria-hidden="true"></span>
        <h2>加密货币 · 全 17 家交易所 &amp; 链上 DEX（按数据类型折叠 · 合约与现货分离）</h2>
      </div>
      <div class="sec-meta" id="meta-crypto"></div>
    </div>

    <!-- 1.1 加密 日K 1d -->
    <details class="dtype-group" id="grp-crypto-1d" data-state="done">
      <summary class="dtype-summary" id="sum-crypto-1d">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1d">日K 1d</span><span class="sum-title">全 17 所创世至今不复权日线</span></div>
        <div class="sum-desc">点击展开：12 家永续合约 + 12 家现货明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-perp">永续合约 Perp</span> 12 家平台（8 家 CEX + 4 家链上永续）</div>
            <div class="sub-block-meta" id="meta-c1d-perp">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币永续合约日K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖说明';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">存储分区与日更说明</th>
                <th scope="col" style="width:96px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:100px;">文件 / 币对</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-c1d-perp"></tbody>
            </table>
          </div>
        </div>
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-spot">现货 Spot</span> 12 家平台（7 家 CEX + 5 家链上现货 DEX）</div>
            <div class="sub-block-meta" id="meta-c1d-spot">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币现货日K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖说明';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">存储分区与日更说明</th>
                <th scope="col" style="width:96px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:100px;">文件 / 币对</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-c1d-spot"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <!-- 1.2 加密 分K 1m -->
    <details class="dtype-group" id="grp-crypto-1m" data-state="done">
      <summary class="dtype-summary" id="sum-crypto-1m">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1m">分K 1m</span><span class="sum-title">全 17 所全历史 1 分钟 K 线</span></div>
        <div class="sum-desc">点击展开：12 家永续合约 + 12 家现货明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-perp">永续合约 Perp</span> 12 家平台（按币种+年份分片）</div>
            <div class="sub-block-meta" id="meta-c1m-perp">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币永续合约分K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖说明';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">存储分区与覆盖说明</th>
                <th scope="col" style="width:96px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:100px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-c1m-perp"></tbody>
            </table>
          </div>
        </div>
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-spot">现货 Spot</span> 12 家平台（按币种+年份分片）</div>
            <div class="sub-block-meta" id="meta-c1m-spot">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币现货分K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖说明';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">存储分区与覆盖说明</th>
                <th scope="col" style="width:96px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:100px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-c1m-spot"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <!-- 1.3 加密 逐笔 Trades -->
    <details class="dtype-group" id="grp-crypto-trades" data-state="warn" open>
      <summary class="dtype-summary" id="sum-crypto-trades">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-trade">逐笔 Trades</span><span class="sum-title">2025-10-11 暴跌 ±24h 全 17 所 BTC + 36h 全市场</span></div>
        <div class="sum-desc">点击展开：永续合约逐笔 + 现货逐笔（含付费/凭证渠道）</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-perp">永续合约 Perp</span> 2025-10-11 暴跌 ±24h (49h) BTC 逐笔（12 家合约平台）</div>
            <div class="sub-block-meta" id="meta-ctr-perp">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币永续合约逐笔明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'时间窗 / 获取渠道';--label-3:'状态';--label-4:'成交笔数 / 进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">49h 覆盖时间窗（UTC）或官方/付费获取渠道</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:210px;">成交笔数与进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-ctr-perp"></tbody>
            </table>
          </div>
        </div>
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-spot">现货 Spot</span> 2025-10-11 暴跌 ±24h (49h) BTC 逐笔（12 家现货平台）</div>
            <div class="sub-block-meta" id="meta-ctr-spot">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币现货逐笔明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'时间窗 / 获取渠道';--label-3:'状态';--label-4:'成交笔数 / 进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">49h 覆盖时间窗（UTC）或官方/付费获取渠道</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:210px;">成交笔数与进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-ctr-spot"></tbody>
            </table>
          </div>
        </div>
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-extra">扩展逐笔专库</span> 10.11 币安全市场 36h（合约/现货）+ BTC 历史日常逐笔</div>
            <div class="sub-block-meta" id="meta-ctr-extra">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币扩展逐笔库" class="table-wrapper">
            <table class="task-table" style="--label-2:'范围说明';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">逐笔专库名称</th>
                <th scope="col">覆盖品种、市场与暂停策略说明</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:210px;">进度 / 当前节点</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-ctr-extra"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <!-- 1.4 加密 深度 L2 -->
    <details class="dtype-group" id="grp-crypto-depth" data-state="warn">
      <summary class="dtype-summary" id="sum-crypto-depth">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-depth">深度 L2</span><span class="sum-title">订单簿深度与未录入平台官方购买渠道</span></div>
        <div class="sum-desc">点击展开：永续合约 L2 + 现货 L2（未录入项附调研购买链接与月费）</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-perp">永续合约 Perp</span> 12 家合约平台历史 L2 深度与购买渠道</div>
            <div class="sub-block-meta" id="meta-cdp-perp">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币永续合约深度明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'深度档位 / 购买渠道';--label-3:'状态';--label-4:'录入情况';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">已落盘档位说明，或已调研付费购买渠道（含官方直达链接与月费）</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入状态</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-cdp-perp"></tbody>
            </table>
          </div>
        </div>
        <div class="sub-block">
          <div class="sub-block-head">
            <div class="sub-block-title"><span class="mkt-pill mp-spot">现货 Spot</span> 12 家现货平台历史 L2 / 池子深度与购买渠道</div>
            <div class="sub-block-meta" id="meta-cdp-spot">--</div>
          </div>
          <div tabindex="0" role="region" aria-label="加密货币现货深度明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'深度档位 / 购买渠道';--label-3:'状态';--label-4:'录入情况';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:210px;">交易所 / 链上平台</th>
                <th scope="col">已落盘档位说明，或已调研付费购买渠道（含官方直达链接与月费）</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入状态</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-cdp-spot"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <!-- 1.5 加密 衍生品因子 -->
    <details class="dtype-group" id="grp-crypto-deriv" data-state="done">
      <summary class="dtype-summary" id="sum-crypto-deriv">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-deriv">衍生品因子</span><span class="sum-title">资金费率 · 5m 持仓多空比 · 1s BVOL · 标记价</span></div>
        <div class="sum-desc">点击展开：币安全量 975 合约历年衍生品因子明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="加密货币衍生品因子明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">衍生品数据项</th>
                <th scope="col">时间范围、颗粒度与存储分区</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-cderiv"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>
  </section>

  <!-- ==================== 市场二：全球股票 ==================== -->
  <section class="market-section" data-section="equities" id="sec-equities">
    <div class="sec-head">
      <div class="sec-title-wrap">
        <span class="sec-accent ac-equity" aria-hidden="true"></span>
        <h2>全球股票 · A 股 / 港股 / 美股（按数据类型折叠）</h2>
      </div>
      <div class="sec-meta" id="meta-equities"></div>
    </div>

    <details class="dtype-group" id="grp-eq-1d" data-state="done">
      <summary class="dtype-summary" id="sum-eq-1d">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1d">日K 1d</span><span class="sum-title">A 股 / 港股 / 美股全市场 22 年不复权日线</span></div>
        <div class="sum-desc">点击展开：三大市场日K与复权因子明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="全球股票日K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">市场板块</th>
                <th scope="col">覆盖标的、退市包含与日更说明</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-eq-1d"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-eq-1m" data-state="run" open>
      <summary class="dtype-summary" id="sum-eq-1m">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1m">分K 1m</span><span class="sum-title">A 股在市 5,582 只 + 港美核心 1,200 只 1m</span></div>
        <div class="sum-desc">点击展开：A 股实时拉取中 · 港股 / 美股已就绪</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="全球股票分K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">市场板块</th>
                <th scope="col">标的范围与拉取通道说明</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">实时进度 / 当前节点</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-eq-1m"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-eq-pit" data-state="done">
      <summary class="dtype-summary" id="sum-eq-pit">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-pit">财报 PIT</span><span class="sum-title">美股 SEC + A 股三表 / 扣非 / 分红除权 + 汇率</span></div>
        <div class="sum-desc">点击展开：无未来函数带真实公告日基本面明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="全球股票财报PIT明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">基本面数据集</th>
                <th scope="col">覆盖主体、公告日校验与存储路径</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-eq-pit"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>
  </section>

  <!-- ==================== 市场三：国内期货与期权 ==================== -->
  <section class="market-section" data-section="futures" id="sec-futures">
    <div class="sec-head">
      <div class="sec-title-wrap">
        <span class="sec-accent ac-futures" aria-hidden="true"></span>
        <h2>国内期货与期权 · 6 大期交所 100 品种（按数据类型折叠）</h2>
      </div>
      <div class="sec-meta" id="meta-futures"></div>
    </div>

    <details class="dtype-group" id="grp-fut-1d" data-state="done">
      <summary class="dtype-summary" id="sum-fut-1d">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1d">日K 1d</span><span class="sum-title">全 6 所 100 品种日K · 结算价 · 主力换月映射</span></div>
        <div class="sum-desc">点击展开：中证1000(IM) + 其余 99 品种全历史日K明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="国内期货日K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">期货板块</th>
                <th scope="col">覆盖交易所、合约数量与存储路径</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">录入进度</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-fut-1d"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-fut-1m" data-state="run" open>
      <summary class="dtype-summary" id="sum-fut-1m">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-1m">分K 1m</span><span class="sum-title">全 6 所 100 品种 2016~2026 分K (含 OI)</span></div>
        <div class="sum-desc">点击展开：IM 已完成 · 其余 99 品种后台持续拉取中</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="国内期货分K明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">期货板块</th>
                <th scope="col">覆盖品种、持仓量 OI 与存储路径</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:205px;">实时进度 / 当前节点</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-fut-1m"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-fut-tick" data-state="run" open>
      <summary class="dtype-summary" id="sum-fut-tick">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-tick">500ms Tick</span><span class="sum-title">IM 全 56 合约 + 8,196 合约 10 天风控队列</span></div>
        <div class="sum-desc">点击展开：中证1000历史 + 快期客户端实时拉取队列状态</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="国内期货500ms Tick明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'风控与覆盖范围';--label-3:'状态';--label-4:'进度 / 当前合约';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">Tick 队列模块</th>
                <th scope="col">覆盖范围、防封策略与客户端桥接说明</th>
                <th scope="col" style="width:108px;">状态</th>
                <th scope="col" style="width:215px;">实时进度 / 当前节点</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-fut-tick"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-fut-opt-live" data-state="live">
      <summary class="dtype-summary" id="sum-fut-opt-live">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-live">期权 &amp; 实时录制</span><span class="sum-title">MO 全 3,456 期权日K + 天勤盘中无损实录</span></div>
        <div class="sum-desc">点击展开：MO 期权与盘中实时录制心跳明细</div>
        <div class="sum-badge-slot"><span class="badge b-wait">加载中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="国内期权与盘中实录明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'覆盖范围';--label-3:'状态';--label-4:'进度 / 心跳';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">期权 / 实录模块</th>
                <th scope="col">标的范围与录制频率说明</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:210px;">状态 / 实时笔数</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-fut-opt-live"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>
  </section>

  <!-- ==================== 市场四：系统同步与接口 ==================== -->
  <section class="market-section" data-section="system" id="sec-system">
    <div class="sec-head">
      <div class="sec-title-wrap">
        <span class="sec-accent ac-sys" aria-hidden="true"></span>
        <h2>系统每日自动增量、跨盘灾备与统一 `/v1` 接口</h2>
      </div>
      <div class="sec-meta" id="meta-system"></div>
    </div>

    <details class="dtype-group" id="grp-sys-ops" data-state="live">
      <summary class="dtype-summary" id="sum-sys-ops">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-sys">运维调度</span><span class="sum-title">全市场每日定时增量 + GM7 → WD 8TB 跨盘灾备</span></div>
        <div class="sum-desc">点击展开：定时调度状态与冷盘镜像体积</div>
        <div class="sum-badge-slot"><span class="badge b-live">守护运行中</span></div>
        <div class="sum-prog-slot"></div>
        <div class="sum-stat sum-files-slot">--</div>
        <div class="sum-stat sum-size-slot">--</div>
      </summary>
      <div class="dtype-body">
        <div class="sub-block">
          <div tabindex="0" role="region" aria-label="系统运维与灾备明细" class="table-wrapper">
            <table class="task-table" style="--label-2:'执行说明';--label-3:'状态';--label-4:'状态 / 更新时间';--label-5:'文件数';--label-6:'磁盘占用';">
              <thead><tr>
                <th scope="col" class="col-idx">#</th>
                <th scope="col" style="width:230px;">系统服务</th>
                <th scope="col">调度周期与同步范围</th>
                <th scope="col" style="width:102px;">状态</th>
                <th scope="col" style="width:210px;">最近同步状态</th>
                <th scope="col" style="width:95px;">文件数</th>
                <th scope="col" style="width:98px;">磁盘占用</th>
              </tr></thead>
              <tbody id="tb-sys-ops"></tbody>
            </table>
          </div>
        </div>
      </div>
    </details>

    <details class="dtype-group" id="grp-sys-api" data-state="done">
      <summary class="dtype-summary">
        <div class="sum-left"><span class="chev">▸</span><span class="dtype dt-sys">/v1 API</span><span class="sum-title">常用统一数据接口一键实测样例</span></div>
        <div class="sum-desc">点击展开：17 所 BTC 48h 逐笔 · 10.11 复盘 · 期货主连 · 股票 PIT</div>
        <div class="sum-badge-slot"><span class="badge b-done">在线</span></div>
        <div class="sum-prog-slot"><div class="prog-body"><div class="prog-top"><span><b>100.0%</b></span><span class="prog-cnt">REST JSON / CSV / Parquet</span></div><progress class="task-progress p-done" max="100" value="100" aria-label="API 在线状态 100%"></progress></div></div>
        <div class="sum-stat sum-files-slot">6 组样例</div>
        <div class="sum-stat sum-size-slot">/v1/*</div>
      </summary>
      <div class="dtype-body">
        <ul class="api-list">
          <li>[17所BTC 48h逐笔] <a href="/v1/ticks?sid=CRYPTO:OKX:BTCUSDT-PERP&start=2025-10-10T21:19:00Z&end=2025-10-10T21:21:00Z&limit=20" target="_blank">OKX BTC永续</a> · <a href="/v1/ticks?sid=CRYPTO:BYBIT:BTCUSDT-PERP&start=2025-10-10T21:19:00Z&end=2025-10-10T21:21:00Z&limit=20" target="_blank">Bybit BTC永续</a> · <a href="/v1/ticks?sid=CRYPTO:GATE:BTCUSDT-SPOT&start=2025-10-10T21:19:00Z&end=2025-10-10T21:21:00Z&limit=20" target="_blank">Gate BTC现货</a> · <a href="/v1/ticks?sid=CRYPTO:COINBASE:BTCUSD-SPOT&start=2025-10-10T21:19:00Z&end=2025-10-10T21:21:00Z&limit=20" target="_blank">Coinbase BTC现货</a></li>
          <li>[10.11多表复盘] <a href="/v1/trace/btc?start=2025-10-10T20:50:00Z&end=2025-10-10T22:00:00Z" target="_blank">BTC 暴跌窗口多表对齐</a> · <a href="/v1/trace/crash1011?symbol=ETHUSDT&start=2025-10-10T20:50:00Z&end=2025-10-10T22:00:00Z" target="_blank">ETH 10.11多表对齐</a> · <a href="/v1/bars?sid=CRYPTO:BINANCE:BTCUSDT-PERP&interval=1s&start=2025-10-10T21:18:00Z&end=2025-10-10T21:22:00Z" target="_blank">BTC 1秒线实时合成</a></li>
          <li>[多所日K/分K] <a href="/v1/bars?sid=CRYPTO:OKX:BTCUSDT-PERP&interval=1d&start=2026-01-01&end=2026-12-04" target="_blank">OKX BTC日K</a> · <a href="/v1/bars?sid=CRYPTO:HYPERLIQUID:BTCUSDC-PERP&interval=1d&start=2026-01-01&end=2026-12-04" target="_blank">Hyperliquid BTC日K</a></li>
          <li>[国内期货全系] <a href="/v1/bars?sid=FUT:CFFEX:IM&interval=1m&start=2026-11-01&end=2026-12-04&limit=20" target="_blank">IM主力连续1m</a> · <a href="/v1/bars?sid=FUT:SHFE:AU&interval=1d&start=2026-01-01&end=2026-12-04&limit=20" target="_blank">沪金AU主连日K</a> · <a href="/v1/futures/ticks?symbol=IM2612&limit=20" target="_blank">IM2612 500ms Tick</a> · <a href="/v1/futures/contracts?kind=main_mapping&limit=30" target="_blank">逐日主力映射表</a></li>
          <li>[全球股票/PIT] <a href="/v1/bars?sid=EQ:CN:600519.SH&interval=1d&start=2026-01-01&end=2026-12-04" target="_blank">茅台 600519.SH</a> · <a href="/v1/bars?sid=EQ:HKEX:00700&interval=1d&start=2026-01-01&end=2026-12-04" target="_blank">腾讯 00700</a> · <a href="/v1/factors?sid=EQ:US:AAPL&start=2026-10-01&end=2026-12-04" target="_blank">AAPL PIT估值因子</a></li>
          <li>[全库目录] <a href="/v1/catalog" target="_blank">/v1/catalog 资产总目录</a> · <a href="/v1/symbols?asset=futures_cn" target="_blank">/v1/symbols 期货标的检索</a> · <a href="/v1/status" target="_blank">/v1/status 原始 JSON</a></li>
        </ul>
      </div>
    </details>
  </section>
</div>

<script>
let activeMarket = 'all';
let onlyPending = false;

// 17-venue master directory (exact Step 745 researched channels & URLs)
const PERP_VENUES = [
  { id: 'binance', label: 'Binance (币安)', kind: 'CEX' },
  { id: 'okx', label: 'OKX', kind: 'CEX' },
  { id: 'bybit', label: 'Bybit', kind: 'CEX' },
  { id: 'gate', label: 'Gate.io', kind: 'CEX' },
  { id: 'bitget', label: 'Bitget', kind: 'CEX' },
  { id: 'mexc', label: 'MEXC', kind: 'CEX' },
  { id: 'coinbase', label: 'Coinbase INTX', kind: 'CEX' },
  { id: 'deribit', label: 'Deribit', kind: 'CEX' },
  { id: 'hyperliquid', label: 'Hyperliquid', kind: '链上' },
  { id: 'dydx', label: 'dYdX v4', kind: '链上' },
  { id: 'gmx', label: 'GMX v2 (ARB)', kind: '链上' },
  { id: 'jupiter', label: 'Jupiter Perps (SOL)', kind: '链上' }
];

const SPOT_VENUES = [
  { id: 'binance', label: 'Binance (币安)', kind: 'CEX' },
  { id: 'okx', label: 'OKX', kind: 'CEX' },
  { id: 'bybit', label: 'Bybit', kind: 'CEX' },
  { id: 'gate', label: 'Gate.io', kind: 'CEX' },
  { id: 'bitget', label: 'Bitget', kind: 'CEX' },
  { id: 'mexc', label: 'MEXC', kind: 'CEX' },
  { id: 'coinbase', label: 'Coinbase', kind: 'CEX' },
  { id: 'uniswap', label: 'Uniswap V3 (ETH/ARB/Base)', kind: '链上' },
  { id: 'pancakeswap', label: 'PancakeSwap V3 (BSC)', kind: '链上' },
  { id: 'curve', label: 'Curve (ETH Tricrypto)', kind: '链上' },
  { id: 'aerodrome', label: 'Aerodrome (Base)', kind: '链上' },
  { id: 'raydium', label: 'Raydium (Solana)', kind: '链上' }
];

// Researched purchase / access channels for historical L2 depth (and credential-gated trades)
const DEPTH_CHANNELS = {
  binance: {
    note: '毫秒级完整历史 L2 需付费（1天延迟）；当前仅免费落盘了 30s ±0.2%~±5% 百分比挂单厚度',
    links: [
      { text: 'Crypto Lake ($80/月 · 前100币)', url: 'https://crypto-lake.com' },
      { text: 'Tardis ($700~$1200/月 · 全市场)', url: 'https://tardis.dev' },
      { text: 'CoinAPI Flat Files ($64/月起)', url: 'https://www.coinapi.io/products/flat-files' }
    ]
  },
  bitget: {
    note: '历史 L2 深度为付费渠道（1天延迟）',
    links: [
      { text: 'Tardis ($700~$1200/月 · 2024-11起)', url: 'https://tardis.dev' },
      { text: 'CoinAPI ($64/月起)', url: 'https://www.coinapi.io/products/flat-files' }
    ]
  },
  mexc: {
    note: '历史 L2 深度为付费渠道（2026-06起 Tardis；更早历史走 CoinAPI）',
    links: [
      { text: 'CoinAPI Flat Files ($64/月起)', url: 'https://www.coinapi.io/products/flat-files' },
      { text: 'Tardis ($700~$1200/月)', url: 'https://tardis.dev' }
    ]
  },
  coinbase: {
    note: '历史 L2 / L3 订单簿深度为付费渠道（1天延迟）',
    links: [
      { text: 'Crypto Lake ($80/月 · 主流币)', url: 'https://crypto-lake.com' },
      { text: 'Tardis ($1200/月 · 全品种含L3)', url: 'https://tardis.dev' }
    ]
  },
  deribit: {
    note: '全期权链 + 永续历史 L2 深度为付费渠道（1天延迟）',
    links: [
      { text: 'Tardis ($1200/月 · 全期权+永续)', url: 'https://tardis.dev' },
      { text: 'CoinAPI ($64/月起)', url: 'https://www.coinapi.io/products/flat-files' }
    ]
  },
  hyperliquid: {
    note: '官方 AWS S3 Requester-Pays 归档桶（~$0.09/GB 流量费）或 Tardis 连续无缺口',
    links: [
      { text: 'Hyperliquid AWS S3 官方文档 (~$0.09/GB)', url: 'https://hyperliquid.gitbook.io/hyperliquid-docs/historical-data' },
      { text: 'Tardis 通票', url: 'https://tardis.dev' }
    ]
  },
  dydx: {
    note: '历史 L2 订单簿深度为付费渠道（1天延迟，2024-08起）',
    links: [
      { text: 'Tardis ($700~$1200/月 · 2024-08起)', url: 'https://tardis.dev' }
    ]
  },
  gmx: {
    note: '预言机零滑点机制（无传统 L2 挂单簿，池子剩余额度链上免费可查）',
    links: []
  },
  jupiter: {
    note: '预言机零滑点机制（无传统 L2 挂单簿，池子额度与 Pyth 喂价链上免费）',
    links: []
  },
  uniswap: {
    note: '链上免费 0 延迟（按区块流动性事件还原池子深度与滑点，暂未落盘 L2 表）',
    links: []
  },
  pancakeswap: {
    note: '链上免费 0 延迟（按区块流动性事件还原池子深度与滑点，暂未落盘 L2 表）',
    links: []
  },
  curve: {
    note: '链上免费 0 延迟（按区块池子储备计算滑点，暂未落盘 L2 表）',
    links: []
  },
  aerodrome: {
    note: '链上免费 0 延迟（按区块池子储备/CLMM区间计算滑点，暂未落盘 L2 表）',
    links: []
  },
  raydium: {
    note: '无传统挂单簿（按 CLMM 池子区间算滑点），大批量历史区块回溯需付费 RPC',
    links: [
      { text: 'Helius ($49~$249/月)', url: 'https://www.helius.dev' },
      { text: 'Bitquery ($49~$249/月)', url: 'https://bitquery.io' }
    ]
  }
};

const TRADE_GATED_CHANNELS = {
  hyperliquid: [
    { text: 'Hyperliquid AWS S3 (~$0.09/GB)', url: 'https://hyperliquid.gitbook.io/hyperliquid-docs/historical-data' },
    { text: 'Tardis 通票', url: 'https://tardis.dev' }
  ],
  mexc: [
    { text: 'CoinAPI Flat Files ($64/月起)', url: 'https://www.coinapi.io/products/flat-files' },
    { text: 'Tardis (2026-06起)', url: 'https://tardis.dev' }
  ],
  raydium: [
    { text: 'Helius ($49~$249/月)', url: 'https://www.helius.dev' },
    { text: 'Bitquery', url: 'https://bitquery.io' }
  ],
  jupiter: [
    { text: 'Helius ($49~$249/月)', url: 'https://www.helius.dev' },
    { text: 'Bitquery', url: 'https://bitquery.io' }
  ]
};

function esc(s) {
  return String(s == null ? '' : s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function fmtSize(mb) {
  const n = Number(mb || 0);
  if (n >= 1024) return (n / 1024).toFixed(2) + ' GB';
  return n.toFixed(2) + ' MB';
}

function fmtInt(n) {
  return Number(n || 0).toLocaleString('zh-CN');
}

function fmtUtcShort(iso) {
  if (!iso) return '';
  try {
    const d = new Date(iso);
    if (isNaN(d.getTime())) return iso;
    return d.toLocaleString('zh-CN', { hour12: false, month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' });
  } catch (_) {
    return iso;
  }
}

function stageObj(map, curKey, key, totalFallback) {
  if (map && map[key]) {
    return {
      pct: Number(map[key].pct || 0),
      countText: `${fmtInt(map[key].done)}/${fmtInt(map[key].total)}`,
      detail: map[key].detail || '',
      updatedAt: map[key].updated_at_utc || '',
      active: curKey === key && Number(map[key].pct || 0) < 100
    };
  }
  return { pct: 0, countText: totalFallback ? `0/${fmtInt(totalFallback)}` : '', detail: '', updatedAt: '', active: curKey === key };
}

function renderLinks(links) {
  if (!links || !links.length) return '';
  return `<div class="buy-wrap">${links.map(l =>
    `<a class="buy-link" href="${esc(l.url)}" target="_blank" rel="noopener noreferrer">↗ ${esc(l.text)}</a>`
  ).join('')}</div>`;
}

function badgeMeta(state, statusText) {
  const map = {
    done: ['b-done', '已完成', 'p-done'],
    run: ['b-run', '拉取中', 'p-run'],
    live: ['b-live', '实时录制', 'p-live'],
    warn: ['b-warn', '待补/部分', 'p-warn'],
    wait: ['b-wait', '排队/暂停', 'p-wait'],
    none: ['b-none', '未录入', 'p-none']
  };
  const [bCls, defTxt, pCls] = map[state] || map.wait;
  return { bCls, bTxt: statusText || defTxt, pCls };
}

function updateSummary(groupId, sumId, cfg) {
  const grp = document.getElementById(groupId);
  const sum = document.getElementById(sumId);
  if (!grp || !sum) return;
  grp.dataset.state = cfg.state || 'done';
  const pctNum = Math.min(100, Math.max(0, Number(cfg.pct || 0)));
  const { bCls, bTxt, pCls } = badgeMeta(cfg.state || 'done', cfg.statusText);
  const descEl = sum.querySelector('.sum-desc');
  const badgeSlot = sum.querySelector('.sum-badge-slot');
  const progSlot = sum.querySelector('.sum-prog-slot');
  const filesSlot = sum.querySelector('.sum-files-slot');
  const sizeSlot = sum.querySelector('.sum-size-slot');
  if (descEl && cfg.desc) descEl.textContent = cfg.desc;
  if (badgeSlot) badgeSlot.innerHTML = `<span class="badge ${bCls}">${esc(bTxt)}</span>`;
  if (progSlot) {
    progSlot.innerHTML = `<div class="prog-body">
      <div class="prog-top"><span><b>${pctNum.toFixed(1)}%</b></span><span class="prog-cnt">${esc(cfg.countText || '')}</span></div>
      <progress class="task-progress ${pCls}" max="100" value="${pctNum.toFixed(1)}" aria-label="${esc(cfg.ariaLabel || groupId)} ${pctNum.toFixed(1)}%"></progress>
    </div>`;
  }
  if (filesSlot) filesSlot.textContent = cfg.filesText != null ? cfg.filesText : `${fmtInt(cfg.files || 0)} 文件`;
  if (sizeSlot) sizeSlot.innerHTML = `<b>${fmtSize(cfg.size_mb)}</b>`;
}

function renderDetailRow(item) {
  const pctNum = Math.min(100, Math.max(0, Number(item.pct || 0)));
  const state = item.state || (pctNum >= 100 ? 'done' : (pctNum > 0 ? 'run' : 'none'));
  const { bCls, bTxt, pCls } = badgeMeta(state, item.statusText);
  const hideRow = onlyPending && state === 'done';
  const vtCls = item.kind === 'CEX' ? 'vt-cex' : (item.kind === '链上' ? 'vt-dex' : 'vt-mkt');
  const kindBadge = item.kind ? `<span class="vtype ${vtCls}">${esc(item.kind)}</span>` : '';
  const filesTxt = item.filesText != null ? esc(item.filesText) : `${fmtInt(item.files || 0)} 文件`;
  const detailLine = item.detail ? `<div class="prog-detail">${esc(item.detail)}</div>` : '';
  const countSpan = item.countText ? `<span class="prog-cnt">${esc(item.countText)}</span>` : '';

  return `<tr data-state="${esc(state)}"${hideRow ? ' hidden' : ''}>
    <td class="col-idx">—</td>
    <th scope="row">
      <div class="row-head-top">${kindBadge}<span class="title-cn">${esc(item.name)}</span></div>
      ${item.code ? `<div class="code-tag">${esc(item.code)}</div>` : ''}
    </th>
    <td><div class="note">${esc(item.desc || '')}${renderLinks(item.links)}</div></td>
    <td><span class="badge ${bCls}">${esc(bTxt)}</span></td>
    <td class="prog-cell">
      <div class="prog-body">
        <div class="prog-top"><span><b>${pctNum.toFixed(1)}%</b></span>${countSpan}</div>
        <progress class="task-progress ${pCls}" max="100" value="${pctNum.toFixed(1)}" aria-label="${esc(item.name)} ${pctNum.toFixed(1)}%"></progress>
        ${detailLine}
      </div>
    </td>
    <td class="mono">${filesTxt}</td>
    <td class="mono"><b>${item.sizeText != null ? esc(item.sizeText) : fmtSize(item.size_mb)}</b></td>
  </tr>`;
}

function renumberTaskTables() {
  document.querySelectorAll('table.task-table tbody').forEach(tb => {
    let seq = 0;
    Array.from(tb.rows).forEach(tr => {
      if (tr.hidden) return;
      seq += 1;
      const cell = tr.querySelector('td.col-idx');
      if (cell) cell.textContent = String(seq);
    });
  });
}

function applyFilters() {
  document.querySelectorAll('.filter-btn').forEach(btn => {
    btn.setAttribute('aria-pressed', btn.dataset.market === activeMarket ? 'true' : 'false');
  });
  document.querySelectorAll('.market-section').forEach(sec => {
    sec.hidden = !(activeMarket === 'all' || sec.dataset.section === activeMarket);
  });
  document.querySelectorAll('details.dtype-group').forEach(grp => {
    const st = grp.dataset.state || 'done';
    grp.hidden = onlyPending && st === 'done';
  });
  document.querySelectorAll('table.task-table tbody tr[data-state]').forEach(tr => {
    tr.hidden = onlyPending && tr.dataset.state === 'done';
  });
  renumberTaskTables();
}

document.querySelectorAll('.filter-btn').forEach(btn => {
  btn.addEventListener('click', () => { activeMarket = btn.dataset.market; applyFilters(); });
});
document.getElementById('toggle-only-pending').addEventListener('change', e => {
  onlyPending = !!e.target.checked; applyFilters();
});
document.getElementById('btn-expand-all').addEventListener('click', () => {
  document.querySelectorAll('details.dtype-group').forEach(d => { if (!d.hidden) d.open = true; });
});
document.getElementById('btn-collapse-all').addEventListener('click', () => {
  document.querySelectorAll('details.dtype-group').forEach(d => { d.open = false; });
});

const API_BASE = location.pathname.startsWith('/oi-monitor/') ? '/oi-monitor' : '';
if (API_BASE) {
  const nCon = document.getElementById('nav-console');
  const nOi = document.getElementById('nav-oi');
  const nRad = document.getElementById('nav-radar');
  const nDoc = document.getElementById('nav-docs');
  if (nCon) nCon.href = API_BASE + '/console';
  if (nOi) nOi.href = API_BASE + '/';
  if (nRad) nRad.href = API_BASE + '/radar';
  if (nDoc) nDoc.href = API_BASE + '/docs';
  const statusLink = document.querySelector('#grp-sys-api a[href="/v1/status"]');
  if (statusLink) statusLink.href = API_BASE + '/v1/status';
}

async function refresh() {
  try {
    const r = await fetch(API_BASE + '/v1/status', { cache: 'no-store' });
    if (!r.ok) throw new Error('HTTP ' + r.status);
    const j = await r.json();

    const nasUp = j.nas_upstream || null;
    const bannerEl = document.getElementById('nas-status-banner');
    const filterBarEl = document.querySelector('.filter-bar');
    if (nasUp && nasUp.mode === 'offline') {
      if (bannerEl) {
        bannerEl.className = 'nas-banner is-offline';
        bannerEl.hidden = false;
        const errHint = nasUp.error ? `（${nasUp.error}）` : '';
        bannerEl.textContent = `🔴 本地 NAS 数据湖当前离线或暂不可达${errHint}，已暂停展示本机空目录，避免显示虚假 0% 数据。NAS 恢复在线后将自动同步真实状态。`;
      }
      if (filterBarEl) filterBarEl.hidden = true;
      document.querySelectorAll('.market-section').forEach(sec => { sec.hidden = true; });
      document.getElementById('kpi-active').textContent = 'NAS 离线';
      document.getElementById('kpi-active-sub').textContent = '等待本地 NAS 恢复连接（每 15 秒重试）';
      document.getElementById('kpi-hot').textContent = 'NAS 离线';
      document.getElementById('kpi-hot-sub').textContent = '4TB NVMe 热盘位于本地 NAS，当前暂不可达';
      document.getElementById('kpi-cold').textContent = 'NAS 离线';
      document.getElementById('kpi-cold-sub').textContent = '8TB 红盘冷湖与灾备位于本地 NAS';
      document.getElementById('kpi-tick-q').textContent = 'NAS 离线';
      document.getElementById('kpi-tick-q-sub').textContent = '无法读取本地队列进度';
      document.getElementById('last-update').innerHTML =
        `<span class="pulse-dot" style="background:#f87171;"></span><span>NAS 离线 · 检查时间 ${new Date().toLocaleTimeString('zh-CN', { hour12: false })}</span>`;
      return;
    }
    if (filterBarEl) filterBarEl.hidden = false;
    if (bannerEl) {
      if (nasUp && nasUp.mode === 'stale') {
        const mins = Math.max(1, Math.round((nasUp.cache_age_sec || 0) / 60));
        const errHint = nasUp.error ? `（${nasUp.error}）` : '';
        bannerEl.className = 'nas-banner';
        bannerEl.hidden = false;
        bannerEl.textContent = `⚠️ 本地 NAS 暂时离线${errHint}，当前显示约 ${mins} 分钟前同步的真实缓存快照，恢复连接后自动刷新。`;
      } else {
        bannerEl.hidden = true;
      }
    }

    const ds = j.lake?.clean_datasets || {};
    const cm = j.crypto_matrix || {};
    const m1d = cm.bars_1d || { perp: {}, spot: {} };
    const m1m = cm.bars_1m || { perp: {}, spot: {} };
    const mL2 = cm.depth_l2 || {};
    const mTr36 = cm.trades_1011_36h || {};

    const b1m = j.lake?.bars_1m_breakdown || {};
    const t1d = j.tier1_deriv || {}, t1ds = t1d.stages || {};
    const t1e = j.tier1_equities || {}, t1es = t1e.stages || {}, t1ecur = t1e.current_stage || '';
    const t1f = j.tier1_files || {};
    const cr = j.crash_20251011 || {}, cs = cr.stages || {}, ccur = cr.current_stage || '', cfiles = j.crash_20251011_files || {}, cmeta = cr.scope || {};
    const btcBf = j.btc_backfill || {}, btcStages = btcBf.stages || {};
    const b48 = j.crash_20251011_btc_48h || {}, b48v = b48.venues || {}, b48f = j.crash_20251011_btc_48h_files || {};
    const p1q = j.phase1_queue || {}, p1qs = p1q.stages || {}, p1qcur = p1q.current_stage || '';
    const eq1m = j.equities_1m_files || {};
    const csi = j.csi1000 || {}, csis = csi.stages || {}, csicur = csi.current_stage || '', csif = j.csi1000_files || {};
    const futAll = j.futures_all_1d_1m || {}, futSt = futAll.stages || {}, futCur = futAll.current_stage || '', futF = j.futures_all_files || {};
    const tickQ = j.futures_ticks_queue || {};
    const dfs = j.daily_full_sync || {}, dfsSt = dfs.stages || {};
    const liveQ = j.live_quotes_meta || {};

    // ============ 1. 加密货币：日K (1d) ============
    const bn1dSync = dfsSt.binance_1d ? `日更 ${fmtUtcShort(dfsSt.binance_1d.updated_at_utc)}` : '全历史已入湖';
    const t21dSync = dfsSt.tier2_16venues_1d ? `日更 ${fmtUtcShort(dfsSt.tier2_16venues_1d.updated_at_utc)}` : '全历史已入湖';

    let c1dPerpF = 0, c1dPerpMb = 0, c1dPerpDone = 0;
    const c1dPerpRows = PERP_VENUES.map(v => {
      const st = m1d.perp?.[v.id] || { files: 0, size_mb: 0 };
      c1dPerpF += st.files; c1dPerpMb += st.size_mb;
      if (st.files > 0) c1dPerpDone++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `bars_1d/exchange=${v.id}/market=perp`,
        desc: v.id === 'binance' ? `全量永续（含已退市防幸存者偏差）· ${bn1dSync}` : `全历史不复权永续日K · ${t21dSync}`,
        state: st.files > 0 ? 'done' : 'none',
        statusText: st.files > 0 ? '已完成' : '未录入',
        pct: st.files > 0 ? 100 : 0,
        countText: `${fmtInt(st.files)} 合约`,
        filesText: `${fmtInt(st.files)} 币对`,
        size_mb: st.size_mb
      });
    });

    let c1dSpotF = 0, c1dSpotMb = 0, c1dSpotDone = 0;
    const c1dSpotRows = SPOT_VENUES.map(v => {
      const st = m1d.spot?.[v.id] || { files: 0, size_mb: 0 };
      c1dSpotF += st.files; c1dSpotMb += st.size_mb;
      if (st.files > 0) c1dSpotDone++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `bars_1d/exchange=${v.id}/market=spot`,
        desc: v.id === 'binance' ? `全量 USDT 现货日K · ${bn1dSync}` : `全历史不复权现货/链上池日K · ${t21dSync}`,
        state: st.files > 0 ? 'done' : 'none',
        statusText: st.files > 0 ? '已完成' : '未录入',
        pct: st.files > 0 ? 100 : 0,
        countText: `${fmtInt(st.files)} 现货对`,
        filesText: `${fmtInt(st.files)} 币对`,
        size_mb: st.size_mb
      });
    });

    document.getElementById('tb-c1d-perp').innerHTML = c1dPerpRows.join('');
    document.getElementById('tb-c1d-spot').innerHTML = c1dSpotRows.join('');
    document.getElementById('meta-c1d-perp').textContent = `${c1dPerpDone}/${PERP_VENUES.length} 所 · ${fmtInt(c1dPerpF)} 币对 · ${fmtSize(c1dPerpMb)}`;
    document.getElementById('meta-c1d-spot').textContent = `${c1dSpotDone}/${SPOT_VENUES.length} 所 · ${fmtInt(c1dSpotF)} 币对 · ${fmtSize(c1dSpotMb)}`;
    updateSummary('grp-crypto-1d', 'sum-crypto-1d', {
      state: 'done', statusText: '已完成', pct: 100,
      desc: `合约 ${c1dPerpDone}/${PERP_VENUES.length} 所 (${fmtInt(c1dPerpF)}对) · 现货 ${c1dSpotDone}/${SPOT_VENUES.length} 所 (${fmtInt(c1dSpotF)}对) · 点击展开明细`,
      countText: `17/17 平台全覆盖`,
      files: c1dPerpF + c1dSpotF, size_mb: c1dPerpMb + c1dSpotMb, ariaLabel: '加密货币日K'
    });

    // ============ 2. 加密货币：分K (1m) ============
    let c1mPerpF = 0, c1mPerpMb = 0, c1mPerpDone = 0;
    const c1mPerpRows = PERP_VENUES.map(v => {
      const st = m1m.perp?.[v.id] || { files: 0, size_mb: 0, symbols: 0 };
      const extraMb = v.id === 'binance' ? (b1m.btc_legacy_mb || 0) : 0;
      const extraF = v.id === 'binance' ? (b1m.btc_legacy_files || 0) : 0;
      c1mPerpF += st.files + extraF; c1mPerpMb += st.size_mb + extraMb;
      if (st.files > 0) c1mPerpDone++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `bars_1m/exchange=${v.id}/market=perp`,
        desc: v.id === 'binance' ? '全历史永续 1m（含近8天补平 + BTC 2017~2026 月度切片 + 实时热尾）' : '全历史永续 1m 按币种+年份分片落盘',
        state: st.files > 0 ? 'done' : 'none',
        statusText: st.files > 0 ? '已完成' : '未录入',
        pct: st.files > 0 ? 100 : 0,
        countText: `${fmtInt(st.symbols || st.files)} 币对`,
        files: st.files + extraF,
        size_mb: st.size_mb + extraMb
      });
    });

    let c1mSpotF = 0, c1mSpotMb = 0, c1mSpotDone = 0;
    const c1mSpotRows = SPOT_VENUES.map(v => {
      const st = m1m.spot?.[v.id] || { files: 0, size_mb: 0, symbols: 0 };
      c1mSpotF += st.files; c1mSpotMb += st.size_mb;
      if (st.files > 0) c1mSpotDone++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `bars_1m/exchange=${v.id}/market=spot`,
        desc: v.id === 'binance' ? '全历史现货 1m（含近8天补平 + 实时热尾）' : '全历史现货/链上池 1m 按币种+年份分片落盘',
        state: st.files > 0 ? 'done' : 'none',
        statusText: st.files > 0 ? '已完成' : '未录入',
        pct: st.files > 0 ? 100 : 0,
        countText: `${fmtInt(st.symbols || st.files)} 币对`,
        files: st.files,
        size_mb: st.size_mb
      });
    });

    document.getElementById('tb-c1m-perp').innerHTML = c1mPerpRows.join('');
    document.getElementById('tb-c1m-spot').innerHTML = c1mSpotRows.join('');
    document.getElementById('meta-c1m-perp').textContent = `${c1mPerpDone}/${PERP_VENUES.length} 所 · ${fmtInt(c1mPerpF)} 文件 · ${fmtSize(c1mPerpMb)}`;
    document.getElementById('meta-c1m-spot').textContent = `${c1mSpotDone}/${SPOT_VENUES.length} 所 · ${fmtInt(c1mSpotF)} 文件 · ${fmtSize(c1mSpotMb)}`;
    updateSummary('grp-crypto-1m', 'sum-crypto-1m', {
      state: 'done', statusText: '已完成', pct: 100,
      desc: `合约 ${c1mPerpDone}/${PERP_VENUES.length} 所 (${fmtSize(c1mPerpMb)}) · 现货 ${c1mSpotDone}/${SPOT_VENUES.length} 所 (${fmtSize(c1mSpotMb)}) · 点击展开明细`,
      countText: `17/17 平台全覆盖`,
      files: c1mPerpF + c1mSpotF, size_mb: c1mPerpMb + c1mSpotMb, ariaLabel: '加密货币分K'
    });

    // ============ 3. 加密货币：逐笔 Trades (10.11 BTC +-24h 分合约/现货 + 扩展库) ============
    function getB48Record(exId, mkt) {
      if (exId === 'mexc') return b48v['mexc_perp_spot'] || { status: 'needs_credentials', rows: 0, size_mb: 0, detail: 'MEXC 官方无免费历史逐笔归档' };
      return b48v[`${exId}_${mkt}`] || null;
    }

    let trPerpRowsCnt = 0, trPerpDone = 0, trPerpMb = 0, trPerpRunning = 0;
    const trPerpHtml = PERP_VENUES.map(v => {
      const rec = getB48Record(v.id, 'perp');
      if (!rec) {
        return renderDetailRow({
          kind: v.kind, name: v.label, code: '未纳入 49h BTC 永续逐笔（仅采集现货或非主力BTC）',
          desc: v.id === 'coinbase' ? 'Coinbase BTC 主流动性在 BTC-USD 现货（见下方现货表，已落盘 150 万笔）' : '暂无对应 BTC 永续归档',
          state: 'none', statusText: '见现货', pct: 0, countText: '-', filesText: '0 文件', size_mb: 0
        });
      }
      const rCnt = Number(rec.rows || 0);
      const mb = Number(rec.size_mb || 0);
      trPerpRowsCnt += rCnt; trPerpMb += mb;
      let st = 'none', stTxt = '未录入', pct = 0;
      if (rec.status === 'running') { st = 'run'; stTxt = '拉取中'; pct = 45; trPerpRunning++; }
      else if (rec.status === 'needs_credentials') { st = 'wait'; stTxt = '需凭证/付费'; pct = 0; }
      else if (rCnt > 0) { st = 'done'; stTxt = '已落盘'; pct = 100; trPerpDone++; }
      else { st = 'warn'; stTxt = '待重抓(0行)'; pct = 0; }
      const win = (rec.min_utc && rec.max_utc) ? `${rec.min_utc} ~ ${rec.max_utc} UTC · ` : '';
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `crash_20251011_btc_48h/exchange=${v.id}/market=perp`,
        desc: `${win}${rec.detail || ''}`,
        links: st === 'wait' ? (TRADE_GATED_CHANNELS[v.id] || []) : [],
        state: st, statusText: stTxt, pct,
        countText: rCnt > 0 ? `${fmtInt(rCnt)} 笔` : (st === 'run' ? '扫链/下载中...' : '0 笔'),
        files: rCnt > 0 ? 1 : 0, size_mb: mb
      });
    });

    let trSpotRowsCnt = 0, trSpotDone = 0, trSpotMb = 0, trSpotRunning = 0;
    const trSpotHtml = SPOT_VENUES.map(v => {
      const rec = getB48Record(v.id, 'spot');
      const rCnt = Number(rec?.rows || 0);
      const mb = Number(rec?.size_mb || 0);
      trSpotRowsCnt += rCnt; trSpotMb += mb;
      let st = 'none', stTxt = '未录入', pct = 0;
      if (rec?.status === 'running') { st = 'run'; stTxt = '拉取中'; pct = 45; trSpotRunning++; }
      else if (rec?.status === 'needs_credentials') { st = 'wait'; stTxt = '需凭证/付费'; pct = 0; }
      else if (rCnt > 0) { st = 'done'; stTxt = '已落盘'; pct = 100; trSpotDone++; }
      else { st = 'warn'; stTxt = '待重抓(0行)'; pct = 0; }
      const win = (rec?.min_utc && rec?.max_utc) ? `${rec.min_utc} ~ ${rec.max_utc} UTC · ` : '';
      return renderDetailRow({
        kind: v.kind, name: v.label, code: `crash_20251011_btc_48h/exchange=${v.id}/market=spot`,
        desc: `${win}${rec?.detail || ''}`,
        links: st === 'wait' ? (TRADE_GATED_CHANNELS[v.id] || []) : [],
        state: st, statusText: stTxt, pct,
        countText: rCnt > 0 ? `${fmtInt(rCnt)} 笔` : (st === 'run' ? '扫链/下载中...' : '0 笔'),
        files: rCnt > 0 ? 1 : 0, size_mb: mb
      });
    });

    const btc7b = btcStages['7b_trades_historical_months'] || { done: 2, total: 197, pct: 1.0, detail: 'perp 2026-09' };
    const trExtraRows = [
      renderDetailRow({
        kind: 'CEX', name: '10.11 暴跌 36h 币安全市场 永续逐笔 (621 合约)', code: 'crash_20251011_36h/trades/exchange=binance/market=perp',
        desc: '暴跌前后 36h 币安全部 621 个活跃永续合约原始逐笔（支持任意币 1s K线合成）',
        state: 'done', statusText: '已完成', pct: 100, countText: '621 合约',
        files: mTr36.binance_perp?.files || 0, size_mb: mTr36.binance_perp?.size_mb || 0
      }),
      renderDetailRow({
        kind: 'CEX', name: '10.11 暴跌 36h 币安全市场 现货逐笔 (436 现货)', code: 'crash_20251011_36h/trades/exchange=binance/market=spot',
        desc: '暴跌前后 36h 币安全部 436 个活跃现货原始逐笔',
        state: 'done', statusText: '已完成', pct: 100, countText: '436 现货',
        files: mTr36.binance_spot?.files || 0, size_mb: mTr36.binance_spot?.size_mb || 0
      }),
      renderDetailRow({
        kind: 'CEX', name: 'BTC 创世至今日常历史逐笔（按指令暂停）', code: 'clean/trades/asset=crypto (BTCUSDT)',
        desc: '保留近期 46 文件（2.80 GB）；全历史日常逐笔按空间优先级策略性暂停',
        state: 'wait', statusText: '策略暂停', pct: Number(btc7b.pct || 1),
        countText: `${btc7b.done || 2}/${btc7b.total || 197} 月`, detail: `节点 ${btc7b.detail || 'perp 2026-09'}`,
        files: ds.trades?.parquet_files || 0, size_mb: ds.trades?.size_mb || 0
      })
    ];

    const b48VenuesDone = new Set([
      ...PERP_VENUES.filter(v => Number(getB48Record(v.id, 'perp')?.rows || 0) > 0).map(v => v.id),
      ...SPOT_VENUES.filter(v => Number(getB48Record(v.id, 'spot')?.rows || 0) > 0).map(v => v.id)
    ]).size;
    const trAnyRunning = (trPerpRunning + trSpotRunning) > 0 || b48.status === 'running';
    const trTotFiles = (b48f.files || 0) + (cfiles.e3_trades?.files || 0) + (ds.trades?.parquet_files || 0);
    const trTotMb = (b48f.size_mb || 0) + (cfiles.e3_trades?.size_mb || 0) + (ds.trades?.size_mb || 0);

    document.getElementById('tb-ctr-perp').innerHTML = trPerpHtml.join('');
    document.getElementById('tb-ctr-spot').innerHTML = trSpotHtml.join('');
    document.getElementById('tb-ctr-extra').innerHTML = trExtraRows.join('');
    document.getElementById('meta-ctr-perp').textContent = `${trPerpDone} 合约已落盘 · ${fmtInt(trPerpRowsCnt)} 笔 · ${fmtSize(trPerpMb)}`;
    document.getElementById('meta-ctr-spot').textContent = `${trSpotDone} 现货已落盘 · ${fmtInt(trSpotRowsCnt)} 笔 · ${fmtSize(trSpotMb)}`;
    document.getElementById('meta-ctr-extra').textContent = `10.11 币安36h ${fmtSize(cfiles.e3_trades?.size_mb)} + 热湖近期 ${fmtSize(ds.trades?.size_mb)}`;
    updateSummary('grp-crypto-trades', 'sum-crypto-trades', {
      state: trAnyRunning ? 'run' : 'warn',
      statusText: trAnyRunning ? `补抓中 (${b48VenuesDone}/17所)` : `${b48VenuesDone}/17 所已落盘`,
      pct: (b48VenuesDone / 17.0) * 100,
      desc: `10.11 BTC ±24h：已落盘 ${b48VenuesDone}/17 所 (${fmtInt(trPerpRowsCnt + trSpotRowsCnt)} 笔)；另含币安 36h 全市场 1,057 对`,
      countText: `免费 13 所中已落盘 ${b48VenuesDone} 所 · 4 所缺凭证`,
      files: trTotFiles, size_mb: trTotMb, ariaLabel: '加密货币逐笔'
    });

    // ============ 4. 加密货币：深度 L2 (合约/现货分离 + 无数据贴调研购买链接) ============
    let dpPerpF = 0, dpPerpMb = 0, dpPerpHave = 0;
    const dpPerpRows = PERP_VENUES.map(v => {
      let st = { files: 0, size_mb: 0 }, desc = '', state = 'none', stTxt = '未录入', pct = 0, links = [];
      if (v.id === 'okx') {
        st = mL2.okx_perp || st; desc = '已全量落盘 10.11 36h OKX 永续 400 档毫秒级订单簿（官方免费归档）'; state = 'done'; stTxt = '已完成(400档)'; pct = 100;
      } else if (v.id === 'bybit') {
        st = mL2.bybit_perp || st; desc = '已全量落盘 10.11 36h Bybit 永续 200 档毫秒级订单簿（官方免费归档）'; state = 'done'; stTxt = '已完成(200档)'; pct = 100;
      } else if (v.id === 'gate') {
        st = mL2.gate_perp || st; desc = '已全量落盘 10.11 37h Gate 永续整点快照 + 逐笔 L2 增量流（官方免费归档）'; state = 'done'; stTxt = '已完成(全档位)'; pct = 100;
      } else if (v.id === 'binance') {
        st = mL2.binance_perp_30s || st;
        const ch = DEPTH_CHANNELS.binance;
        desc = `已落盘 30s ±0.2%~±5% 挂单厚度（BTC 日常 + 10.11 621合约）。${ch.note}`;
        links = ch.links; state = 'warn'; stTxt = '30s厚度/缺L2'; pct = 35;
      } else {
        const ch = DEPTH_CHANNELS[v.id] || { note: '暂未录入历史 L2 深度', links: [] };
        desc = ch.note; links = ch.links;
        state = ch.links.length ? 'none' : 'wait';
        stTxt = ch.links.length ? '未录入·可购买' : '无挂单簿';
      }
      dpPerpF += st.files; dpPerpMb += st.size_mb;
      if (st.files > 0) dpPerpHave++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: st.files > 0 ? `depth_l2/${v.id}/perp` : '暂无本地历史 L2 文件',
        desc, links, state, statusText: stTxt, pct,
        countText: st.files > 0 ? `${fmtInt(st.files)} 归档文件` : (links.length ? '点击左侧购买渠道' : '预言机机制'),
        files: st.files, size_mb: st.size_mb
      });
    });

    let dpSpotF = 0, dpSpotMb = 0, dpSpotHave = 0;
    const dpSpotRows = SPOT_VENUES.map(v => {
      let st = { files: 0, size_mb: 0 }, desc = '', state = 'none', stTxt = '未录入', pct = 0, links = [];
      if (v.id === 'okx') {
        st = mL2.okx_spot || st; desc = '已全量落盘 10.11 36h OKX 现货 400 档毫秒级订单簿（官方免费归档）'; state = 'done'; stTxt = '已完成(400档)'; pct = 100;
      } else if (v.id === 'bybit') {
        st = mL2.bybit_spot || st; desc = '已全量落盘 10.11 36h Bybit 现货 200 档毫秒级订单簿（官方免费归档）'; state = 'done'; stTxt = '已完成(200档)'; pct = 100;
      } else if (v.id === 'gate') {
        st = mL2.gate_spot || st; desc = '已全量落盘 10.11 37h Gate 现货整点快照 + 逐笔 L2 增量流（官方免费归档）'; state = 'done'; stTxt = '已完成(全档位)'; pct = 100;
      } else {
        const ch = DEPTH_CHANNELS[v.id] || { note: '暂未录入历史 L2 深度', links: [] };
        desc = ch.note; links = ch.links;
        state = ch.links.length ? 'none' : 'wait';
        stTxt = ch.links.length ? '未录入·可购买' : '链上可还原';
      }
      dpSpotF += st.files; dpSpotMb += st.size_mb;
      if (st.files > 0) dpSpotHave++;
      return renderDetailRow({
        kind: v.kind, name: v.label, code: st.files > 0 ? `depth_l2/${v.id}/spot` : '暂无本地历史 L2 文件',
        desc, links, state, statusText: stTxt, pct,
        countText: st.files > 0 ? `${fmtInt(st.files)} 归档文件` : (links.length ? '点击左侧购买渠道' : '按区块事件还原'),
        files: st.files, size_mb: st.size_mb
      });
    });

    document.getElementById('tb-cdp-perp').innerHTML = dpPerpRows.join('');
    document.getElementById('tb-cdp-spot').innerHTML = dpSpotRows.join('');
    document.getElementById('meta-cdp-perp').textContent = `已录 ${dpPerpHave}/${PERP_VENUES.length} 所 · ${fmtInt(dpPerpF)} 文件 · ${fmtSize(dpPerpMb)}`;
    document.getElementById('meta-cdp-spot').textContent = `已录 ${dpSpotHave}/${SPOT_VENUES.length} 所 · ${fmtInt(dpSpotF)} 文件 · ${fmtSize(dpSpotMb)}`;
    updateSummary('grp-crypto-depth', 'sum-crypto-depth', {
      state: 'warn', statusText: `3所全档L2 + 币安30s`,
      pct: ((dpPerpHave + dpSpotHave) / (PERP_VENUES.length + SPOT_VENUES.length)) * 100,
      desc: `OKX 400档 + Bybit 200档 + Gate 全档位 + 币安30s厚度已落盘；其余平台展开附官方购买链接`,
      countText: `合约 ${dpPerpHave}/12 · 现货 ${dpSpotHave}/12`,
      files: dpPerpF + dpSpotF, size_mb: dpPerpMb + dpSpotMb, ariaLabel: '加密货币深度L2'
    });

    // ============ 5. 加密货币：衍生品因子 ============
    const derivRows = [
      renderDetailRow({
        kind: 'CEX', name: '币安 975 合约历年资金费率', code: 'funding_rates/exchange=binance',
        desc: '2020-01 至今全部 975 个 U 本位永续合约（含已退市）8h/4h 真实结算资金费率',
        state: 'done', pct: Number(t1ds.d1_perp_funding_rates?.pct || 100), countText: '975/975',
        files: ds.funding_rates?.parquet_files || 0, size_mb: ds.funding_rates?.size_mb || 0
      }),
      renderDetailRow({
        kind: 'CEX', name: '币安 975 合约历年 5m 持仓量 & 多空比', code: 'deriv_metrics/exchange=binance',
        desc: '2021-12 至今每 5 分钟总持仓量(OI)、大户账户/持仓多空比、全网多空人数比、主动买卖比',
        state: 'done', pct: Number(t1ds.d2_perp_metrics_5m?.pct || 100), countText: '975/975',
        files: ds.deriv_metrics?.parquet_files || 0, size_mb: ds.deriv_metrics?.size_mb || 0
      }),
      renderDetailRow({
        kind: 'CEX', name: 'BTC 期权隐含波动率 (1s BVOL) + 10.11 全市场标记/指数', code: 'bvol_index + crash_1011/{deriv_metrics,bars_1m_ref}',
        desc: 'BTC 2023 至今 1 秒级 BVOL 波动率指数 + 10.11 暴跌 36h 全市场 621 合约 1m 标记价/现货指数/溢价率',
        state: 'done', pct: 100, countText: '621 合约 + BVOL',
        files: (ds.bvol_index?.parquet_files || 0) + (cfiles.e1_ref_metrics?.files || 0),
        size_mb: (ds.bvol_index?.size_mb || 0) + (cfiles.e1_ref_metrics?.size_mb || 0)
      })
    ];
    const derivF = (ds.funding_rates?.parquet_files || 0) + (ds.deriv_metrics?.parquet_files || 0) + (ds.bvol_index?.parquet_files || 0) + (cfiles.e1_ref_metrics?.files || 0);
    const derivMb = (ds.funding_rates?.size_mb || 0) + (ds.deriv_metrics?.size_mb || 0) + (ds.bvol_index?.size_mb || 0) + (cfiles.e1_ref_metrics?.size_mb || 0);
    document.getElementById('tb-cderiv').innerHTML = derivRows.join('');
    updateSummary('grp-crypto-deriv', 'sum-crypto-deriv', {
      state: 'done', statusText: '已完成', pct: 100,
      desc: '币安 975 合约资金费率 + 5m 持仓多空比 + 1s BVOL + 10.11 标记价/指数',
      countText: '3/3 衍生品项完备', files: derivF, size_mb: derivMb, ariaLabel: '加密货币衍生品因子'
    });
    document.getElementById('meta-crypto').innerHTML =
      `<span class="meta-chip">日K 17/17</span><span class="meta-chip">分K 17/17</span><span class="meta-chip">10.11 BTC逐笔 ${b48VenuesDone}/17</span><span class="meta-chip">L2深度 3所全档+币安30s</span>`;
    document.getElementById('cnt-crypto').textContent = `(5类 · 17所)`;

    // ============ 市场二：全球股票 ============
    const s3hk = stageObj(t1es, t1ecur, 's3_hk_daily_bfq', 22);
    const s4us = stageObj(t1es, t1ecur, 's4_us_daily_bfq', 22);
    const p4Cn = stageObj(p1qs, p1qcur, 'p4_cn_active_1m', 5582);
    const us1mFiles = eq1m.eq_us?.files || 0;
    const us1mPct = Math.min(100, (us1mFiles / 700.0) * 100);

    document.getElementById('tb-eq-1d').innerHTML = [
      renderDetailRow({
        kind: 'A股', name: 'A 股全市场 (5,925 只含退市) 22 年日K + 复权因子', code: 'bars_1d/asset=eq_cn + adj_factors',
        desc: '2005 至今沪深北全市场原生不复权日线与复权因子（零幸存者偏差），已每日自动增量',
        state: 'done', pct: 100, countText: '22/22 年', files: t1f.cn_daily?.files || 0, size_mb: t1f.cn_daily?.size_mb || 0
      }),
      renderDetailRow({
        kind: '港美', name: '港股 (3,322 只) + 美股 (50,106 只) 22 年日K', code: 'bars_1d/asset={eq_hk,eq_us}',
        desc: '2005 至今港美全市场原生不复权日线，已接入每日增量同步',
        state: 'done', pct: ((s3hk.pct + s4us.pct) / 2), countText: `HK ${s3hk.countText} · US ${s4us.countText}`,
        files: t1f.hk_us_daily?.files || 0, size_mb: t1f.hk_us_daily?.size_mb || 0
      })
    ].join('');
    updateSummary('grp-eq-1d', 'sum-eq-1d', {
      state: 'done', statusText: '已完成', pct: 100,
      desc: 'A股 5,925 只 + 港股 3,322 只 + 美股 50,106 只 22 年日K与复权因子',
      countText: '三市全量就绪',
      files: (t1f.cn_daily?.files || 0) + (t1f.hk_us_daily?.files || 0),
      size_mb: (t1f.cn_daily?.size_mb || 0) + (t1f.hk_us_daily?.size_mb || 0), ariaLabel: '全球股票日K'
    });

    document.getElementById('tb-eq-1m').innerHTML = [
      renderDetailRow({
        kind: 'A股', name: 'A 股正常在市 5,582 只 分K (1m)', code: 'bars_1m/asset=eq_cn/*.parquet',
        desc: '严格限定 list_status=L 正常在市股，按成交额降序补齐 2020 至今不复权 1m 分钟线',
        state: p4Cn.pct >= 100 ? 'done' : 'run', statusText: p4Cn.pct >= 100 ? '已完成' : '拉取中',
        pct: p4Cn.pct, countText: p4Cn.countText, detail: p4Cn.detail,
        files: eq1m.eq_cn?.files || 0, size_mb: eq1m.eq_cn?.size_mb || 0
      }),
      renderDetailRow({
        kind: '港股', name: '港股核心高流动性 500 只 分K (1m)', code: 'bars_1m/asset=eq_hk/*.parquet',
        desc: '按近 120 日成交额优选核心港股 2020 至今 1m 分钟线（已有效落盘 309 只）',
        state: 'done', pct: 100, countText: '500/500 扫描完',
        files: eq1m.eq_hk?.files || 0, size_mb: eq1m.eq_hk?.size_mb || 0
      }),
      renderDetailRow({
        kind: '美股', name: '美股核心高流动性 700 只 分K (1m)', code: 'bars_1m/asset=eq_us/*.parquet',
        desc: '标普 500 / 纳指 100 / 中概 700 只，已通过 Yahoo Cookie+Crumb 补齐并每日滚动累积',
        state: us1mFiles >= 680 ? 'done' : 'run', statusText: us1mFiles >= 680 ? '已完成' : '补齐中',
        pct: us1mFiles >= 680 ? 100 : us1mPct, countText: `${fmtInt(us1mFiles)}/700 只入湖`,
        files: us1mFiles, size_mb: eq1m.eq_us?.size_mb || 0
      })
    ].join('');
    const eq1mTotPct = (p4Cn.pct * 5582 + 100 * 500 + (us1mFiles >= 680 ? 100 : us1mPct) * 700) / 6782;
    updateSummary('grp-eq-1m', 'sum-eq-1m', {
      state: p4Cn.pct >= 100 ? 'done' : 'run', statusText: p4Cn.pct >= 100 ? '已完成' : '拉取中',
      pct: eq1mTotPct,
      desc: `A股 ${p4Cn.pct.toFixed(1)}% (${p4Cn.detail || '拉取中'}) · 港股/美股核心 1,200 只已就绪`,
      countText: `A股 ${p4Cn.countText}`,
      files: (eq1m.eq_cn?.files || 0) + (eq1m.eq_hk?.files || 0) + us1mFiles,
      size_mb: (eq1m.eq_cn?.size_mb || 0) + (eq1m.eq_hk?.size_mb || 0) + (eq1m.eq_us?.size_mb || 0), ariaLabel: '全球股票分K'
    });

    document.getElementById('tb-eq-pit').innerHTML = [
      renderDetailRow({
        kind: '美股', name: 'SEC EDGAR 全美股 20,613 主体三表 + 汇率', code: 'financials_pit/market=US + fx_rates',
        desc: '美国证监会官方 2009 至今 10-K/10-Q/20-F 带公告日原始三表与股本 + USD/HKD/CNY 汇率',
        state: 'done', pct: 100, countText: '20,613/20,613',
        files: (t1f.us_pit?.files || 0) + (ds.fx_rates?.parquet_files || 0),
        size_mb: (t1f.us_pit?.size_mb || 0) + (ds.fx_rates?.size_mb || 0)
      }),
      renderDetailRow({
        kind: 'A股', name: 'A 股全市场 5,925 只三表 + 扣非增速 + 分红除权', code: 'financials_pit/market=CN + corporate_actions',
        desc: '全市场（含退市）三表 + fina_indicator（扣非/ROE/增速）+ 历年分红送转除权表',
        state: 'done', pct: 100, countText: '5,925/5,925',
        files: t1f.cn_pit_ca?.files || 0, size_mb: t1f.cn_pit_ca?.size_mb || 0
      })
    ].join('');
    updateSummary('grp-eq-pit', 'sum-eq-pit', {
      state: 'done', statusText: '已完成', pct: 100,
      desc: 'SEC 全美股 20,613 主体 + A股 5,925 只三表/扣非/分红 + 汇率',
      countText: '中美全量 PIT 完备',
      files: (t1f.us_pit?.files || 0) + (t1f.cn_pit_ca?.files || 0) + (ds.fx_rates?.parquet_files || 0),
      size_mb: (t1f.us_pit?.size_mb || 0) + (t1f.cn_pit_ca?.size_mb || 0) + (ds.fx_rates?.size_mb || 0), ariaLabel: '全球股票财报PIT'
    });
    document.getElementById('meta-equities').innerHTML =
      `<span class="meta-chip">三市日K 100%</span><span class="meta-chip">A股1m ${p4Cn.pct.toFixed(1)}%</span><span class="meta-chip">港美1m就绪</span><span class="meta-chip">PIT财报 100%</span>`;
    document.getElementById('cnt-equities').textContent = `(3类)`;

    // ============ 市场三：国内期货与期权 ============
    const f1St = stageObj(futSt, futCur, 'f1_all_99_1d_and_meta', 99);
    const f2St = stageObj(futSt, futCur, 'f2_all_99_1m_oi', 99);
    const imTickHist = Number(csif.hist_tick_contracts || 0);
    const tickNodes = Number(tickQ.connected_windows_nodes || 0);
    const tickDone = Number(tickQ.done_contracts || 0);
    const tickTot = Number(tickQ.total_contracts || 8196);
    const tickPct = Number(tickQ.pct || 0);
    const tqQuota = tickQ.today_quota || {};
    const tickGb = Number(tqQuota.uploaded_gb || 0);
    const tickCapGb = Number(tqQuota.cap_gb || 13.0);
    const tickVer = tickQ.bridge_version || '';
    const tickState = tickDone >= tickTot ? 'done' : (tickNodes > 0 ? 'run' : 'warn');
    const tickStatusTxt = tickDone >= tickTot ? '已完成' : (tickNodes > 0 ? (tickVer === 'v4_multi_exchange' ? `拉取中(v4全所)` : `拉取中(先拉中金所)`) : '待接入快期');
    const tickDetail = tickNodes > 0
      ? `${tickQ.detail || ('当前 ' + (tickQ.current_contract || '-'))} · 今日 ${tickGb.toFixed(2)}/${tickCapGb} GB (${tqQuota.uploaded_contracts || 0} 合约)`
      : (tickQ.detail || '等待 Windows 快期专业版节点连接 http://192.168.31.173:8899/qpro_futures_bridge.bat');

    const c4Live = stageObj(csis, csicur, 'c4_im_ticks_500ms', 6);
    const liveNote = liveQ.updated_at_bj ? `${c4Live.detail || '盘中实时录制'} · 心跳 ${liveQ.updated_at_bj}` : (c4Live.detail || '盘中实时录制中');

    document.getElementById('tb-fut-1d').innerHTML = [
      renderDetailRow({
        kind: '中金所', name: '中证 1000 (IM 全 56 合约 + 000852 指数 + 双 ETF) 日K', code: 'bars_1d/asset=futures_cn/product=IM + futures_daily_ext',
        desc: '2022-07 上市至今全部 56 合约日K、结算价/持仓量、主力映射 + 指数/双 ETF',
        state: 'done', pct: 100, countText: '64/64', files: csif.c1_1d?.files || 0, size_mb: csif.c1_1d?.size_mb || 0
      }),
      renderDetailRow({
        kind: '全6所', name: '国内其余 99 个商品 & 金融期货品种 全历史日K + 主力映射', code: 'bars_1d/asset=futures_cn + futures_daily_ext + futures_meta',
        desc: '上期 / 大商 / 郑商 / 广期 / 能源 / 中金全 6 所剩余 99 品种各月合约日K、结算价、OI 及逐日主力换月表',
        state: f1St.pct >= 100 ? 'done' : 'run', pct: f1St.pct, countText: f1St.countText, detail: f1St.detail,
        files: (futF.other_99_1d?.files || 0) + (futF.futures_meta?.files || 0),
        size_mb: (futF.other_99_1d?.size_mb || 0) + (futF.futures_meta?.size_mb || 0)
      })
    ].join('');
    updateSummary('grp-fut-1d', 'sum-fut-1d', {
      state: f1St.pct >= 100 ? 'done' : 'run', statusText: f1St.pct >= 100 ? '已完成' : '拉取中', pct: (100 + f1St.pct * 99) / 100,
      desc: 'IM + 其余 99 品种全历史日K、结算价、OI 与逐日主力换月映射表',
      countText: '100/100 品种',
      files: (csif.c1_1d?.files || 0) + (futF.other_99_1d?.files || 0) + (futF.futures_meta?.files || 0),
      size_mb: (csif.c1_1d?.size_mb || 0) + (futF.other_99_1d?.size_mb || 0) + (futF.futures_meta?.size_mb || 0), ariaLabel: '国内期货日K'
    });

    document.getElementById('tb-fut-1m').innerHTML = [
      renderDetailRow({
        kind: '中金所', name: '中证 1000 (IM 全合约含主连 + 000852/ETF) 分K (1m 含OI)', code: 'futures_1m_oi/product=IM + bars_1m',
        desc: '全部 56 个 IM 历史+在市合约 + 无未来函数主力连续 IM + 指数与双 ETF 完整 1m',
        state: 'done', pct: 100, countText: '60/60', files: csif.c3_1m?.files || 0, size_mb: csif.c3_1m?.size_mb || 0
      }),
      renderDetailRow({
        kind: '全6所', name: '国内其余 99 个商品 & 金融期货品种 分K (1m 含OI)', code: 'futures_1m_oi/product=* (2016~2026)',
        desc: '按流动性优先（螺纹/铁矿/黄金/原油/股指/豆粕/PTA…）全月合约 2016~2026 1m（带每分钟 OI）',
        state: f2St.pct >= 100 ? 'done' : 'run', statusText: f2St.pct >= 100 ? '已完成' : '拉取中',
        pct: f2St.pct, countText: f2St.countText, detail: f2St.detail,
        files: futF.other_99_1m_oi?.files || 0, size_mb: futF.other_99_1m_oi?.size_mb || 0
      })
    ].join('');
    updateSummary('grp-fut-1m', 'sum-fut-1m', {
      state: f2St.pct >= 100 ? 'done' : 'run', statusText: f2St.pct >= 100 ? '已完成' : '拉取中',
      pct: (100 + f2St.pct * 99) / 100,
      desc: `IM 已完成 · 其余 99 品种 ${f2St.countText} (${f2St.detail || '拉取中'})`,
      countText: `${1 + Number(futSt.f2_all_99_1m_oi?.done || 0)}/100 品种`,
      files: (csif.c3_1m?.files || 0) + (futF.other_99_1m_oi?.files || 0),
      size_mb: (csif.c3_1m?.size_mb || 0) + (futF.other_99_1m_oi?.size_mb || 0), ariaLabel: '国内期货分K'
    });

    document.getElementById('tb-fut-tick').innerHTML = [
      renderDetailRow({
        kind: '中金所', name: '中证 1000 IM 全 56 合约历史 500ms 五档快照 Tick', code: 'futures_ticks/product=IM/IM2*.parquet',
        desc: '2022-07 至今全部 56 个 IM 合约约 1 亿笔五档快照已 100% 落盘',
        state: 'done', pct: Math.min(100, (imTickHist / 56.0) * 100), countText: `${imTickHist}/56 合约`,
        detail: csif.latest_hist_contract ? `最近校验 ${csif.latest_hist_contract}` : '已就绪',
        files: imTickHist, size_mb: csif.hist_ticks_mb || 0
      }),
      renderDetailRow({
        kind: '全6所', name: '国内全商品/金融期货 8,196 合约 500ms Tick（10天防封队列）', code: 'futures_ticks/product=* (13GB/天 · 2并发 · 洪峰礼让)',
        desc: '严格防封：日上限 13 GB / 800 合约、2 并发 + 150~450ms 随机抖动、开盘洪峰自动暂停、3 级熔断与三重校验',
        state: tickState, statusText: tickStatusTxt, pct: tickPct,
        countText: `${fmtInt(tickDone)}/${fmtInt(tickTot)} 合约`, detail: tickDetail,
        files: futF.other_99_ticks?.files || 0, size_mb: futF.other_99_ticks?.size_mb || 0
      })
    ].join('');
    updateSummary('grp-fut-tick', 'sum-fut-tick', {
      state: tickState, statusText: tickStatusTxt,
      pct: ((imTickHist + tickDone) / (56 + tickTot)) * 100,
      desc: `IM 56/56 已完成 (1.52 GB) · 其余 8,196 合约：${tickNodes > 0 ? ('当前 ' + (tickQ.current_contract || '-')) : '等待快期桥接'}`,
      countText: `${fmtInt(imTickHist + tickDone)}/${fmtInt(56 + tickTot)} 合约`,
      files: imTickHist + (futF.other_99_ticks?.files || 0),
      size_mb: (csif.hist_ticks_mb || 0) + (futF.other_99_ticks?.size_mb || 0), ariaLabel: '国内期货500ms Tick'
    });

    const liveTickFiles = Math.max(0, (csif.c4_ticks?.files || 0) - imTickHist);
    const liveTickMb = Math.max(0, Number(csif.c4_ticks?.size_mb || 0) - Number(csif.hist_ticks_mb || 0));
    document.getElementById('tb-fut-opt-live').innerHTML = [
      renderDetailRow({
        kind: '期权', name: '中证 1000 (MO) 全 3,456 期权合约日K', code: 'options_daily/product=MO',
        desc: '中金所 MO 股指期权上市至今全部看涨/看跌合约完整历史日线、结算价与持仓量 OI',
        state: 'done', pct: 100, countText: '3,456 合约', files: csif.c2_mo_1d?.files || 0, size_mb: csif.c2_mo_1d?.size_mb || 0
      }),
      renderDetailRow({
        kind: '实录', name: '天勤 TqSdk 盘中实时 1m(3s) + 500ms Tick(10s) 无损录盘', code: 'futures_ticks/product=IM + buffer/csi1000_live_quotes.json',
        desc: '在市 IM 合约 + 主连 + 000852/双 ETF 盘中持续实时录制落盘，盘后自动归档合并',
        state: 'live', statusText: '实时录制', pct: 100, countText: '6 路在市标的', detail: liveNote,
        files: liveTickFiles, size_mb: liveTickMb
      })
    ].join('');
    updateSummary('grp-fut-opt-live', 'sum-fut-opt-live', {
      state: 'live', statusText: '盘中实录中', pct: 100,
      desc: `MO 3,456 期权日K已完备 · ${liveNote}`,
      countText: '期权100% · 实录在线',
      files: (csif.c2_mo_1d?.files || 0) + liveTickFiles, size_mb: (csif.c2_mo_1d?.size_mb || 0) + liveTickMb, ariaLabel: '国内期权与实录'
    });
    document.getElementById('meta-futures').innerHTML =
      `<span class="meta-chip">100品种日K 100%</span><span class="meta-chip">99品种1m ${f2St.pct.toFixed(1)}%</span><span class="meta-chip">IM Tick 100%</span><span class="meta-chip">全期货Tick ${tickNodes > 0 ? tickStatusTxt : '待接入'}</span>`;
    document.getElementById('cnt-futures').textContent = `(4类)`;

    // ============ 市场四：系统同步与灾备 ============
    const dfsKeys = Object.keys(dfsSt);
    const dfsSummary = dfsKeys.length ? dfsKeys.map(k => `${k}: ${dfsSt[k].done}/${dfsSt[k].total}`).join(' · ') : '等待定时触发';
    const dfsUpd = dfs.updated_at_utc ? `最近同步 ${fmtUtcShort(dfs.updated_at_utc)}` : 'UTC 00:20 & 10:30 自动触发';
    const dfsRunning = dfs.status === 'running';
    document.getElementById('tb-sys-ops').innerHTML = [
      renderDetailRow({
        kind: '调度', name: '全市场每日自动增量调度 (daily_sync daemon)', code: 'quant-daily-scheduler (2GB · UTC 00:20 & 10:30)',
        desc: 'A/港/美全市场日K&分K + 99期货日K&活跃1m + 币安与16所(含链上DEX)日K&分K + 汇率/财报',
        state: dfsRunning ? 'run' : 'live', statusText: dfsRunning ? '增量同步中' : '守护运行中', pct: 100, countText: dfsUpd, detail: dfsSummary,
        filesText: '定时守护', size_mb: 0
      }),
      renderDetailRow({
        kind: '灾备', name: 'GM7 NVMe → WD 8TB 红盘核心资产镜像', code: '/volume2/quant_cold/backup_from_ssd',
        desc: '自动镜像元数据、中美 PIT 财报与分红、汇率、IM 全量 Tick、期货日K/1m/期权与 BTC 盘口逐笔',
        state: 'done', statusText: '已镜像', pct: 100, countText: '每日自动增量同步', detail: '冷热分离双盘容灾',
        files: j.lake?.cold_backup?.parquet_files || 0, size_mb: j.lake?.cold_backup?.size_mb || 0
      })
    ].join('');
    updateSummary('grp-sys-ops', 'sum-sys-ops', {
      state: dfsRunning ? 'run' : 'live', statusText: dfsRunning ? '增量同步中' : '守护运行中', pct: 100,
      desc: `${dfsUpd} · 冷盘灾备 ${fmtSize(j.lake?.cold_backup?.size_mb || 0)}`,
      countText: 'UTC 00:20 / 10:30',
      files: j.lake?.cold_backup?.parquet_files || 0, size_mb: j.lake?.cold_backup?.size_mb || 0, ariaLabel: '系统运维调度'
    });
    document.getElementById('meta-system').innerHTML =
      `<span class="meta-chip">定时调度在线</span><span class="meta-chip">冷盘灾备 ${fmtSize(j.lake?.cold_backup?.size_mb || 0)}</span>`;

    // ============ 顶部 4 KPI 汇总 ============
    const activeItems = [];
    if (trAnyRunning) activeItems.push(`17所BTC逐笔 ${b48VenuesDone}/17`);
    if (p4Cn.pct < 100) activeItems.push(`A股1m ${p4Cn.pct.toFixed(1)}%`);
    if (f2St.pct < 100) activeItems.push(`99品种期货1m ${f2St.pct.toFixed(1)}%`);
    if (tickNodes > 0 && tickDone < tickTot) activeItems.push(`期货500ms Tick ${tickPct.toFixed(1)}%`);

    document.getElementById('kpi-active').textContent = `${activeItems.length} 个拉取中 · 2 个实录/守护`;
    document.getElementById('kpi-active-sub').textContent = activeItems.join(' · ') || '所有队列已就绪';

    const hotCleanMb = Object.values(ds).reduce((a, x) => a + Number(x.size_mb || 0), 0);
    const hotExtraMb = Number(t1f.cn_adj_ca_mb || 0) + Number(futF.daily_ext?.size_mb || 0)
      + Number(futF.bars_1m_oi?.size_mb || 0) + Number(futF.ticks_500ms?.size_mb || 0)
      + Number(csif.c2_mo_1d?.size_mb || 0) + Number(futF.futures_meta?.size_mb || 0);
    const totalHotMb = hotCleanMb + hotExtraMb;
    const hotFiles = Object.values(ds).reduce((a, x) => a + Number(x.parquet_files || 0), 0)
      + Number(futF.daily_ext?.files || 0) + Number(futF.bars_1m_oi?.files || 0)
      + Number(futF.ticks_500ms?.files || 0) + Number(csif.c2_mo_1d?.files || 0);

    const totalCrashMb = Object.values(cfiles).reduce((a, x) => a + Number(x.size_mb || 0), 0)
      + Number(t1f.bybit_ob200?.size_mb || 0) + Number(t1f.okx_400lv?.size_mb || 0) + Number(b48f.size_mb || 0);
    const totalColdMb = totalCrashMb + Number(j.lake?.cold_backup?.size_mb || 0);

    const isCloudStandalone = j.lake?.hot_root === 'cloud-hot';
    document.getElementById('kpi-hot').textContent = fmtSize(totalHotMb);
    document.getElementById('kpi-hot-sub').textContent = (isCloudStandalone && hotFiles === 0)
      ? '云端独立节点仅运行实时行情 / OI 监控（未挂接 NAS 历史盘）'
      : `约 ${fmtInt(hotFiles)} 个 Parquet 文件`;
    document.getElementById('kpi-cold').textContent = fmtSize(totalColdMb);
    document.getElementById('kpi-cold-sub').textContent = `10.11 专案 ${fmtSize(totalCrashMb)} + 灾备 ${fmtSize(j.lake?.cold_backup?.size_mb || 0)}`;

    document.getElementById('kpi-tick-q').textContent = tickNodes > 0
      ? `${fmtInt(tickDone)} / ${fmtInt(tickTot)} (${tickPct.toFixed(1)}%)`
      : `待接入 (0/${fmtInt(tickTot)})`;
    document.getElementById('kpi-tick-q-sub').textContent = tickNodes > 0
      ? `${tickQ.current_contract || '拉取中'} · 今日 ${tickGb.toFixed(2)}/${tickCapGb} GB (${tickVer === 'v4_multi_exchange' ? 'v4全所' : 'v3先拉中金所'})`
      : 'Windows 快期节点未连 · 本地 8899 桥接待命中';

    applyFilters();
    const syncTimeTxt = (nasUp && nasUp.synced_at_utc_ms)
      ? new Date(nasUp.synced_at_utc_ms).toLocaleTimeString('zh-CN', { hour12: false })
      : new Date().toLocaleTimeString('zh-CN', { hour12: false });
    if (nasUp && nasUp.mode === 'live') {
      document.getElementById('last-update').innerHTML =
        `<span class="pulse-dot"></span><span>NAS 实时同步（30s缓存） · 最近同步 ${syncTimeTxt}</span>`;
    } else if (nasUp && nasUp.mode === 'stale') {
      document.getElementById('last-update').innerHTML =
        `<span class="pulse-dot" style="background:#f59e0b;"></span><span>NAS 离线（缓存快照 · ${syncTimeTxt}）</span>`;
    } else {
      document.getElementById('last-update').innerHTML =
        `<span class="pulse-dot"></span><span>${isCloudStandalone ? '云端实时节点 · ' : ''}每 5 秒自动刷新 · 最近更新 ${syncTimeTxt}</span>`;
    }
  } catch (e) {
    document.getElementById('last-update').textContent = '状态刷新异常：' + String(e);
  }
}

refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>"""
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store, must-revalidate"})


@app.post("/v1/internal/futures_tick_status", include_in_schema=False)
def push_futures_tick_status(request: Request, payload: dict[str, Any] = Body(...)) -> dict:
    """Trusted LAN/Tailscale-only endpoint for Mac QPro 500ms Tick puller to publish live queue progress."""
    if _is_external_request(request):
        raise HTTPException(403, "Endpoint restricted to internal LAN / Tailscale access")
    s = get_settings()
    s.meta_dir.mkdir(parents=True, exist_ok=True)
    dst = s.meta_dir / "futures_tick_pull_progress.json"
    tmp = dst.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, dst)
    return {"ok": True}


_STATUS_DISK_CACHE: dict[str, Any] | None = None
_STATUS_DISK_TS: float = 0.0
_STATUS_DISK_REFRESHING: bool = False
_STATUS_DISK_LOCK = threading.Lock()
_STATUS_DISK_TTL_SEC = 25.0


def _compute_disk_status(s: Any) -> dict[str, Any]:
    clean = s.clean_dir
    datasets = [
        "bars_1m",
        "bars_1d",
        "trades",
        "book_depth_pct",
        "deriv_metrics",
        "bvol_index",
        "funding_rates",
        "financials_pit",
        "fx_rates",
    ]
    b1m_dir = clean / "bars_1m" / "asset=crypto"
    uni_1m_dir = b1m_dir / "exchange=binance"
    uni_1m_stats = _dir_any_stats(uni_1m_dir, ".parquet")
    btc_legacy_files = (
        [f for f in b1m_dir.glob("year=*/month=*/*.parquet") if ".tmp." not in f.name]
        if b1m_dir.exists()
        else []
    )
    t2_1m_exchs = [
        p for p in (b1m_dir.glob("exchange=*") if b1m_dir.exists() else [])
        if p.is_dir() and p.name != "exchange=binance"
    ]

    b1d_root = clean / "bars_1d"
    c1d_dir = b1d_root / "asset=crypto"
    perp_1d_files = list((c1d_dir / "exchange=binance" / "market=perp").glob("*.parquet")) if c1d_dir.exists() else []
    if (c1d_dir / "BTCUSDT_perp.parquet").exists():
        perp_1d_files.append(c1d_dir / "BTCUSDT_perp.parquet")
    spot_1d_files = list((c1d_dir / "exchange=binance" / "market=spot").glob("*.parquet")) if c1d_dir.exists() else []
    if (c1d_dir / "BTCUSDT_spot.parquet").exists():
        spot_1d_files.append(c1d_dir / "BTCUSDT_spot.parquet")
    t2_1d_files = (
        [
            f for f in c1d_dir.rglob("*.parquet")
            if "exchange=" in f.as_posix() and "exchange=binance" not in f.as_posix() and ".tmp." not in f.name
        ]
        if c1d_dir.exists()
        else []
    )
    eq1d_files = (
        [f for f in b1d_root.rglob("*.parquet") if "asset=crypto" not in f.as_posix() and ".tmp." not in f.name]
        if b1d_root.exists()
        else []
    )

    def _sum_exch_1m(names: tuple[str, ...]) -> dict:
        fl = 0
        mb = 0.0
        for nm in names:
            st = _dir_any_stats(b1m_dir / f"exchange={nm}", ".parquet")
            fl += st["files"]
            mb += st["size_mb"]
        return {"files": fl, "size_mb": round(mb, 2)}

    ev_root = s.cold_root / "events" / "crash_20251011_36h"
    e1_m = _dir_any_stats(ev_root / "deriv_metrics", ".parquet")
    e1_r = _dir_any_stats(ev_root / "bars_1m_ref", ".parquet")
    e1_b = _dir_any_stats(ev_root / "bvol_index", ".parquet")

    cn_1d_st = _dir_any_stats(b1d_root / "asset=eq_cn", ".parquet")
    cn_1m_st = _dir_any_stats(clean / "bars_1m" / "asset=eq_cn", ".parquet")
    hk_1m_st = _dir_any_stats(clean / "bars_1m" / "asset=eq_hk", ".parquet")
    us_1m_st = _dir_any_stats(clean / "bars_1m" / "asset=eq_us", ".parquet")
    cn_adj_st = _dir_any_stats(clean / "adj_factors" / "asset=eq_cn", ".parquet")
    hk_1d_st = _dir_any_stats(b1d_root / "asset=eq_hk", ".parquet")
    us_1d_st = _dir_any_stats(b1d_root / "asset=eq_us", ".parquet")
    us_pit_st = _dir_any_stats(clean / "financials_pit" / "market=US", ".parquet")
    cn_pit_st = _dir_any_stats(clean / "financials_pit" / "market=CN", ".parquet")
    cn_ca_st = _dir_any_stats(clean / "corporate_actions" / "market=CN", ".parquet")

    im_1d_st = _dir_any_stats(clean / "bars_1d" / "asset=futures_cn" / "product=IM", ".parquet")
    im_ext_st = _dir_any_stats(clean / "futures_daily_ext" / "product=IM", ".parquet")
    idx_1d_st = _dir_any_stats(clean / "bars_1d" / "asset=index_cn", ".parquet")
    etf_1d_st = _dir_any_stats(clean / "bars_1d" / "asset=etf_cn", ".parquet")
    mo_1d_st = _dir_any_stats(clean / "options_daily" / "product=MO", ".parquet")
    im_1m_oi_st = _dir_any_stats(clean / "futures_1m_oi" / "product=IM", ".parquet")
    im_1m_b_st = _dir_any_stats(clean / "bars_1m" / "asset=futures_cn" / "product=IM", ".parquet")
    idx_1m_st = _dir_any_stats(clean / "bars_1m" / "asset=index_cn", ".parquet")
    etf_1m_st = _dir_any_stats(clean / "bars_1m" / "asset=etf_cn", ".parquet")
    im_ticks_dir = clean / "futures_ticks" / "product=IM"
    im_ticks_st = _dir_any_stats(im_ticks_dir, ".parquet")
    im_hist_files = list(im_ticks_dir.glob("IM2*.parquet")) if im_ticks_dir.exists() else []

    d_b1d = _dir_stats_excluding(clean / "bars_1d" / "asset=futures_cn", ("product=IM",), ".parquet")
    d_ext = _dir_stats_excluding(clean / "futures_daily_ext", ("product=IM",), ".parquet")
    d_1m = _dir_stats_excluding(clean / "futures_1m_oi", ("product=IM",), ".parquet")
    d_tk = _dir_stats_excluding(clean / "futures_ticks", ("product=IM",), ".parquet")
    d_meta = _dir_any_stats(clean / "futures_meta", ".parquet")

    # Per-venue & Perp/Spot matrix for clean collapsible crypto dashboard (zero duplicate scans)
    perp_exchs = ("binance", "okx", "bybit", "gate", "bitget", "mexc", "coinbase", "deribit", "hyperliquid", "dydx", "gmx", "jupiter")
    spot_exchs = ("binance", "okx", "bybit", "gate", "bitget", "mexc", "coinbase", "uniswap", "pancakeswap", "curve", "aerodrome", "raydium")

    def _dir_1m_sym_stats(root: Path, extra_syms: tuple[str, ...] = ()) -> dict[str, Any]:
        if not root.exists():
            return {"files": 0, "size_mb": 0.0, "symbols": 0}
        files = [f for f in root.rglob("*.parquet") if f.is_file() and ".tmp." not in f.name]
        syms = {
            f.parent.name[7:]
            if f.parent.name.startswith("symbol=")
            else (f.stem.rsplit("_", 1)[0] if "_" in f.stem and f.stem.rsplit("_", 1)[1].isdigit() else f.stem)
            for f in files
        }
        for es in extra_syms:
            syms.add(es)
        tot_b = sum(f.stat().st_size for f in files)
        return {"files": len(files), "size_mb": round(tot_b / (1024 * 1024), 2), "symbols": len(syms)}

    cm_1d_perp: dict[str, dict[str, Any]] = {}
    cm_1d_spot: dict[str, dict[str, Any]] = {}
    for ex in perp_exchs:
        if ex == "binance":
            cm_1d_perp[ex] = {"files": len(perp_1d_files), "size_mb": round(sum(f.stat().st_size for f in perp_1d_files) / 1048576, 2)}
        else:
            cm_1d_perp[ex] = _dir_any_stats(c1d_dir / f"exchange={ex}" / "market=perp", ".parquet")
    for ex in spot_exchs:
        if ex == "binance":
            cm_1d_spot[ex] = {"files": len(spot_1d_files), "size_mb": round(sum(f.stat().st_size for f in spot_1d_files) / 1048576, 2)}
        else:
            cm_1d_spot[ex] = _dir_any_stats(c1d_dir / f"exchange={ex}" / "market=spot", ".parquet")

    cm_1m_perp = {
        ex: _dir_1m_sym_stats(
            b1m_dir / f"exchange={ex}" / "market=perp",
            extra_syms=("BTCUSDT",) if (ex == "binance" and btc_legacy_files) else (),
        )
        for ex in perp_exchs
    }
    cm_1m_spot = {
        ex: _dir_1m_sym_stats(
            b1m_dir / f"exchange={ex}" / "market=spot",
            extra_syms=("BTCUSDT",) if (ex == "binance" and btc_legacy_files) else (),
        )
        for ex in spot_exchs
    }

    byb_l2_perp = _dir_any_stats(ev_root / "bybit_l2_ob200" / "linear", ".zip")
    byb_l2_spot = _dir_any_stats(ev_root / "bybit_l2_ob200" / "spot", ".zip")
    okx_l2_perp = _dir_any_stats(ev_root / "okx_l2_400lv" / "swap", ".tar.gz")
    okx_l2_spot = _dir_any_stats(ev_root / "okx_l2_400lv" / "spot", ".tar.gz")
    gate_l2_perp = _dir_any_stats(ev_root / "gate_l2_orderbooks" / "futures_usdt", ".csv.gz")
    gate_l2_spot = _dir_any_stats(ev_root / "gate_l2_orderbooks" / "spot", ".csv.gz")
    e2_depth_st = _dir_any_stats(ev_root / "book_depth_pct", ".parquet")
    e3_tr_perp = _dir_any_stats(ev_root / "trades" / "exchange=binance" / "market=perp", ".parquet")
    e3_tr_spot = _dir_any_stats(ev_root / "trades" / "exchange=binance" / "market=spot", ".parquet")
    clean_ds_map = {name: summarize_dir(clean / name) for name in datasets}
    bn_depth_hot = clean_ds_map.get("book_depth_pct") or {}

    return {
        "lake": {
            "hot_root": str(s.hot_root),
            "cold_root": str(s.cold_root),
            "clean_datasets": clean_ds_map,
            "bars_1d_breakdown": {
                "perp_files": len(perp_1d_files),
                "perp_mb": round(sum(f.stat().st_size for f in perp_1d_files) / (1024 * 1024), 2),
                "spot_files": len(spot_1d_files),
                "spot_mb": round(sum(f.stat().st_size for f in spot_1d_files) / (1024 * 1024), 2),
                "crypto_files": len(perp_1d_files) + len(spot_1d_files) + len(t2_1d_files),
                "crypto_mb": round(
                    sum(f.stat().st_size for f in (perp_1d_files + spot_1d_files + t2_1d_files)) / (1024 * 1024), 2
                ),
                "tier2_1d_files": len(t2_1d_files),
                "tier2_1d_mb": round(sum(f.stat().st_size for f in t2_1d_files) / (1024 * 1024), 2),
                "equity_files": len(eq1d_files),
                "equity_mb": round(sum(f.stat().st_size for f in eq1d_files) / (1024 * 1024), 2),
            },
            "bars_1m_breakdown": {
                "universe_files": uni_1m_stats["files"],
                "universe_mb": uni_1m_stats["size_mb"],
                "btc_legacy_files": len(btc_legacy_files),
                "btc_legacy_mb": round(sum(f.stat().st_size for f in btc_legacy_files) / (1024 * 1024), 2),
            },
            "cold_backup": summarize_dir(s.backup_dir),
        },
        "crypto_matrix": {
            "bars_1d": {"perp": cm_1d_perp, "spot": cm_1d_spot},
            "bars_1m": {"perp": cm_1m_perp, "spot": cm_1m_spot},
            "trades_1011_36h": {"binance_perp": e3_tr_perp, "binance_spot": e3_tr_spot},
            "depth_l2": {
                "okx_perp": okx_l2_perp,
                "okx_spot": okx_l2_spot,
                "bybit_perp": byb_l2_perp,
                "bybit_spot": byb_l2_spot,
                "gate_perp": gate_l2_perp,
                "gate_spot": gate_l2_spot,
                "binance_perp_30s": {
                    "files": int(bn_depth_hot.get("parquet_files") or 0) + e2_depth_st["files"],
                    "size_mb": round(float(bn_depth_hot.get("size_mb") or 0.0) + e2_depth_st["size_mb"], 2),
                },
            },
        },
        "equities_1m_files": {
            "eq_cn": cn_1m_st,
            "eq_hk": hk_1m_st,
            "eq_us": us_1m_st,
        },
        "csi1000_files": {
            "c1_1d": {
                "files": im_1d_st["files"] + im_ext_st["files"] + idx_1d_st["files"] + etf_1d_st["files"],
                "size_mb": round(im_1d_st["size_mb"] + im_ext_st["size_mb"] + idx_1d_st["size_mb"] + etf_1d_st["size_mb"], 2),
            },
            "c2_mo_1d": mo_1d_st,
            "c3_1m": {
                "files": im_1m_oi_st["files"] + idx_1m_st["files"] + etf_1m_st["files"],
                "size_mb": round(im_1m_oi_st["size_mb"] + im_1m_b_st["size_mb"] + idx_1m_st["size_mb"] + etf_1m_st["size_mb"], 2),
            },
            "c4_ticks": im_ticks_st,
            "hist_tick_contracts": len(im_hist_files),
            "hist_ticks_mb": round(sum(f.stat().st_size for f in im_hist_files) / 1048576, 2),
            "latest_hist_contract": max(im_hist_files, key=lambda p: p.stat().st_mtime).stem if im_hist_files else "",
            "total_mb": round(im_ext_st["size_mb"] + mo_1d_st["size_mb"] + im_1m_oi_st["size_mb"] + im_ticks_st["size_mb"], 2),
        },
        "tier2_files": {
            "all_1d": {
                "files": len(t2_1d_files),
                "size_mb": round(sum(f.stat().st_size for f in t2_1d_files) / (1024 * 1024), 2),
            },
            "okx_1m": _sum_exch_1m(("okx",)),
            "bybit_1m": _sum_exch_1m(("bybit",)),
            "gate_1m": _sum_exch_1m(("gate",)),
            "mexc_1m": _sum_exch_1m(("mexc",)),
            "bitget_1m": _sum_exch_1m(("bitget",)),
            "cb_deribit_1m": _sum_exch_1m(("coinbase", "deribit")),
            "onchain_1m": _sum_exch_1m(
                ("hyperliquid", "dydx", "gmx", "uniswap", "pancakeswap", "curve", "aerodrome", "raydium", "jupiter")
            ),
            "exchanges_1m_active": len(t2_1m_exchs),
        },
        "tier1_files": {
            "bybit_ob200": {
                "files": byb_l2_perp["files"] + byb_l2_spot["files"],
                "size_mb": round(byb_l2_perp["size_mb"] + byb_l2_spot["size_mb"], 2),
            },
            "okx_400lv": {
                "files": okx_l2_perp["files"] + okx_l2_spot["files"],
                "size_mb": round(okx_l2_perp["size_mb"] + okx_l2_spot["size_mb"], 2),
            },
            "us_pit": us_pit_st,
            "cn_daily": {
                "files": cn_1d_st["files"] + cn_adj_st["files"],
                "size_mb": round(cn_1d_st["size_mb"] + cn_adj_st["size_mb"], 2),
            },
            "hk_us_daily": {
                "files": hk_1d_st["files"] + us_1d_st["files"],
                "size_mb": round(hk_1d_st["size_mb"] + us_1d_st["size_mb"], 2),
            },
            "cn_pit_ca": {
                "files": cn_pit_st["files"] + cn_ca_st["files"],
                "size_mb": round(cn_pit_st["size_mb"] + cn_ca_st["size_mb"], 2),
            },
            "cn_adj_ca_mb": round(cn_adj_st["size_mb"] + cn_ca_st["size_mb"], 2),
        },
        "crash_20251011_files": {
            "e1_ref_metrics": {
                "files": e1_m["files"] + e1_r["files"] + e1_b["files"],
                "size_mb": round(e1_m["size_mb"] + e1_r["size_mb"] + e1_b["size_mb"], 2),
            },
            "e2_book_depth": e2_depth_st,
            "e3_trades": {
                "files": e3_tr_perp["files"] + e3_tr_spot["files"],
                "size_mb": round(e3_tr_perp["size_mb"] + e3_tr_spot["size_mb"], 2),
            },
            "e4_gate_l2": {
                "files": gate_l2_perp["files"] + gate_l2_spot["files"],
                "size_mb": round(gate_l2_perp["size_mb"] + gate_l2_spot["size_mb"], 2),
            },
        },
        "crash_20251011_btc_48h_files": _dir_any_stats(s.cold_root / "events" / "crash_20251011_btc_48h", ".parquet"),
        "futures_all_files": {
            "daily_ext": {
                "files": im_ext_st["files"] + d_ext["files"],
                "size_mb": round(im_ext_st["size_mb"] + d_ext["size_mb"], 2),
            },
            "bars_1m_oi": {
                "files": im_1m_oi_st["files"] + d_1m["files"],
                "size_mb": round(im_1m_oi_st["size_mb"] + d_1m["size_mb"], 2),
            },
            "ticks_500ms": {
                "files": im_ticks_st["files"] + d_tk["files"],
                "size_mb": round(im_ticks_st["size_mb"] + d_tk["size_mb"], 2),
            },
            "other_99_1d": {
                "files": d_b1d["files"] + d_ext["files"],
                "size_mb": round(d_b1d["size_mb"] + d_ext["size_mb"], 2),
            },
            "other_99_1m_oi": d_1m,
            "other_99_ticks": d_tk,
            "futures_meta": d_meta,
        },
    }


def _warm_status_disk_cache() -> None:
    global _STATUS_DISK_CACHE, _STATUS_DISK_TS, _STATUS_DISK_REFRESHING
    try:
        data = _compute_disk_status(get_settings())
        with _STATUS_DISK_LOCK:
            _STATUS_DISK_CACHE = data
            _STATUS_DISK_TS = time.time()
    except Exception:
        pass
    finally:
        with _STATUS_DISK_LOCK:
            _STATUS_DISK_REFRESHING = False


def _get_cached_disk_status(s: Any) -> dict[str, Any]:
    global _STATUS_DISK_CACHE, _STATUS_DISK_TS, _STATUS_DISK_REFRESHING
    now = time.time()
    with _STATUS_DISK_LOCK:
        cached = _STATUS_DISK_CACHE
        age = now - _STATUS_DISK_TS
        if cached is not None:
            if age >= _STATUS_DISK_TTL_SEC and not _STATUS_DISK_REFRESHING:
                _STATUS_DISK_REFRESHING = True
                threading.Thread(target=_warm_status_disk_cache, daemon=True, name="status-disk-refresh").start()
            return cached
    data = _compute_disk_status(s)
    with _STATUS_DISK_LOCK:
        _STATUS_DISK_CACHE = data
        _STATUS_DISK_TS = time.time()
    return data


_NAS_STATUS_LOCK = threading.Lock()
_NAS_STATUS_CACHE: dict[str, Any] = {
    "data": None,
    "fetched_mono": 0.0,
    "synced_utc_ms": 0,
    "last_attempt_mono": 0.0,
    "last_error": "",
}
_NAS_FAIL_COOLDOWN_SEC = 15.0
_NAS_STALE_MAX_SEC = 600.0


def _nas_upstream_config() -> tuple[str, str, float, float]:
    url = (os.getenv("NAS_UPSTREAM_URL") or "").strip().rstrip("/")
    key = (os.getenv("NAS_UPSTREAM_API_KEY") or "").strip()
    try:
        ttl = max(5.0, min(300.0, float(os.getenv("NAS_UPSTREAM_TTL_SEC", "30"))))
    except ValueError:
        ttl = 30.0
    try:
        timeout = max(2.0, min(15.0, float(os.getenv("NAS_UPSTREAM_TIMEOUT_SEC", "6"))))
    except ValueError:
        timeout = 6.0
    return url, key, ttl, timeout


def _scrub_nas_status_payload(raw: dict[str, Any]) -> dict[str, Any]:
    out = dict(raw)
    lake = out.get("lake")
    if isinstance(lake, dict):
        out["lake"] = {**lake, "hot_root": "nas-hot", "cold_root": "nas-cold"}
    return out


def _safe_upstream_err(exc: Exception) -> str:
    name = type(exc).__name__
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        return f"HTTP {exc.response.status_code}"
    return name


def _fetch_nas_status() -> tuple[dict[str, Any] | None, dict[str, Any]]:
    url, key, ttl, timeout = _nas_upstream_config()
    now_m = time.monotonic()
    with _NAS_STATUS_LOCK:
        cached = _NAS_STATUS_CACHE["data"]
        fetched_m = _NAS_STATUS_CACHE["fetched_mono"]
        synced_ms = _NAS_STATUS_CACHE["synced_utc_ms"]
        last_att_m = _NAS_STATUS_CACHE["last_attempt_mono"]
        last_err = _NAS_STATUS_CACHE["last_error"]
        if cached is not None and (now_m - fetched_m) < ttl:
            return cached, {
                "mode": "live",
                "online": True,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": round(now_m - fetched_m, 1),
                "error": "",
            }
        if last_att_m > 0 and (now_m - last_att_m) < _NAS_FAIL_COOLDOWN_SEC and last_err:
            age = round(now_m - fetched_m, 1) if fetched_m > 0 else None
            if cached is not None and age is not None and age < _NAS_STALE_MAX_SEC:
                return cached, {
                    "mode": "stale",
                    "online": False,
                    "synced_at_utc_ms": synced_ms,
                    "cache_age_sec": age,
                    "error": last_err,
                }
            return None, {
                "mode": "offline",
                "online": False,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": age,
                "error": last_err,
            }

        # Single-flight upstream fetch inside lock (short timeout, 15s fail cooldown)
        _NAS_STATUS_CACHE["last_attempt_mono"] = now_m
        headers = {"X-API-Key": key} if key else {}
        try:
            with httpx.Client(trust_env=False, timeout=timeout) as client:
                resp = client.get(f"{url}/v1/status", headers=headers)
                resp.raise_for_status()
                raw = resp.json()
            if not isinstance(raw, dict) or not isinstance(raw.get("lake"), dict):
                raise ValueError("InvalidStatusPayload")
            scrubbed = _scrub_nas_status_payload(raw)
            done_m = time.monotonic()
            done_ms = int(time.time() * 1000)
            _NAS_STATUS_CACHE["data"] = scrubbed
            _NAS_STATUS_CACHE["fetched_mono"] = done_m
            _NAS_STATUS_CACHE["synced_utc_ms"] = done_ms
            _NAS_STATUS_CACHE["last_error"] = ""
            return scrubbed, {
                "mode": "live",
                "online": True,
                "synced_at_utc_ms": done_ms,
                "cache_age_sec": 0.0,
                "error": "",
            }
        except Exception as exc:
            err_s = _safe_upstream_err(exc)
            _NAS_STATUS_CACHE["last_error"] = err_s
            age = round(time.monotonic() - fetched_m, 1) if fetched_m > 0 else None
            if cached is not None and age is not None and age < _NAS_STALE_MAX_SEC:
                return cached, {
                    "mode": "stale",
                    "online": False,
                    "synced_at_utc_ms": synced_ms,
                    "cache_age_sec": age,
                    "error": err_s,
                }
            return None, {
                "mode": "offline",
                "online": False,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": age,
                "error": err_s,
            }


@app.get("/v1/status")
def get_status() -> dict:
    if os.getenv("OI_STANDALONE_BOARD") == "1" and (os.getenv("NAS_UPSTREAM_URL") or "").strip():
        nas_data, nas_meta = _fetch_nas_status()
        if nas_data is not None:
            return {**nas_data, "nas_upstream": nas_meta}
        return {
            "lake": {"hot_root": "nas-hot", "cold_root": "nas-cold", "clean_datasets": {}},
            "crypto_matrix": {},
            "nas_upstream": nas_meta,
        }
    s = get_settings()
    disk = _get_cached_disk_status(s)
    if os.getenv("OI_STANDALONE_BOARD") == "1" and isinstance(disk.get("lake"), dict):
        disk = {**disk, "lake": {**disk["lake"], "hot_root": "cloud-hot", "cold_root": "cloud-cold"}}
    return {
        **disk,
        "tier1_deriv": _read_json_safe(s.meta_dir / "tier1_deriv_status.json", {"status": "starting"}),
        "tier1_equities": _read_json_safe(s.meta_dir / "tier1_equities_status.json", {"status": "starting"}),
        "tier1_crash_l2": _read_json_safe(s.meta_dir / "tier1_crash_l2_status.json", {"status": "starting"}),
        "tier2_klines": _read_json_safe(s.meta_dir / "tier2_klines_status.json", {"status": "starting"}),
        "phase1_queue": _read_json_safe(s.meta_dir / "phase1_queue_status.json", {"status": "starting"}),
        "csi1000": _read_json_safe(s.meta_dir / "csi1000_status.json", {"status": "idle"}),
        "crypto_kline_universe": _read_json_safe(s.meta_dir / "crypto_kline_status.json", {"status": "starting"}),
        "crash_20251011": _read_json_safe(s.meta_dir / "crash_20251011_status.json", {"status": "starting"}),
        "btc_backfill": _read_json_safe(s.meta_dir / "btc_backfill_status.json", {"status": "paused"}),
        "crash_20251011_btc_48h": _read_json_safe(s.meta_dir / "crash_20251011_btc_48h_status.json", {"status": "idle"}),
        "futures_all_1d_1m": _read_json_safe(s.meta_dir / "futures_all_status.json", {"status": "idle"}),
        "futures_ticks_queue": _read_json_safe(
            s.meta_dir / "futures_tick_pull_progress.json",
            {
                "status": "waiting_windows_bridge",
                "connected_windows_nodes": 0,
                "done_contracts": 0,
                "total_contracts": 8196,
                "pct": 0.0,
                "today_quota": {"uploaded_gb": 0.0, "cap_gb": 13.0, "uploaded_contracts": 0, "cap_contracts": 800},
                "current_contract": "",
                "detail": "等待本地快期 500ms Tick 拉取器同步心跳...",
            },
        ),
        "live_quotes_meta": (
            lambda raw: {
                "updated_at_bj": raw.get("updated_at_bj") or "",
                "is_trading_session": bool(raw.get("is_trading_session")),
                "symbols_count": len(raw.get("quotes") or {}),
            }
        )(_read_json_safe(s.buffer_dir / "csi1000_live_quotes.json", {})),
        "daily_full_sync": _read_json_safe(s.meta_dir / "daily_full_sync_status.json", {"status": "idle"}),
    }


@app.get("/v1/catalog")
def get_catalog() -> dict:
    s = get_settings()
    clean = s.clean_dir
    ev_root = s.cold_root / "events" / "crash_20251011_36h"
    con = _new_con()
    try:
        c1d_dir = clean / "bars_1d" / "asset=crypto"
        perp_1d = sorted(p.stem for p in (c1d_dir / "exchange=binance" / "market=perp").glob("*.parquet"))
        if (c1d_dir / "BTCUSDT_perp.parquet").exists() and "BTCUSDT" not in perp_1d:
            perp_1d.insert(0, "BTCUSDT")
        spot_1d = sorted(p.stem for p in (c1d_dir / "exchange=binance" / "market=spot").glob("*.parquet"))
        if (c1d_dir / "BTCUSDT_spot.parquet").exists() and "BTCUSDT" not in spot_1d:
            spot_1d.insert(0, "BTCUSDT")

        uni_1m = clean / "bars_1m" / "asset=crypto" / "exchange=binance"
        perp_1m_syms = sorted(p.name.split("=", 1)[-1] for p in (uni_1m / "market=perp").glob("symbol=*") if any(p.glob("*.parquet")))
        spot_1m_syms = sorted(p.name.split("=", 1)[-1] for p in (uni_1m / "market=spot").glob("symbol=*") if any(p.glob("*.parquet")))
        if "BTCUSDT" not in perp_1m_syms:
            perp_1m_syms.insert(0, "BTCUSDT")
        if "BTCUSDT" not in spot_1m_syms:
            spot_1m_syms.insert(0, "BTCUSDT")

        eq_summary = []
        for mkt_tag in ("eq_cn", "eq_hk", "eq_us"):
            m_files = [p for p in (clean / "bars_1d" / f"asset={mkt_tag}").rglob("*.parquet") if ".tmp." not in p.name]
            if m_files:
                files_sql = ", ".join(f"'{p.as_posix()}'" for p in m_files)
                row = _query_to_polars(
                    con,
                    f"SELECT '{mkt_tag}' AS market, COUNT(DISTINCT sid) AS stocks, COUNT(*) AS rows, MIN(trade_date) AS min_date, MAX(trade_date) AS max_date FROM read_parquet([{files_sql}], hive_partitioning=false)",
                ).to_dicts()[0]
                eq_summary.append(row)

        crypto_1d_counts: dict[str, int] = {"binance_perp": len(perp_1d), "binance_spot": len(spot_1d)}
        if c1d_dir.exists():
            for ex_dir in sorted(c1d_dir.glob("exchange=*")):
                ex_name = ex_dir.name.split("=", 1)[-1]
                if ex_name == "binance":
                    continue
                for mk_dir in sorted(ex_dir.glob("market=*")):
                    mk_name = mk_dir.name.split("=", 1)[-1]
                    cnt = len([p for p in mk_dir.glob("*.parquet") if ".tmp." not in p.name])
                    if cnt > 0:
                        crypto_1d_counts[f"{ex_name}_{mk_name}"] = cnt

        crypto_1m_counts: dict[str, int] = {"binance_perp": len(perp_1m_syms), "binance_spot": len(spot_1m_syms)}
        b1m_root = clean / "bars_1m" / "asset=crypto"
        if b1m_root.exists():
            for ex_dir in sorted(b1m_root.glob("exchange=*")):
                ex_name = ex_dir.name.split("=", 1)[-1]
                if ex_name == "binance":
                    continue
                for mk_dir in sorted(ex_dir.glob("market=*")):
                    mk_name = mk_dir.name.split("=", 1)[-1]
                    cnt = len([p for p in mk_dir.glob("symbol=*") if any(f for f in p.glob("*.parquet") if ".tmp." not in f.name)])
                    if cnt > 0:
                        crypto_1m_counts[f"{ex_name}_{mk_name}"] = cnt

        im_1d_syms = sorted(
            p.stem for p in (clean / "bars_1d" / "asset=futures_cn" / "product=IM").glob("*.parquet") if ".tmp." not in p.name
        ) if (clean / "bars_1d" / "asset=futures_cn" / "product=IM").exists() else []
        im_1m_syms = sorted(
            p.stem for p in (clean / "futures_1m_oi" / "product=IM").glob("*.parquet") if ".tmp." not in p.name
        ) if (clean / "futures_1m_oi" / "product=IM").exists() else []
        im_tick_hist = sorted(
            p.stem for p in (clean / "futures_ticks" / "product=IM").glob("IM2*.parquet") if ".tmp." not in p.name
        ) if (clean / "futures_ticks" / "product=IM").exists() else []
        im_tick_live = sorted(
            p.name.split("=", 1)[-1]
            for p in (clean / "futures_ticks" / "product=IM").glob("symbol=*")
            if p.is_dir() and any(p.glob("*.parquet"))
        ) if (clean / "futures_ticks" / "product=IM").exists() else []
        mo_files = sorted(
            p.name for p in (clean / "options_daily" / "product=MO").glob("*.parquet") if ".tmp." not in p.name
        ) if (clean / "options_daily" / "product=MO").exists() else []

        return {
            "lake_layout": {
                "hot_nvme_root": "/volume1/quant_hot/lake/clean",
                "cold_hdd_root": "/volume2/quant_cold",
                "bars_1d_partitions": [
                    "asset=crypto/exchange=<17_cex_dex>/market={perp,spot}/{SYMBOL}.parquet",
                    "asset=eq_cn/*.parquet",
                    "asset=eq_hk/*.parquet",
                    "asset=eq_us/*.parquet",
                    "asset=futures_cn/product=IM/{IM2208..IM2706,IM}.parquet",
                    "asset=index_cn/000852.SH.parquet",
                    "asset=etf_cn/{512100.SH,159845.SZ}.parquet",
                ],
                "bars_1m_partitions": [
                    "asset=crypto/exchange=<cex_dex>/market={perp,spot}/symbol={SYMBOL}/year={YYYY}.parquet",
                    "asset=futures_cn/product=IM/{IM2208..IM2706,IM}.parquet",
                    "asset=index_cn/000852.SH.parquet",
                    "asset=etf_cn/{512100.SH,159845.SZ}.parquet",
                ],
                "specialized_tables": {
                    "csi1000_cn": [
                        "futures_daily_ext/product=IM/all_contracts.parquet",
                        "futures_1m_oi/product=IM/{IM2208..IM2706,IM}.parquet",
                        "futures_ticks/product=IM/{IM2208..IM2706}.parquet",
                        "futures_ticks/product=IM/symbol={SYM}/date={YYYY-MM-DD}.parquet",
                        "futures_meta/{im_contracts.parquet,im_main_mapping.parquet}",
                        "options_daily/product=MO/{2022..2026}.parquet",
                    ],
                    "equities": [
                        "adj_factors/asset=eq_cn/",
                        "corporate_actions/market=CN/",
                        "financials_pit/market={US,CN}/",
                        "fx_rates/daily.parquet",
                    ],
                    "crypto": [
                        "funding_rates/exchange=binance/",
                        "deriv_metrics/exchange=binance/",
                        "book_depth_pct/",
                        "bvol_index/",
                        "trades/",
                        "/volume2/quant_cold/events/crash_20251011_36h/",
                    ],
                },
            },
            "sid_conventions": {
                "crypto_perp": "CRYPTO:BINANCE:BTCUSDT-PERP / CRYPTO:OKX:ETHUSDT-PERP / CRYPTO:HYPERLIQUID:BTC-PERP",
                "crypto_spot": "CRYPTO:BINANCE:BTCUSDT-SPOT / CRYPTO:COINBASE:BTCUSD-SPOT",
                "csi1000_futures": "FUT:CFFEX:IM2612 (单合约) / FUT:CFFEX:IM (主力连续)",
                "csi1000_options": "OPT:CFFEX:MO2412-C-6000",
                "csi1000_index_etf": "IDX:SSE:000852 / ETF:SSE:512100 / ETF:SZSE:159845",
                "equities": "EQ:CN:600519.SH / EQ:HKEX:00700 / EQ:US:AAPL",
            },
            "csi1000_cn": {
                "im_1d_series_count": len(im_1d_syms),
                "im_1d_symbols": im_1d_syms,
                "im_1m_oi_count": len(im_1m_syms),
                "im_500ms_hist_tick_count": len(im_tick_hist),
                "im_500ms_hist_tick_symbols": im_tick_hist,
                "im_500ms_live_tick_symbols": im_tick_live,
                "mo_options_yearly_files": mo_files,
                "index_and_etfs": ["IDX:SSE:000852", "ETF:SSE:512100", "ETF:SZSE:159845"],
            },
            "crypto_1d_counts": crypto_1d_counts,
            "crypto_1m_counts": crypto_1m_counts,
            "crash_20251011_36h": {
                "window_utc": "2025-10-10T09:00:00Z .. 2025-10-11T22:00:00Z",
                "perp_book_depth_coins": len(list((ev_root / "book_depth_pct").glob("*.parquet"))) if ev_root.exists() else 0,
                "perp_trades_coins": len(list((ev_root / "trades" / "exchange=binance" / "market=perp").glob("*.parquet"))) if ev_root.exists() else 0,
                "spot_trades_coins": len(list((ev_root / "trades" / "exchange=binance" / "market=spot").glob("*.parquet"))) if ev_root.exists() else 0,
                "gate_l2_pairs": len(list((ev_root / "gate_l2_orderbooks").glob("*/*"))) if ev_root.exists() else 0,
                "bybit_ob200_files": len(list((ev_root / "bybit_l2_ob200").rglob("*.zip"))) if ev_root.exists() else 0,
            },
            "equities_1d_markets": eq_summary,
            "sample_perp_1d_symbols": perp_1d[:25],
            "sample_spot_1d_symbols": spot_1d[:25],
        }
    finally:
        con.close()


def _candidate_symbols(sym: str) -> list[str]:
    out = [sym]
    for suffix in ("USDC", "USDT", "USD"):
        if not sym.endswith(suffix):
            out.append(f"{sym}{suffix}")
    return out


def _resolve_crypto_1m_files(s, exch: str, sym: str, tag: str) -> list[Path]:
    clean = s.clean_dir
    ev_root = s.cold_root / "events" / "crash_20251011_36h"
    files: list[Path] = []
    if tag in ("spot", "perp"):
        if exch == "binance" and sym == "BTCUSDT":
            files.extend(sorted((clean / "bars_1m" / "asset=crypto").glob(f"year=*/month=*/BTCUSDT_{tag}.parquet")))
        for c_sym in _candidate_symbols(sym):
            sym_dir = clean / "bars_1m" / "asset=crypto" / f"exchange={exch}" / f"market={tag}" / f"symbol={c_sym}"
            if sym_dir.exists():
                files.extend(sorted(p for p in sym_dir.glob("*.parquet") if ".tmp." not in p.name))
                if files:
                    break
    else:
        # mark / index / premium
        if exch == "binance" and sym == "BTCUSDT":
            files.extend(sorted((clean / "bars_1m" / "asset=crypto").glob(f"year=*/month=*/BTCUSDT_{tag}.parquet")))
        ev_f = ev_root / "bars_1m_ref" / f"{sym}_{tag}.parquet"
        if ev_f.exists():
            files.append(ev_f)
    return files


def _resolve_crypto_trades_files(s, sym: str, mkt: str, exch: str = "binance") -> list[Path]:
    files: list[Path] = []
    ev48_dir = s.cold_root / "events" / "crash_20251011_btc_48h" / f"exchange={exch}" / f"market={mkt}"
    if ev48_dir.exists():
        for c_sym in _candidate_symbols(sym):
            p48 = ev48_dir / f"{c_sym}.parquet"
            if p48.exists():
                files.append(p48)
                break
        if not files and sym.startswith(("BTC", "WBTC", "CBBTC")):
            files.extend(sorted(p for p in ev48_dir.glob("*.parquet") if ".tmp." not in p.name))
    if exch == "binance":
        ev_f = s.cold_root / "events" / "crash_20251011_36h" / "trades" / "exchange=binance" / f"market={mkt}" / f"{sym}.parquet"
        if ev_f.exists() and ev_f not in files:
            files.append(ev_f)
        hot_dir = s.clean_dir / "trades" / "asset=crypto" / "exchange=binance" / f"market={mkt}" / f"symbol={sym}"
        if hot_dir.exists():
            files.extend(sorted(p for p in hot_dir.glob("*.parquet") if ".tmp." not in p.name))
    return files


_CRYPTO_TAIL_LOCK = threading.Lock()
_CRYPTO_TAIL_CACHE: dict[tuple[str, str, int], tuple[float, pl.DataFrame]] = {}
_CRYPTO_1D_TAIL_CACHE: dict[tuple[str, str, str], tuple[float, pl.DataFrame]] = {}


def _fetch_binance_live_1d_tail(s, mkt: str, sym: str, sid: str, after_date_iso: str, end_date_iso: str) -> pl.DataFrame | None:
    """Fetch recent/live 1d klines from Binance REST when query extends past local 1d Parquet cutoff."""
    today_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    req_end = min(end_date_iso[:10], today_iso)
    if req_end < after_date_iso[:10]:
        return None
    ck = (mkt, sym, after_date_iso[:10])
    with _CRYPTO_TAIL_LOCK:
        cached = _CRYPTO_1D_TAIL_CACHE.get(ck)
        if cached and (time.monotonic() - cached[0] < 8.0):
            return cached[1]

    url = "https://fapi.binance.com/fapi/v1/klines" if mkt == "perp" else "https://api.binance.com/api/v3/klines"
    start_ts = int(datetime.fromisoformat(after_date_iso[:10]).replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_ts = int(datetime.fromisoformat(req_end).replace(hour=23, minute=59, second=59, tzinfo=timezone.utc).timestamp() * 1000)
    quote_ccy = "USDC" if sym.endswith("USDC") else "USDT"
    src_tag = f"binance_rest_live_1d_{mkt}"
    rows: list[dict[str, Any]] = []
    try:
        with httpx.Client(timeout=10.0, proxy=s.crypto_proxy_url) as cli:
            r = cli.get(url, params={"symbol": sym, "interval": "1d", "startTime": start_ts, "endTime": end_ts, "limit": 500})
            if r.status_code == 200:
                arr = r.json()
                if isinstance(arr, list):
                    for k in arr:
                        d_utc = datetime.fromtimestamp(int(k[0]) / 1000.0, tz=timezone.utc).date()
                        rows.append({
                            "trade_date": d_utc,
                            "sid": sid,
                            "open": float(k[1]),
                            "high": float(k[2]),
                            "low": float(k[3]),
                            "close": float(k[4]),
                            "volume": float(k[5]),
                            "turnover": float(k[7]),
                            "currency": quote_ccy,
                            "source": src_tag,
                        })
    except Exception:
        return None
    if not rows:
        return None
    df_1d = pl.DataFrame(rows)
    with _CRYPTO_TAIL_LOCK:
        if len(_CRYPTO_1D_TAIL_CACHE) > 256:
            _CRYPTO_1D_TAIL_CACHE.clear()
        _CRYPTO_1D_TAIL_CACHE[ck] = (time.monotonic(), df_1d)
    return df_1d


def _fetch_binance_live_1m_tail(s, mkt: str, sym: str, sid: str, after_ms: int, end_ms: int) -> pl.DataFrame | None:
    """Fetch recent/live 1m klines from Binance REST when query extends past local Parquet cutoff."""
    now_ms = int(time.time() * 1000)
    req_end = min(end_ms, now_ms)
    if req_end <= after_ms:
        return None
    bucket_key = (mkt, sym, after_ms // 60_000)
    with _CRYPTO_TAIL_LOCK:
        cached = _CRYPTO_TAIL_CACHE.get(bucket_key)
        if cached and (time.monotonic() - cached[0] < 4.0):
            return cached[1]

    url = "https://fapi.binance.com/fapi/v1/klines" if mkt == "perp" else "https://api.binance.com/api/v3/klines"
    rows: list[dict[str, Any]] = []
    cur_start = max(after_ms, req_end - 12 * 86_400_000)
    try:
        with httpx.Client(timeout=12.0, proxy=s.crypto_proxy_url) as cli:
            for _ in range(10):
                if cur_start > req_end:
                    break
                r = cli.get(url, params={"symbol": sym, "interval": "1m", "startTime": cur_start, "endTime": req_end, "limit": 1500})
                if r.status_code != 200:
                    break
                arr = r.json()
                if not isinstance(arr, list) or not arr:
                    break
                for k in arr:
                    rows.append({
                        "ts_utc_ms": int(k[0]),
                        "sid": sid,
                        "open": float(k[1]),
                        "high": float(k[2]),
                        "low": float(k[3]),
                        "close": float(k[4]),
                        "volume": float(k[5]),
                        "turnover": float(k[7]),
                        "trade_count": int(k[8]),
                    })
                last_open = int(arr[-1][0])
                if len(arr) < 1500 or last_open >= req_end - 60_000:
                    break
                cur_start = last_open + 60_000
    except Exception:
        return None

    if not rows:
        return None
    df_tail = pl.DataFrame(rows)
    with _CRYPTO_TAIL_LOCK:
        if len(_CRYPTO_TAIL_CACHE) > 256:
            _CRYPTO_TAIL_CACHE.clear()
        _CRYPTO_TAIL_CACHE[bucket_key] = (time.monotonic(), df_tail)
    return df_tail


@app.get("/v1/bars")
def get_bars(
    sid: str = Query(..., description="统一标的编码，如 CRYPTO:BINANCE:ETHUSDT-PERP, CRYPTO:BINANCE:BTCUSDT-SPOT, EQ:US:AAPL"),
    interval: Literal["1s", "5s", "1m", "5m", "15m", "30m", "1h", "4h", "1d"] = "1m",
    start: str = Query(..., description="起始时间（ISO 8601 UTC 或 YYYY-MM-DD）"),
    end: str = Query(..., description="结束时间（ISO 8601 UTC 或 YYYY-MM-DD）"),
    adj: Literal["none", "split"] = "none",
    limit: int = Query(5000, ge=1, le=200_000),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    s = get_settings()
    clean = s.clean_dir
    con = _new_con()
    try:
        # Domestic Futures (CFFEX/SHFE/DCE/CZCE/INE/GFEX), CFFEX Options (MO*), CN Index (000852), CN ETFs (512100/159845)
        sid_u = sid.strip().upper()
        if sid_u.startswith(("FUT:", "OPT:CFFEX:", "IDX:SSE:", "ETF:SSE:", "ETF:SZSE:")):
            raw_tail = sid_u.split(":")[-1]
            for sfx in (".CFX", ".CFE", ".SHF", ".DCE", ".ZCE", ".INE", ".GFE", ".SH", ".SZ"):
                if raw_tail.endswith(sfx):
                    raw_tail = raw_tail[: -len(sfx)]
            code = raw_tail
            prefix = ":".join(sid_u.split(":")[:2])
            norm_sid = f"{prefix}:{code}"
            m_prod = re.match(r"^([A-Z]+)", code)
            fut_prod = "IM" if code.startswith("IM") else (m_prod.group(1) if m_prod else "IM")
            if sid_u.startswith("OPT:CFFEX:"):
                opt_files = sorted((clean / "options_daily" / "product=MO").glob("*.parquet"))
                if not opt_files:
                    raise HTTPException(404, "MO option daily bars not ready yet")
                f_sql = ", ".join(f"'{p.as_posix()}'" for p in opt_files)
                sql = f"""
                    SELECT trade_date, sid, ts_code, open, high, low, close, settle, volume, turnover, oi
                    FROM read_parquet([{f_sql}], hive_partitioning=false)
                    WHERE sid = ? AND trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                    ORDER BY trade_date
                    LIMIT {int(limit)}
                """
                df = _query_to_polars(con, sql, [norm_sid, start[:10], end[:10]])
                return _format_df_response(df, format, filename=f"{code}_1d")

            if interval == "1d":
                live_q_map: dict[str, Any] = {}
                lq_file = s.buffer_dir / "csi1000_live_quotes.json"
                if lq_file.exists():
                    try:
                        live_q_map = json.loads(lq_file.read_text(encoding="utf-8")).get("quotes") or {}
                    except Exception:
                        pass

                if sid_u.startswith("FUT:"):
                    ext_p = clean / "futures_daily_ext" / f"product={fut_prod}" / "all_contracts.parquet"
                    if ext_p.exists():
                        sql = f"""
                            SELECT trade_date, sid, ts_code, open, high, low, close, pre_settle, settle, volume, turnover, oi, oi_chg
                            FROM read_parquet('{ext_p.as_posix()}', hive_partitioning=false)
                            WHERE sid = ? AND trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                            ORDER BY trade_date
                            LIMIT {int(limit)}
                        """
                        df = _query_to_polars(con, sql, [norm_sid, start[:10], end[:10]])
                        lq = live_q_map.get(norm_sid)
                        if lq and start[:10] <= lq.get("trade_date", "") <= end[:10]:
                            td_live = date.fromisoformat(lq["trade_date"])
                            if df.height == 0 or df["trade_date"][-1] < td_live:
                                live_row = pl.DataFrame([{
                                    "trade_date": td_live,
                                    "sid": norm_sid,
                                    "ts_code": lq.get("symbol", f"{code}.CFX"),
                                    "open": float(lq.get("open", lq["last_price"])),
                                    "high": float(lq.get("high", lq["last_price"])),
                                    "low": float(lq.get("low", lq["last_price"])),
                                    "close": float(lq["last_price"]),
                                    "pre_settle": float(lq.get("pre_settle", 0.0)),
                                    "settle": float(lq.get("settle") or lq["last_price"]),
                                    "volume": float(lq.get("volume", 0.0)),
                                    "turnover": float(lq.get("turnover", 0.0)),
                                    "oi": float(lq.get("oi", 0.0)),
                                    "oi_chg": float(lq.get("oi", 0.0) - lq.get("pre_oi", 0.0)) if lq.get("pre_oi") else 0.0,
                                }])
                                df = pl.concat([df, live_row], how="diagonal_relaxed") if df.height > 0 else live_row
                        if df.height > 0:
                            return _format_df_response(df.head(limit), format, filename=f"{code}_1d")
                cand_1d = [
                    clean / "bars_1d" / "asset=futures_cn" / f"product={fut_prod}" / f"{code}.parquet",
                    clean / "bars_1d" / "asset=index_cn" / f"{code}.SH.parquet",
                    clean / "bars_1d" / "asset=etf_cn" / f"{code}.SH.parquet",
                    clean / "bars_1d" / "asset=etf_cn" / f"{code}.SZ.parquet",
                ]
                hit = [p for p in cand_1d if p.exists()]
                if not hit:
                    raise HTTPException(404, f"No 1d bars found for {norm_sid}")
                sql = f"""
                    SELECT trade_date, sid, open, high, low, close, volume, turnover, currency
                    FROM read_parquet('{hit[0].as_posix()}', hive_partitioning=false)
                    WHERE trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                    ORDER BY trade_date
                    LIMIT {int(limit)}
                """
                df = _query_to_polars(con, sql, [start[:10], end[:10]])
                lq = live_q_map.get(norm_sid)
                if lq and start[:10] <= lq.get("trade_date", "") <= end[:10]:
                    td_live = date.fromisoformat(lq["trade_date"])
                    if df.height == 0 or df["trade_date"][-1] < td_live:
                        live_row = pl.DataFrame([{
                            "trade_date": td_live,
                            "sid": norm_sid,
                            "open": float(lq.get("open", lq["last_price"])),
                            "high": float(lq.get("high", lq["last_price"])),
                            "low": float(lq.get("low", lq["last_price"])),
                            "close": float(lq["last_price"]),
                            "volume": float(lq.get("volume", 0.0)),
                            "turnover": float(lq.get("turnover", 0.0)),
                            "currency": "CNY",
                        }])
                        df = pl.concat([df, live_row], how="diagonal_relaxed") if df.height > 0 else live_row
                return _format_df_response(df.head(limit), format, filename=f"{code}_1d")

            start_ms = _parse_ts_ms(start)
            end_adj = end + "T23:59:59Z" if len(end.strip()) == 10 else end
            end_ms = _parse_ts_ms(end_adj)
            bucket_ms = INTERVAL_MS_MAP[interval]
            live_1m_p = clean / "futures_1m_live" / f"{code}.parquet"

            if sid_u.startswith("FUT:"):
                ext_1m = clean / "futures_1m_oi" / f"product={fut_prod}" / f"{code}.parquet"
                if ext_1m.exists() or live_1m_p.exists():
                    unions: list[str] = []
                    if ext_1m.exists():
                        unions.append(
                            f"SELECT ts_utc_ms, trade_time_bj, open, high, low, close, volume, turnover, oi, 1 AS prio FROM read_parquet('{ext_1m.as_posix()}', hive_partitioning=false) WHERE ts_utc_ms BETWEEN {int(start_ms)} AND {int(end_ms)}"
                        )
                    if live_1m_p.exists():
                        unions.append(
                            f"SELECT ts_utc_ms, trade_time_bj, open, high, low, close, volume, turnover, oi, 2 AS prio FROM read_parquet('{live_1m_p.as_posix()}', hive_partitioning=false) WHERE ts_utc_ms BETWEEN {int(start_ms)} AND {int(end_ms)}"
                        )
                    union_sql = " UNION ALL ".join(unions)
                    sql = f"""
                        WITH merged_1m AS (
                            SELECT * FROM ({union_sql})
                            QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_utc_ms ORDER BY prio ASC) = 1
                        )
                        SELECT
                            (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                            FIRST(trade_time_bj ORDER BY ts_utc_ms) AS trade_time_bj,
                            '{norm_sid}' AS sid,
                            FIRST(open ORDER BY ts_utc_ms) AS open,
                            MAX(high) AS high,
                            MIN(low) AS low,
                            LAST(close ORDER BY ts_utc_ms) AS close,
                            SUM(volume) AS volume,
                            SUM(turnover) AS turnover,
                            LAST(oi ORDER BY ts_utc_ms) AS oi
                        FROM merged_1m
                        GROUP BY 1
                        ORDER BY 1
                        LIMIT {int(limit)}
                    """
                    df = _query_to_polars(con, sql)
                    return _format_df_response(df, format, filename=f"{code}_{interval}")

            cand_1m = [
                clean / "bars_1m" / "asset=index_cn" / f"{code}.SH.parquet",
                clean / "bars_1m" / "asset=etf_cn" / f"{code}.SH.parquet",
                clean / "bars_1m" / "asset=etf_cn" / f"{code}.SZ.parquet",
            ]
            hit_m = [p for p in cand_1m if p.exists()]
            if not hit_m and not live_1m_p.exists():
                raise HTTPException(404, f"No 1m bars found yet for {norm_sid}")
            unions_idx: list[str] = []
            if hit_m:
                unions_idx.append(
                    f"SELECT ts_utc_ms, open, high, low, close, volume, turnover, 1 AS prio FROM read_parquet('{hit_m[0].as_posix()}', hive_partitioning=false) WHERE ts_utc_ms BETWEEN {int(start_ms)} AND {int(end_ms)}"
                )
            if live_1m_p.exists():
                unions_idx.append(
                    f"SELECT ts_utc_ms, open, high, low, close, volume, turnover, 2 AS prio FROM read_parquet('{live_1m_p.as_posix()}', hive_partitioning=false) WHERE ts_utc_ms BETWEEN {int(start_ms)} AND {int(end_ms)}"
                )
            union_idx_sql = " UNION ALL ".join(unions_idx)
            sql = f"""
                WITH merged_idx AS (
                    SELECT * FROM ({union_idx_sql})
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_utc_ms ORDER BY prio ASC) = 1
                )
                SELECT
                    (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                    strftime(to_timestamp(((ts_utc_ms // {bucket_ms}) * {bucket_ms}) / 1000.0) + INTERVAL 8 HOUR, '%Y-%m-%d %H:%M:%S') AS trade_time_bj,
                    '{norm_sid}' AS sid,
                    FIRST(open ORDER BY ts_utc_ms) AS open,
                    MAX(high) AS high,
                    MIN(low) AS low,
                    LAST(close ORDER BY ts_utc_ms) AS close,
                    SUM(volume) AS volume,
                    SUM(turnover) AS turnover
                FROM merged_idx
                GROUP BY 1, 2
                ORDER BY 1
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql)
            return _format_df_response(df, format, filename=f"{code}_{interval}")

        if sid_u.startswith("EQ:"):
            mkt, norm_eq_sid = _normalize_equity_sid(sid_u)
            if interval == "1d":
                m_files = [p for p in (clean / "bars_1d" / f"asset=eq_{mkt}").rglob("*.parquet") if ".tmp." not in p.name]
                if not m_files:
                    raise HTTPException(404, f"No daily bars ingested yet for {mkt}")
                f_sql = ", ".join(f"'{p.as_posix()}'" for p in m_files)
                sql = f"""
                    SELECT DISTINCT trade_date, sid, open, high, low, close, volume, turnover, currency
                    FROM read_parquet([{f_sql}], hive_partitioning=false)
                    WHERE sid = ? AND trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                    ORDER BY trade_date
                    LIMIT {int(limit)}
                """
                df = _query_to_polars(con, sql, [norm_eq_sid, start[:10], end[:10]])
                return _format_df_response(df, format, filename=f"{norm_eq_sid.replace(':', '_')}_1d")

            if interval in ("1s", "5s"):
                raise HTTPException(400, "Equities support 1m/5m/15m/30m/1h/4h/1d intervals")
            eq_code = norm_eq_sid.split(":")[-1]
            eq_1m_p = clean / "bars_1m" / f"asset=eq_{mkt}" / f"{eq_code}.parquet"
            if not eq_1m_p.exists():
                raise HTTPException(404, f"1m bars for {norm_eq_sid} are queued in Phase-1 equity 1m backfill; check /v1/status")
            start_ms = _parse_ts_ms(start)
            end_adj = end + "T23:59:59Z" if len(end.strip()) == 10 else end
            end_ms = _parse_ts_ms(end_adj)
            bucket_ms = INTERVAL_MS_MAP[interval]
            sql = f"""
                SELECT
                    (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                    to_timestamp(((ts_utc_ms // {bucket_ms}) * {bucket_ms}) / 1000.0) AS ts_utc,
                    '{norm_eq_sid}' AS sid,
                    FIRST(open ORDER BY ts_utc_ms) AS open,
                    MAX(high) AS high,
                    MIN(low) AS low,
                    LAST(close ORDER BY ts_utc_ms) AS close,
                    SUM(volume) AS volume,
                    SUM(turnover) AS turnover
                FROM read_parquet('{eq_1m_p.as_posix()}', hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN ? AND ?
                GROUP BY 1, 2
                ORDER BY 1
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql, [start_ms, end_ms])
            return _format_df_response(df, format, filename=f"{norm_eq_sid.replace(':', '_')}_{interval}")

        exch, sym, tag = _parse_crypto_sid(sid)
        start_ms = _parse_ts_ms(start)
        end_ms = _parse_ts_ms(end)
        bucket_ms = INTERVAL_MS_MAP[interval]

        # 1. Native Crypto 1d bars across ALL exchanges (Binance, OKX, Bybit, Gate, Bitget, MEXC, Coinbase, Deribit, HL, dYdX, DEXs)
        if interval == "1d" and tag in ("spot", "perp"):
            cand_1d = [
                clean / "bars_1d" / "asset=crypto" / f"exchange={exch}" / f"market={tag}" / f"{c_sym}.parquet"
                for c_sym in _candidate_symbols(sym)
            ]
            if exch == "binance":
                cand_1d.append(clean / "bars_1d" / "asset=crypto" / f"{sym}_{tag}.parquet")
            hit_1d = [p for p in cand_1d if p.exists()]
            if hit_1d:
                sql = f"""
                    SELECT trade_date, sid, open, high, low, close, volume, turnover, currency, source
                    FROM read_parquet('{hit_1d[0].as_posix()}', hive_partitioning=false)
                    WHERE trade_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
                    ORDER BY trade_date
                    LIMIT {int(limit)}
                """
                df = _query_to_polars(con, sql, [start[:10], end[:10]])
                if exch == "binance":
                    max_d_rows = con.execute(f"SELECT MAX(trade_date) FROM read_parquet('{hit_1d[0].as_posix()}', hive_partitioning=false)").fetchall()
                    local_max_d = max_d_rows[0][0] if (max_d_rows and max_d_rows[0][0] is not None) else None
                    if local_max_d is not None and end[:10] > str(local_max_d):
                        c_sym_1d = hit_1d[0].stem.split("_")[0] if hit_1d[0].stem.endswith(("_perp", "_spot")) else hit_1d[0].stem
                        norm_1d_sid = f"CRYPTO:BINANCE:{c_sym_1d}-{tag.upper()}"
                        nxt_iso = (local_max_d + timedelta(days=1)).isoformat() if hasattr(local_max_d, "isoformat") else end[:10]
                        tail_1d = _fetch_binance_live_1d_tail(s, tag, c_sym_1d, norm_1d_sid, max(start[:10], nxt_iso), end[:10])
                        if tail_1d is not None and tail_1d.height > 0:
                            df = pl.concat([df, tail_1d], how="diagonal_relaxed") if df.height > 0 else tail_1d
                            df = df.unique(subset=["trade_date"], keep="first").sort("trade_date").head(limit)
                return _format_df_response(df, format, filename=f"{sid.replace(':', '_')}_1d")

        # 2. Sub-minute (1s / 5s) dynamically synthesized from raw trades (e.g. 2025-10-11 36h crash window!)
        if interval in ("1s", "5s"):
            mkt = "spot" if tag == "spot" else "perp"
            tr_files = _resolve_crypto_trades_files(s, sym, mkt)
            if not tr_files:
                raise HTTPException(404, f"No raw trades ingested yet for {sid} in requested window")
            f_list = ", ".join(f"'{p.as_posix()}'" for p in tr_files)
            sql = f"""
                SELECT
                    (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                    to_timestamp(((ts_utc_ms // {bucket_ms}) * {bucket_ms}) / 1000.0) AS ts_utc,
                    '{sid}' AS sid,
                    FIRST(price ORDER BY ts_utc_ms, trade_id) AS open,
                    MAX(price) AS high,
                    MIN(price) AS low,
                    LAST(price ORDER BY ts_utc_ms, trade_id) AS close,
                    SUM(qty) AS volume,
                    SUM(quote_qty) AS turnover,
                    SUM(CASE WHEN aggressor_side = 1 THEN qty ELSE 0 END) AS taker_buy_vol,
                    SUM(CASE WHEN aggressor_side = -1 THEN qty ELSE 0 END) AS taker_sell_vol,
                    COUNT(*) AS trade_count
                FROM read_parquet([{f_list}], hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN ? AND ?
                GROUP BY 1, 2
                ORDER BY 1
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql, [start_ms, end_ms])
            return _format_df_response(df, format, filename=f"{sid.replace(':', '_')}_{interval}")

        # 3. >= 1m Crypto bars (targeted per-exchange, per-symbol file lookup + real-time Binance REST hot-tail!)
        end_adj_c = end + "T23:59:59Z" if len(end.strip()) == 10 else end
        end_ms = _parse_ts_ms(end_adj_c)
        m1_files = _resolve_crypto_1m_files(s, exch, sym, tag)
        if not m1_files:
            raise HTTPException(404, f"1m bars for {sid} are still queued in universe backfill; check /v1/status")
        f_list = ", ".join(f"'{p.as_posix()}'" for p in m1_files)

        tail_df: pl.DataFrame | None = None
        if exch == "binance" and tag in ("perp", "spot"):
            max_rows = con.execute(f"SELECT MAX(ts_utc_ms) FROM read_parquet('{m1_files[-1].as_posix()}', hive_partitioning=false)").fetchall()
            local_max = int(max_rows[0][0]) if (max_rows and max_rows[0][0] is not None) else 0
            if end_ms > local_max + 60_000:
                c_sym_actual = m1_files[-1].parent.name.split("=", 1)[-1] if "symbol=" in m1_files[-1].parent.name else sym
                norm_c_sid = f"CRYPTO:BINANCE:{c_sym_actual}-{tag.upper()}"
                tail_df = _fetch_binance_live_1m_tail(s, tag, c_sym_actual, norm_c_sid, local_max + 60_000, end_ms)

        if tail_df is not None and tail_df.height > 0:
            con.register("_crypto_live_tail", tail_df.to_arrow())
            sql = f"""
                WITH merged_c AS (
                    SELECT
                        CAST(ts_utc_ms AS BIGINT) AS ts_utc_ms,
                        CAST(sid AS VARCHAR) AS sid,
                        CAST(open AS DOUBLE) AS open,
                        CAST(high AS DOUBLE) AS high,
                        CAST(low AS DOUBLE) AS low,
                        CAST(close AS DOUBLE) AS close,
                        CAST(volume AS DOUBLE) AS volume,
                        CAST(turnover AS DOUBLE) AS turnover,
                        CAST(trade_count AS BIGINT) AS trade_count,
                        1 AS prio
                    FROM read_parquet([{f_list}], hive_partitioning=false)
                    WHERE ts_utc_ms BETWEEN ? AND ?
                    UNION ALL
                    SELECT
                        CAST(ts_utc_ms AS BIGINT) AS ts_utc_ms,
                        CAST(sid AS VARCHAR) AS sid,
                        CAST(open AS DOUBLE) AS open,
                        CAST(high AS DOUBLE) AS high,
                        CAST(low AS DOUBLE) AS low,
                        CAST(close AS DOUBLE) AS close,
                        CAST(volume AS DOUBLE) AS volume,
                        CAST(turnover AS DOUBLE) AS turnover,
                        CAST(trade_count AS BIGINT) AS trade_count,
                        2 AS prio
                    FROM _crypto_live_tail
                    WHERE ts_utc_ms BETWEEN ? AND ?
                ),
                dedup_c AS (
                    SELECT * FROM merged_c
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY ts_utc_ms ORDER BY prio ASC) = 1
                )
                SELECT
                    (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                    to_timestamp(((ts_utc_ms // {bucket_ms}) * {bucket_ms}) / 1000.0) AS ts_utc,
                    LAST(sid ORDER BY ts_utc_ms) AS sid,
                    FIRST(open ORDER BY ts_utc_ms) AS open,
                    MAX(high) AS high,
                    MIN(low) AS low,
                    LAST(close ORDER BY ts_utc_ms) AS close,
                    SUM(volume) AS volume,
                    SUM(turnover) AS turnover,
                    SUM(trade_count) AS trade_count
                FROM dedup_c
                GROUP BY 1, 2
                ORDER BY 1
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql, [start_ms, end_ms, start_ms, end_ms])
            return _format_df_response(df, format, filename=f"{sid.replace(':', '_')}_{interval}")

        sql = f"""
            SELECT
                (ts_utc_ms // {bucket_ms}) * {bucket_ms} AS ts_utc_ms,
                to_timestamp(((ts_utc_ms // {bucket_ms}) * {bucket_ms}) / 1000.0) AS ts_utc,
                LAST(sid ORDER BY ts_utc_ms) AS sid,
                FIRST(open ORDER BY ts_utc_ms) AS open,
                MAX(high) AS high,
                MIN(low) AS low,
                LAST(close ORDER BY ts_utc_ms) AS close,
                SUM(volume) AS volume,
                SUM(turnover) AS turnover,
                SUM(trade_count) AS trade_count
            FROM read_parquet([{f_list}], hive_partitioning=false)
            WHERE ts_utc_ms BETWEEN ? AND ?
            GROUP BY 1, 2
            ORDER BY 1
            LIMIT {int(limit)}
        """
        df = _query_to_polars(con, sql, [start_ms, end_ms])
        return _format_df_response(df, format, filename=f"{sid.replace(':', '_')}_{interval}")
    finally:
        con.close()


@app.get("/v1/ticks")
def get_ticks(
    sid: str = Query(..., description="如 FUT:CFFEX:IM2612, CRYPTO:BINANCE:ETHUSDT-PERP, CRYPTO:BINANCE:BTCUSDT-SPOT"),
    kind: Literal["trades", "book_depth", "tick_500ms"] = "trades",
    start: str | None = Query(None, description="起始时间（ISO 8601 或 YYYY-MM-DD）"),
    end: str | None = Query(None, description="结束时间（ISO 8601 或 YYYY-MM-DD）"),
    limit: int = Query(5000, ge=1, le=500_000),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    sid_u = sid.strip().upper()
    if sid_u.startswith(("FUT:", "IDX:SSE:", "IM2", "MAIN_IM", "IDX_")):
        return get_futures_ticks(symbol=sid_u, start=start, end=end, limit=min(limit, 200_000), format=format)
    if not start or not end:
        raise HTTPException(400, "Crypto ticks require both start and end timestamps")
    s = get_settings()
    exch, sym, tag = _parse_crypto_sid(sid)
    start_ms = _parse_ts_ms(start)
    end_adj = end + "T23:59:59Z" if len(end.strip()) == 10 else end
    end_ms = _parse_ts_ms(end_adj)
    con = _new_con()
    try:
        if kind == "book_depth":
            bd_files: list[Path] = []
            ev_bd = s.cold_root / "events" / "crash_20251011_36h" / "book_depth_pct" / f"{sym}.parquet"
            if ev_bd.exists():
                bd_files.append(ev_bd)
            hot_bd = s.clean_dir / "book_depth_pct" / "exchange=binance" / f"symbol={sym}"
            if hot_bd.exists():
                bd_files.extend(sorted(hot_bd.glob("*.parquet")))
            if not bd_files:
                raise HTTPException(404, f"No book_depth found yet for {sym}")
            f_list = ", ".join(f"'{p.as_posix()}'" for p in bd_files)
            sql = f"""
                SELECT DISTINCT to_timestamp(ts_utc_ms / 1000.0) AS ts_utc, ts_utc_ms, sid, percentage, depth_qty, notional_usd
                FROM read_parquet([{f_list}], hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN ? AND ?
                ORDER BY ts_utc_ms, percentage
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql, [start_ms, end_ms])
            return _format_df_response(df, format, filename=f"{sym}_book_depth")

        mkt = "spot" if tag == "spot" else "perp"
        tr_files = _resolve_crypto_trades_files(s, sym, mkt, exch=exch)
        if not tr_files:
            raise HTTPException(404, f"No trades files found yet for {sid}")
        f_list = ", ".join(f"'{p.as_posix()}'" for p in tr_files)
        sql = f"""
            SELECT DISTINCT to_timestamp(ts_utc_ms / 1000.0) AS ts_utc, ts_utc_ms, sid, trade_id, price, qty, quote_qty, aggressor_side, source
            FROM read_parquet([{f_list}], hive_partitioning=false)
            WHERE ts_utc_ms BETWEEN ? AND ?
            ORDER BY ts_utc_ms, trade_id
            LIMIT {int(limit)}
        """
        df = _query_to_polars(con, sql, [start_ms, end_ms])
        return _format_df_response(df, format, filename=f"{sym}_trades_{mkt}")
    finally:
        con.close()


@app.get("/v1/factors")
def get_factors(
    sid: str = Query(..., description="如 EQ:US:AAPL, EQ:US:NVDA, EQ:HKEX:00700, EQ:CN:600519.SH"),
    start: str = Query("2020-01-01"),
    end: str = Query("2099-12-31"),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    s = get_settings()
    d_start = date.fromisoformat(start[:10])
    d_end = date.fromisoformat(end[:10])
    mkt, norm_sid = _normalize_equity_sid(sid)

    with QuantLakeClient(hot_root=s.hot_root, settings=s) as lake:
        dd = lake.ath_drawdown_daily(norm_sid, market=mkt)
        if mkt == "us" and any((s.clean_dir / "financials_pit" / "market=US").glob("*.parquet")):
            val = lake.pit_valuation_us(norm_sid)
            if val.height > 0:
                df = val.join(
                    dd.select(["trade_date", "adj_close", "ath_so_far", "drawdown_from_ath"]),
                    on="trade_date",
                    how="left",
                )
            else:
                df = dd
        else:
            df = dd

    df = df.filter((pl.col("trade_date") >= d_start) & (pl.col("trade_date") <= d_end))
    return _format_df_response(df, format, filename=f"{norm_sid.replace(':', '_')}_factors")


@app.get("/v1/derivatives")
def get_derivatives(
    symbol: str = Query("BTCUSDT", description="合约交易对，如 BTCUSDT, ETHUSDT, SOLUSDT"),
    kind: Literal["funding", "metrics", "bvol"] = "metrics",
    start: str = Query(...),
    end: str = Query(...),
    limit: int = Query(5000, ge=1, le=200_000),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    s = get_settings()
    sym = symbol.upper()
    ev_root = s.cold_root / "events" / "crash_20251011_36h"
    start_ms = _parse_ts_ms(start)
    end_ms = _parse_ts_ms(end)
    con = _new_con()
    try:
        files: list[Path] = []
        if kind == "funding":
            fp_new = s.clean_dir / "funding_rates" / "exchange=binance" / "market=perp" / f"{sym}.parquet"
            if fp_new.exists():
                files.append(fp_new)
            fdir = s.clean_dir / "funding_rates" / "exchange=binance" / f"symbol={sym}"
            if fdir.exists():
                files.extend(sorted(fdir.glob("*.parquet")))
        elif kind == "metrics":
            ev_m = ev_root / "deriv_metrics" / f"{sym}.parquet"
            if ev_m.exists():
                files.append(ev_m)
            h_m = s.clean_dir / "deriv_metrics" / "exchange=binance" / f"symbol={sym}"
            if h_m.exists():
                files.extend(sorted(h_m.glob("*.parquet")))
        else:
            bsym = sym if "BVOL" in sym else f"{sym.replace('USDT', '')}BVOLUSDT"
            ev_b = ev_root / "bvol_index" / f"{bsym}.parquet"
            if ev_b.exists():
                files.append(ev_b)
            h_b = s.clean_dir / "bvol_index" / "exchange=binance" / f"symbol={bsym}"
            if h_b.exists():
                files.extend(sorted(h_b.glob("*.parquet")))

        if not files:
            raise HTTPException(404, f"{kind} for {sym} not yet available; check /v1/status")
        f_list = ", ".join(f"'{p.as_posix()}'" for p in files)
        sql = f"""
            SELECT DISTINCT to_timestamp(ts_utc_ms / 1000.0) AS ts_utc, *
            FROM read_parquet([{f_list}], hive_partitioning=false)
            WHERE ts_utc_ms BETWEEN ? AND ?
            ORDER BY ts_utc_ms
            LIMIT {int(limit)}
        """
        df = _query_to_polars(con, sql, [start_ms, end_ms])
        return _format_df_response(df, format, filename=f"{sym}_{kind}")
    finally:
        con.close()


def _trace_symbol_window(sym: str, start: str, end: str, format: str) -> Response:
    s = get_settings()
    sym = sym.upper()
    start_ms = _parse_ts_ms(start)
    end_ms = _parse_ts_ms(end)
    ev_root = s.cold_root / "events" / "crash_20251011_36h"

    bar_files = (
        _resolve_crypto_1m_files(s, "binance", sym, "spot")
        + _resolve_crypto_1m_files(s, "binance", sym, "perp")
        + _resolve_crypto_1m_files(s, "binance", sym, "mark")
        + _resolve_crypto_1m_files(s, "binance", sym, "index")
    )
    if not bar_files:
        raise HTTPException(404, f"1m bars not yet ingested for {sym}")

    bd_files: list[Path] = []
    if (ev_root / "book_depth_pct" / f"{sym}.parquet").exists():
        bd_files.append(ev_root / "book_depth_pct" / f"{sym}.parquet")
    if (s.clean_dir / "book_depth_pct" / "exchange=binance" / f"symbol={sym}").exists():
        bd_files.extend(sorted((s.clean_dir / "book_depth_pct" / "exchange=binance" / f"symbol={sym}").glob("*.parquet")))

    met_files: list[Path] = []
    if (ev_root / "deriv_metrics" / f"{sym}.parquet").exists():
        met_files.append(ev_root / "deriv_metrics" / f"{sym}.parquet")
    if (s.clean_dir / "deriv_metrics" / "exchange=binance" / f"symbol={sym}").exists():
        met_files.extend(sorted((s.clean_dir / "deriv_metrics" / "exchange=binance" / f"symbol={sym}").glob("*.parquet")))

    bsym = "ETHBVOLUSDT" if sym.startswith("ETH") else "BTCBVOLUSDT"
    bvol_files: list[Path] = []
    if (ev_root / "bvol_index" / f"{bsym}.parquet").exists():
        bvol_files.append(ev_root / "bvol_index" / f"{bsym}.parquet")
    if (s.clean_dir / "bvol_index" / "exchange=binance" / f"symbol={bsym}").exists():
        bvol_files.extend(sorted((s.clean_dir / "bvol_index" / "exchange=binance" / f"symbol={bsym}").glob("*.parquet")))

    con = _new_con()
    try:
        b_sql = ", ".join(f"'{p.as_posix()}'" for p in bar_files)
        bd_cte = (
            f"""
            bd AS (
                SELECT
                    ts_utc_ms,
                    MAX(CASE WHEN percentage = -0.2 THEN notional_usd END) AS bid_depth_02pct_usd,
                    MAX(CASE WHEN percentage = 0.2 THEN notional_usd END) AS ask_depth_02pct_usd,
                    MAX(CASE WHEN percentage = -1.0 THEN notional_usd END) AS bid_depth_1pct_usd,
                    MAX(CASE WHEN percentage = 1.0 THEN notional_usd END) AS ask_depth_1pct_usd
                FROM read_parquet([{', '.join(f"'{p.as_posix()}'" for p in bd_files)}], hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN {start_ms - 60_000} AND {end_ms}
                GROUP BY 1 ORDER BY 1
            ),
            """
            if bd_files
            else "bd AS (SELECT CAST(0 AS BIGINT) AS ts_utc_ms, NULL::DOUBLE AS bid_depth_02pct_usd, NULL::DOUBLE AS ask_depth_02pct_usd, NULL::DOUBLE AS bid_depth_1pct_usd, NULL::DOUBLE AS ask_depth_1pct_usd WHERE FALSE),"
        )
        met_cte = (
            f"""
            met AS (
                SELECT DISTINCT ts_utc_ms, open_interest, open_interest_usd, top_trader_ls_pos_ratio, taker_buy_sell_vol_ratio
                FROM read_parquet([{', '.join(f"'{p.as_posix()}'" for p in met_files)}], hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN {start_ms - 600_000} AND {end_ms}
                ORDER BY 1
            ),
            """
            if met_files
            else "met AS (SELECT CAST(0 AS BIGINT) AS ts_utc_ms, NULL::DOUBLE AS open_interest, NULL::DOUBLE AS open_interest_usd, NULL::DOUBLE AS top_trader_ls_pos_ratio, NULL::DOUBLE AS taker_buy_sell_vol_ratio WHERE FALSE),"
        )
        bvol_cte = (
            f"""
            bv AS (
                SELECT DISTINCT ts_utc_ms, bvol_index
                FROM read_parquet([{', '.join(f"'{p.as_posix()}'" for p in bvol_files)}], hive_partitioning=false)
                WHERE ts_utc_ms BETWEEN {start_ms - 10_000} AND {end_ms}
                ORDER BY 1
            ),
            """
            if bvol_files
            else "bv AS (SELECT CAST(0 AS BIGINT) AS ts_utc_ms, NULL::DOUBLE AS bvol_index WHERE FALSE),"
        )

        sql = f"""
        WITH bars AS (
            SELECT ts_utc_ms, sid, close, low, volume, turnover
            FROM read_parquet([{b_sql}], hive_partitioning=false)
            WHERE ts_utc_ms BETWEEN ? AND ?
        ),
        piv AS (
            SELECT
                ts_utc_ms,
                MAX(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-SPOT' THEN close END) AS spot_close,
                MIN(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-PERP' THEN low END) AS perp_low,
                MAX(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-PERP' THEN close END) AS perp_close,
                MAX(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-PERP' THEN volume END) AS perp_vol,
                MAX(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-MARK' THEN close END) AS mark_close,
                MAX(CASE WHEN sid = 'CRYPTO:BINANCE:{sym}-INDEX' THEN close END) AS index_close
            FROM bars
            GROUP BY 1
            ORDER BY 1
        ),
        {bd_cte}
        {met_cte}
        {bvol_cte}
        aligned AS (
            SELECT
                to_timestamp(p.ts_utc_ms / 1000.0) AS ts_utc,
                p.ts_utc_ms,
                p.spot_close,
                p.perp_low,
                p.perp_close,
                p.mark_close,
                p.index_close,
                ROUND(((p.perp_close - COALESCE(p.spot_close, p.index_close)) / NULLIF(COALESCE(p.spot_close, p.index_close), 0)) * 10000.0, 2) AS perp_spot_basis_bps,
                p.perp_vol,
                bd.bid_depth_02pct_usd,
                bd.ask_depth_02pct_usd,
                bd.bid_depth_1pct_usd,
                bd.ask_depth_1pct_usd,
                met.open_interest,
                met.open_interest_usd,
                met.top_trader_ls_pos_ratio,
                bv.bvol_index
            FROM piv p
            ASOF LEFT JOIN bd ON p.ts_utc_ms >= bd.ts_utc_ms
            ASOF LEFT JOIN met ON p.ts_utc_ms >= met.ts_utc_ms
            ASOF LEFT JOIN bv ON p.ts_utc_ms >= bv.ts_utc_ms
            ORDER BY p.ts_utc_ms
        )
        SELECT * FROM aligned
        """
        df = _query_to_polars(con, sql, [start_ms, end_ms])
        return _format_df_response(df, format, filename=f"{sym}_event_trace")
    finally:
        con.close()


@app.get("/v1/trace/btc")
def trace_btc_event(
    start: str = Query(..., description="回溯窗口起点 UTC，如 2025-10-10T20:50:00Z"),
    end: str = Query(..., description="回溯窗口终点 UTC，如 2025-10-10T22:00:00Z"),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    return _trace_symbol_window("BTCUSDT", start, end, format)


@app.get("/v1/trace/crash1011")
def trace_crash_20251011(
    symbol: str = Query("ETHUSDT", description="任意币安合约代码，如 BTCUSDT, ETHUSDT, SOLUSDT, DOGEUSDT"),
    start: str = Query("2025-10-10T20:50:00Z"),
    end: str = Query("2025-10-10T22:00:00Z"),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    return _trace_symbol_window(symbol, start, end, format)


@app.get("/v1/fx")
def get_fx(
    base: str = Query("USD"),
    quote: str = Query("CNY"),
    start: str = Query("2023-01-01"),
    end: str = Query("2099-12-31"),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    s = get_settings()
    fx_path = (s.clean_dir / "fx_rates" / "daily.parquet").as_posix()
    con = _new_con()
    try:
        sql = f"""
            SELECT rate_date, base_ccy, quote_ccy, rate
            FROM read_parquet('{fx_path}', hive_partitioning=false)
            WHERE base_ccy = ? AND quote_ccy = ?
              AND rate_date BETWEEN CAST(? AS DATE) AND CAST(? AS DATE)
            ORDER BY rate_date
        """
        df = _query_to_polars(con, sql, [base.upper(), quote.upper(), start[:10], end[:10]])
        return _format_df_response(df, format, filename=f"fx_{base}_{quote}")
    finally:
        con.close()


@app.get("/v1/live/radar")
def live_radar_api(
    extra: str = Query("", description="按需附加币种（逗号分隔）"),
    mode: str = Query("scan", description="scan(全市场机会扫描) 或 core(核心25币+观察池)"),
) -> dict:
    """全市场跨所实时盘口(Bid1/Ask1)、USDC/USDT折算、24h成交额、OI、充提路由与VIP净利快照。"""
    extras = [x.strip() for x in extra.split(",") if x.strip()] if extra else None
    return get_live_radar_snapshot(extra_syms=extras, mode=mode)


@app.get("/v1/live/fee-profile")
def live_fee_profile_get() -> dict:
    """读取用户自定义的各所 VIP 费率表、目标单笔金额与执行模式。"""
    from quant_hub.api.fee_profile import load_fee_profile

    return {"ok": True, "profile": load_fee_profile()}


@app.post("/v1/live/fee-profile")
def live_fee_profile_post(payload: dict = Body(...)) -> dict:
    """保存用户自定义的各所 VIP 费率表（bps，允许负数返佣）、单笔金额与执行模式。"""
    from quant_hub.api.fee_profile import save_fee_profile

    try:
        saved = save_fee_profile(payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "profile": saved}


@app.get("/v1/live/orderbook-check")
def live_orderbook_check_api(
    sym: str = Query(..., description="标的符号，如 BTC / ETH / HYPE"),
    notional: float = Query(100000.0, ge=1000.0, le=5000000.0, description="目标单笔金额(USDT)"),
    cat: str = Query("perp", description="perp | spot | basis"),
    exec_mode: str = Query("", description="可选覆盖执行模式：mt | taker | maker"),
    force: bool = Query(False, description="忽略15秒缓存强制重拉L2盘口"),
) -> dict:
    """按目标金额(默认10万U)穿透7大主力所实时L2深度簿，计算真实VWAP均价与滑点。"""
    from quant_hub.api.l2_depth import check_orderbook_depth

    return check_orderbook_depth(
        sym=sym,
        notional_u=notional,
        cat=cat,
        exec_mode=exec_mode or None,
        force=force,
    )


@app.get("/v1/live/universe")
def live_universe_search(q: str = Query("", description="按需搜索全市场750+币种"), limit: int = Query(20, ge=1, le=50)) -> dict:
    return search_universe_coins(q=q, limit=limit)


@app.get("/v1/live/watchlist")
def live_watchlist_get() -> dict:
    return {"watchlist": get_watchlist()}


@app.post("/v1/live/watchlist")
def live_watchlist_post(payload: dict = Body(...)) -> dict:
    action = str(payload.get("action") or "add")
    sym = str(payload.get("sym") or "")
    syms = payload.get("syms") if isinstance(payload.get("syms"), list) else None
    return {"watchlist": update_watchlist(action=action, sym=sym, syms=syms)}


_DOSSIER_LAKE_FIELDS = (
    "ath_price",
    "ath_date",
    "ath_drawdown_pct",
    "high_52w",
    "low_52w",
    "pos_52w_pct",
    "ret_7d_pct",
    "ret_30d_pct",
    "ret_90d_pct",
    "rv_30d_pct",
    "avg_vol_30d_u",
    "rvol_ratio",
    "listing_date",
    "total_days",
    "last_lake_date",
    "primary_1d_venue",
    "lake_1d_venues",
    "lake_1m_venues",
    "crash_1011_pre_px",
    "crash_1011_low_px",
    "crash_1011_max_dd_pct",
    "crash_1011_rebound_pct",
    "crash_l2_venues",
    "deriv_metrics_date",
    "top_ls_pos_ratio",
    "top_ls_acct_ratio",
    "global_ls_acct_ratio",
    "taker_buy_sell_ratio",
    "funding_30d_avg_pct",
    "funding_90d_cum_pct",
)
_NAS_DOSSIER_LOCK = threading.Lock()
_NAS_DOSSIER_CACHE: dict[str, dict[str, Any]] = {}
_NAS_DOSSIER_MAX_KEYS = 16


def _sanitize_dossier_missing_lake(row: dict[str, Any]) -> dict[str, Any]:
    if row.get("total_days") is None and row.get("ath_date") is None:
        out = dict(row)
        out["ath_price"] = None
        out["ath_drawdown_pct"] = None
        return out
    return row


def _merge_dossier_row_with_nas(
    local_row: dict[str, Any], nas_row: dict[str, Any] | None, *, include_sparkline: bool = False
) -> dict[str, Any]:
    if not isinstance(nas_row, dict):
        return _sanitize_dossier_missing_lake(local_row)
    out = dict(local_row)
    for field in _DOSSIER_LAKE_FIELDS:
        if field in nas_row:
            out[field] = nas_row[field]
    if include_sparkline and "sparkline_30d" in nas_row:
        out["sparkline_30d"] = nas_row["sparkline_30d"]

    fair_px = out.get("fair_price")
    ath_px = out.get("ath_price")
    if isinstance(fair_px, (int, float)) and fair_px > 0 and isinstance(ath_px, (int, float)) and ath_px > 0:
        if fair_px >= ath_px:
            out["ath_price"] = fair_px
            out["ath_drawdown_pct"] = 0.0
        else:
            out["ath_drawdown_pct"] = round((fair_px / ath_px - 1.0) * 100.0, 2)
    hi_52 = out.get("high_52w")
    lo_52 = out.get("low_52w")
    if (
        isinstance(fair_px, (int, float))
        and fair_px > 0
        and isinstance(hi_52, (int, float))
        and isinstance(lo_52, (int, float))
        and hi_52 > lo_52
    ):
        out["pos_52w_pct"] = round(max(0.0, min(100.0, (fair_px - lo_52) / (hi_52 - lo_52) * 100.0)), 1)
    vol_24 = out.get("total_vol_24h_u")
    avg_30 = out.get("avg_vol_30d_u")
    if isinstance(vol_24, (int, float)) and vol_24 > 0 and isinstance(avg_30, (int, float)) and avg_30 > 0:
        out["rvol_ratio"] = round(vol_24 / avg_30, 2)
    return _sanitize_dossier_missing_lake(out)


def _fetch_nas_dossier(syms_list: list[str], focus_sym: str) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    url, key, ttl, timeout = _nas_upstream_config()
    norm_syms = ",".join(s.upper() for s in syms_list)
    norm_focus = (focus_sym or (syms_list[0] if syms_list else "")).upper()
    cache_key = f"{norm_syms}|{norm_focus}"
    now_m = time.monotonic()

    with _NAS_DOSSIER_LOCK:
        entry = _NAS_DOSSIER_CACHE.get(cache_key)
        if entry is None:
            entry = {
                "data": None,
                "fetched_mono": 0.0,
                "synced_utc_ms": 0,
                "last_attempt_mono": 0.0,
                "last_error": "",
            }
            if len(_NAS_DOSSIER_CACHE) >= _NAS_DOSSIER_MAX_KEYS:
                oldest_k = min(_NAS_DOSSIER_CACHE, key=lambda k: _NAS_DOSSIER_CACHE[k]["last_attempt_mono"])
                _NAS_DOSSIER_CACHE.pop(oldest_k, None)
            _NAS_DOSSIER_CACHE[cache_key] = entry

        cached = entry["data"]
        fetched_m = entry["fetched_mono"]
        synced_ms = entry["synced_utc_ms"]
        last_att_m = entry["last_attempt_mono"]
        last_err = entry["last_error"]
        if cached is not None and (now_m - fetched_m) < ttl:
            return cached, {
                "mode": "live",
                "online": True,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": round(now_m - fetched_m, 1),
                "error": "",
            }
        if last_att_m > 0 and (now_m - last_att_m) < _NAS_FAIL_COOLDOWN_SEC and last_err:
            age = round(now_m - fetched_m, 1) if fetched_m > 0 else None
            if cached is not None and age is not None and age < _NAS_STALE_MAX_SEC:
                return cached, {
                    "mode": "stale",
                    "online": False,
                    "synced_at_utc_ms": synced_ms,
                    "cache_age_sec": age,
                    "error": last_err,
                }
            return None, {
                "mode": "offline",
                "online": False,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": age,
                "error": last_err,
            }

        entry["last_attempt_mono"] = now_m
        headers = {"X-API-Key": key} if key else {}
        try:
            with httpx.Client(trust_env=False, timeout=timeout) as client:
                resp = client.get(
                    f"{url}/v1/live/dossier",
                    params={"syms": norm_syms, "focus": norm_focus},
                    headers=headers,
                )
                resp.raise_for_status()
                raw = resp.json()
            if not isinstance(raw, dict) or not isinstance(raw.get("rows"), list):
                raise ValueError("InvalidDossierPayload")
            done_m = time.monotonic()
            done_ms = int(time.time() * 1000)
            entry["data"] = raw
            entry["fetched_mono"] = done_m
            entry["synced_utc_ms"] = done_ms
            entry["last_error"] = ""
            return raw, {
                "mode": "live",
                "online": True,
                "synced_at_utc_ms": done_ms,
                "cache_age_sec": 0.0,
                "error": "",
            }
        except Exception as exc:
            err_s = _safe_upstream_err(exc)
            entry["last_error"] = err_s
            age = round(time.monotonic() - fetched_m, 1) if fetched_m > 0 else None
            if cached is not None and age is not None and age < _NAS_STALE_MAX_SEC:
                return cached, {
                    "mode": "stale",
                    "online": False,
                    "synced_at_utc_ms": synced_ms,
                    "cache_age_sec": age,
                    "error": err_s,
                }
            return None, {
                "mode": "offline",
                "online": False,
                "synced_at_utc_ms": synced_ms,
                "cache_age_sec": age,
                "error": err_s,
            }


@app.get("/v1/live/dossier")
def live_coin_dossier(
    syms: str = Query("", description="观察池币种逗号分隔，为空则读取已保存观察池"),
    focus: str = Query("", description="当前选定深度透视的币种，如 BTC / ORDI / HYPE"),
) -> dict:
    sym_list = [x.strip() for x in syms.split(",") if x.strip()] if syms else None
    local_res = get_watchlist_and_dossier(syms=sym_list, focus_sym=focus)
    if os.getenv("OI_STANDALONE_BOARD") != "1":
        return local_res

    rows = local_res.get("rows") or []
    req_syms = [str(r.get("sym") or "").upper() for r in rows if r.get("sym")] or (sym_list or [])
    req_focus = (focus or str(local_res.get("focus_sym") or "")).upper()

    if (os.getenv("NAS_UPSTREAM_URL") or "").strip() and req_syms:
        nas_data, nas_meta = _fetch_nas_dossier(req_syms, req_focus)
        nas_by_sym = {
            str(r.get("sym") or "").upper(): r
            for r in ((nas_data or {}).get("rows") or [])
            if isinstance(r, dict) and r.get("sym")
        }
        merged_rows = [
            _merge_dossier_row_with_nas(r, nas_by_sym.get(str(r.get("sym") or "").upper()))
            for r in rows
        ]
        local_focus = local_res.get("focus")
        nas_focus = (nas_data or {}).get("focus") if isinstance(nas_data, dict) else None
        merged_focus = (
            _merge_dossier_row_with_nas(local_focus, nas_focus, include_sparkline=True)
            if isinstance(local_focus, dict)
            else local_focus
        )
        return {
            **local_res,
            "rows": merged_rows,
            "focus": merged_focus,
            "nas_upstream": nas_meta,
        }

    sanitized_rows = [_sanitize_dossier_missing_lake(r) for r in rows]
    local_focus = local_res.get("focus")
    sanitized_focus = _sanitize_dossier_missing_lake(local_focus) if isinstance(local_focus, dict) else local_focus
    return {**local_res, "rows": sanitized_rows, "focus": sanitized_focus}


@app.get("/v1/live/alert-config")
def live_alert_config_get() -> dict:
    from quant_hub.api.alert_engine import get_active_alerts, public_alert_config
    cfg = public_alert_config()
    if os.getenv("OI_STANDALONE_BOARD") == "1":
        cfg = {**cfg, "feishu_receive_id": ""}
    return {"config": cfg, "active_alerts": get_active_alerts()}


@app.post("/v1/live/alert-config")
def live_alert_config_post(payload: dict = Body(...)) -> dict:
    from quant_hub.api.alert_engine import save_alert_config
    from quant_hub.api.oi_monitor import invalidate_overview_cache
    try:
        res = {"config": save_alert_config(payload)}
        invalidate_overview_cache()
        return res
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@app.post("/v1/live/alert-test")
def live_alert_test_post(payload: dict = Body(default={})) -> dict:
    from quant_hub.api.alert_engine import (
        build_ephemeral_test_config,
        build_feishu_card,
        get_active_alerts,
        send_feishu_card,
    )
    try:
        cfg = build_ephemeral_test_config(payload if isinstance(payload, dict) else {})
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    cur = get_active_alerts()
    sample = cur[0] if cur else {
        "sym": "USD1",
        "tier_label": "② 新兴/生态稳定币 (USD1/USDGO/FDUSD等)",
        "kind_label": "跨所净利测试卡片",
        "level": "warn",
        "sustained_sec": 20.0,
        "headline": "跨所可吃毛差 +21.5 bps → 扣双边费净赚 +18.5 bps (通道连通性实测)",
        "path_desc": "买入 `PancakeSwap` Ask1 `0.99765` → 卖出 `Binance` Bid1 `0.99980`",
        "gross_bps": 21.5,
        "fee_bps": 2.0,
        "gas_u": 0.20,
        "net_bps": 19.5,
        "net_maker_bps": None,
        "exec_depth_u": 15000.0,
        "net_profit_exec_u": 29.05,
        "net_profit_10k_u": 19.30,
        "extra_note": "此卡片为四档净利预警系统实测消息，代表 NAS 24h 自动推送已就绪",
    }
    ok, msg = send_feishu_card(build_feishu_card(sample), cfg)
    return {"ok": ok, "message": msg, "sample": sample}


@app.get("/v1/futures/ticks")
def get_futures_ticks(
    symbol: str = Query("IM2612", description="合约代码或统一SID，如 IM2208, IM2612, FUT:CFFEX:IM2612, MAIN_IM, IDX_000852"),
    start: str | None = Query(None, description="可选起始时间（ISO 8601 或 YYYY-MM-DD）"),
    end: str | None = Query(None, description="可选结束时间（ISO 8601 或 YYYY-MM-DD）"),
    limit: int = Query(2000, ge=1, le=200_000),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    raw = symbol.strip().upper()
    if raw in ("FUT:CFFEX:IM", "IM"):
        sym = "MAIN_IM"
    elif raw.startswith("IDX:SSE:"):
        code = raw.split(":")[-1].replace(".SH", "")
        sym = f"IDX_{code}"
    else:
        if ":" in raw:
            raw = raw.split(":")[-1]
        for sfx in (".CFX", ".CFE", ".SHF", ".DCE", ".ZCE", ".INE", ".GFE"):
            if raw.endswith(sfx):
                raw = raw[: -len(sfx)]
        sym = raw

    s = get_settings()
    if sym.startswith(("MAIN_", "IDX_")):
        prod = sym.split("_", 1)[1] if sym.startswith("MAIN_") else "IM"
    else:
        m_p = re.match(r"^([A-Z]+)", sym)
        prod = m_p.group(1) if m_p else "IM"
    t_root = s.clean_dir / "futures_ticks" / f"product={prod}"
    hist_files = sorted(t_root.glob(f"{sym}.parquet"))
    live_files = sorted((t_root / f"symbol={sym}").glob("*.parquet"))
    files = hist_files + live_files
    if not files:
        raise HTTPException(404, f"No 500ms ticks stored yet for {sym}")
    con = _new_con()
    try:
        where_parts: list[str] = []
        params: list[Any] = []
        if start:
            where_parts.append("ts_utc_ms >= ?")
            params.append(_parse_ts_ms(start))
        if end:
            end_adj = end + "T23:59:59Z" if len(end.strip()) == 10 else end
            where_parts.append("ts_utc_ms <= ?")
            params.append(_parse_ts_ms(end_adj))
        where_sql = ("WHERE " + " AND ".join(where_parts)) if where_parts else ""

        # Fast path when fetching latest N ticks without start filter: query newest live file(s) first (<15ms vs 8000ms)
        if not start and not end and live_files:
            lf_sql = ", ".join(f"'{p.as_posix()}'" for p in live_files[-2:])
            df_fast = _query_to_polars(
                con,
                f"""
                SELECT * FROM (
                    SELECT * FROM read_parquet([{lf_sql}], hive_partitioning=false, union_by_name=true)
                    ORDER BY datetime_ns DESC
                    LIMIT {int(limit) * 3}
                )
                QUALIFY ROW_NUMBER() OVER (PARTITION BY datetime_ns ORDER BY source) = 1
                ORDER BY datetime_ns DESC
                LIMIT {int(limit)}
                """,
            )
            if df_fast.height >= limit or not hist_files:
                return _format_df_response(df_fast, format, filename=f"ticks_{sym}")

        f_sql = ", ".join(f"'{p.as_posix()}'" for p in files)
        order_dir = "ASC" if start else "DESC"
        cap_clause = f"ORDER BY datetime_ns DESC LIMIT {int(limit) * 3}" if not start else ""
        sql = f"""
            SELECT * FROM (
                SELECT * FROM read_parquet([{f_sql}], hive_partitioning=false, union_by_name=true)
                {where_sql}
                {cap_clause}
            )
            QUALIFY ROW_NUMBER() OVER (PARTITION BY datetime_ns ORDER BY source) = 1
            ORDER BY datetime_ns {order_dir}
            LIMIT {int(limit)}
        """
        df = _query_to_polars(con, sql, params)
        return _format_df_response(df, format, filename=f"ticks_{sym}")
    finally:
        con.close()


@app.get("/v1/live/csi1000")
@app.get("/v1/futures/quotes")
def get_csi1000_live_quotes(
    sid: str | None = Query(None, description="可选过滤单个标的，如 FUT:CFFEX:IM2612, FUT:CFFEX:IM, IDX:SSE:000852, ETF:SSE:512100"),
) -> dict:
    """中证1000全系（在市IM期货合约 + IM主连 + 000852现货指数 + 512100/159845 ETF）3秒级实时盘口快照与期现基差（升贴水/年化基差率）。"""
    s = get_settings()
    lq_file = s.buffer_dir / "csi1000_live_quotes.json"
    if not lq_file.exists():
        raise HTTPException(503, "CSI 1000 live quote feed is initializing; retry in 5 seconds")
    payload = json.loads(lq_file.read_text(encoding="utf-8"))
    if sid:
        target = sid.strip().upper()
        for sfx in (".CFX", ".CFE", ".SH", ".SZ"):
            if target.endswith(sfx):
                target = target[: -len(sfx)]
        if ":" not in target:
            target = "IDX:SSE:000852" if target == "000852" else f"FUT:CFFEX:{target}"
        q_item = (payload.get("quotes") or {}).get(target)
        if not q_item:
            raise HTTPException(404, f"No live quote found for {target}")
        return {
            "updated_at_bj": payload.get("updated_at_bj"),
            "updated_ts_ms": payload.get("updated_ts_ms"),
            "is_trading_session": payload.get("is_trading_session"),
            "spot_000852": payload.get("spot_000852"),
            "data": q_item,
        }
    return payload


@app.get("/v1/futures/contracts")
def get_futures_contracts(
    kind: Literal["contracts", "main_mapping"] = Query("contracts", description="contracts=56个合约总表, main_mapping=逐日主力合约映射表"),
    start: str = Query("2022-07-22", description="起始日期 YYYY-MM-DD（仅 main_mapping 过滤生效）"),
    end: str = Query("2099-12-31", description="结束日期 YYYY-MM-DD（仅 main_mapping 过滤生效）"),
    limit: int = Query(5000, ge=1, le=50_000),
    format: Literal["json", "csv", "parquet"] = "json",
) -> Response:
    s = get_settings()
    clean = s.clean_dir
    con = _new_con()
    try:
        if kind == "main_mapping":
            mp = clean / "futures_meta" / "im_main_mapping.parquet"
            if not mp.exists():
                raise HTTPException(404, "im_main_mapping.parquet not found")
            sql = f"""
                SELECT *
                FROM read_parquet('{mp.as_posix()}', hive_partitioning=false)
                WHERE CAST(trade_date AS VARCHAR) BETWEEN ? AND ?
                ORDER BY trade_date
                LIMIT {int(limit)}
            """
            df = _query_to_polars(con, sql, [start[:10], end[:10]])
            return _format_df_response(df, format, filename="im_main_mapping")

        cp = clean / "futures_meta" / "im_contracts.parquet"
        if not cp.exists():
            raise HTTPException(404, "im_contracts.parquet not found")
        df = _query_to_polars(con, f"SELECT * FROM read_parquet('{cp.as_posix()}', hive_partitioning=false) ORDER BY list_date, ts_code")
        if "ts_code" in df.columns:
            syms = [str(x).split(".")[0].upper() for x in df["ts_code"].to_list()]
            has_1d = [(clean / "bars_1d" / "asset=futures_cn" / "product=IM" / f"{c}.parquet").exists() for c in syms]
            has_1m = [(clean / "futures_1m_oi" / "product=IM" / f"{c}.parquet").exists() for c in syms]
            has_tk = [
                (clean / "futures_ticks" / "product=IM" / f"{c}.parquet").exists()
                or (clean / "futures_ticks" / "product=IM" / f"symbol={c}").exists()
                for c in syms
            ]
            df = df.with_columns(
                pl.Series("symbol_clean", syms),
                pl.Series("has_1d", has_1d),
                pl.Series("has_1m_oi", has_1m),
                pl.Series("has_500ms_ticks", has_tk),
            )
        return _format_df_response(df.head(limit), format, filename="im_contracts")
    finally:
        con.close()


@app.get("/v1/symbols")
def search_symbols(
    asset: Literal["all", "crypto", "eq_cn", "eq_hk", "eq_us", "futures_cn", "options_cn", "index_cn", "etf_cn"] = "all",
    q: str = Query("", description="标的代码关键字过滤，如 BTC, IM26, MO2612, 600519, 00700, AAPL"),
    limit: int = Query(100, ge=1, le=5000),
) -> dict:
    s = get_settings()
    clean = s.clean_dir
    kw = q.strip().upper()
    out: list[dict[str, Any]] = []

    def _match(text: str) -> bool:
        return (not kw) or (kw in text.upper())

    if asset in ("all", "futures_cn"):
        for p in sorted((clean / "bars_1d" / "asset=futures_cn" / "product=IM").glob("*.parquet")):
            if ".tmp." in p.name:
                continue
            sym = p.stem.upper()
            sid = f"FUT:CFFEX:{sym}"
            if _match(sid):
                out.append({
                    "asset": "futures_cn",
                    "sid": sid,
                    "has_1d": True,
                    "has_1m": (clean / "futures_1m_oi" / "product=IM" / f"{sym}.parquet").exists(),
                    "has_500ms_ticks": (clean / "futures_ticks" / "product=IM" / f"{sym}.parquet").exists()
                    or (clean / "futures_ticks" / "product=IM" / f"symbol={sym}").exists(),
                })

    if asset in ("all", "index_cn", "etf_cn"):
        if asset in ("all", "index_cn") and _match("IDX:SSE:000852"):
            out.append({"asset": "index_cn", "sid": "IDX:SSE:000852", "has_1d": True, "has_1m": True, "has_500ms_ticks": True})
        if asset in ("all", "etf_cn"):
            for etf_sid in ("ETF:SSE:512100", "ETF:SZSE:159845"):
                if _match(etf_sid):
                    out.append({"asset": "etf_cn", "sid": etf_sid, "has_1d": True, "has_1m": True})

    if asset in ("all", "crypto") and len(out) < limit:
        c1d = clean / "bars_1d" / "asset=crypto"
        if c1d.exists():
            for ex_dir in sorted(c1d.glob("exchange=*")):
                ex = ex_dir.name.split("=", 1)[-1].upper()
                for mk_dir in sorted(ex_dir.glob("market=*")):
                    mk = mk_dir.name.split("=", 1)[-1].upper()
                    for p in sorted(mk_dir.glob("*.parquet")):
                        if ".tmp." in p.name:
                            continue
                        sid = f"CRYPTO:{ex}:{p.stem.upper()}-{mk}"
                        if _match(sid):
                            out.append({"asset": "crypto", "sid": sid, "exchange": ex.lower(), "market": mk.lower()})
                            if len(out) >= limit:
                                break
                    if len(out) >= limit:
                        break
                if len(out) >= limit:
                    break

    con = _new_con()
    try:
        if asset in ("all", "options_cn") and len(out) < limit:
            opt_files = sorted((clean / "options_daily" / "product=MO").glob("*.parquet"))
            if opt_files:
                f_sql = ", ".join(f"'{p.as_posix()}'" for p in opt_files)
                rem = limit - len(out)
                w_sql = "WHERE UPPER(sid) LIKE ?" if kw else ""
                prm = [f"%{kw}%"] if kw else []
                df_o = _query_to_polars(
                    con,
                    f"SELECT DISTINCT sid FROM read_parquet([{f_sql}], hive_partitioning=false) {w_sql} ORDER BY sid LIMIT {int(rem)}",
                    prm,
                )
                for r in df_o.to_dicts():
                    out.append({"asset": "options_cn", "sid": r["sid"], "has_1d": True})

        for eq_mkt in ("eq_cn", "eq_hk", "eq_us"):
            if asset in ("all", eq_mkt) and len(out) < limit:
                m_files = [p for p in (clean / "bars_1d" / f"asset={eq_mkt}").rglob("*.parquet") if ".tmp." not in p.name]
                if m_files:
                    f_sql = ", ".join(f"'{p.as_posix()}'" for p in m_files)
                    rem = limit - len(out)
                    w_sql = "WHERE UPPER(sid) LIKE ?" if kw else ""
                    prm = [f"%{kw}%"] if kw else []
                    df_e = _query_to_polars(
                        con,
                        f"SELECT DISTINCT sid FROM read_parquet([{f_sql}], hive_partitioning=false) {w_sql} ORDER BY sid LIMIT {int(rem)}",
                        prm,
                    )
                    for r in df_e.to_dicts():
                        out.append({"asset": eq_mkt, "sid": r["sid"], "has_1d": True})
    finally:
        con.close()

    return {"count": len(out[:limit]), "data": out[:limit]}


@app.get("/radar", response_class=HTMLResponse, include_in_schema=False)
def live_radar_page() -> HTMLResponse:
    html_path = Path(__file__).with_name("radar_board.html")
    return HTMLResponse(
        content=html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store, must-revalidate"},
    )


# ---------------------------------------------------------------------------
# Altcoin / Squeeze Multi-Exchange OI Anomaly Monitor (/oi-monitor & /v1/oi/*)
# ---------------------------------------------------------------------------

@app.get("/oi-monitor", response_class=HTMLResponse, include_in_schema=False)
def oi_monitor_page() -> HTMLResponse:
    html_path = Path(__file__).with_name("oi_monitor_board.html")
    return HTMLResponse(
        content=html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store, must-revalidate"},
    )


@app.get("/v1/oi/static/lightweight-charts.js", include_in_schema=False)
def oi_lightweight_charts_js() -> Response:
    js_path = Path(__file__).with_name("assets") / "lightweight-charts.standalone.production.js"
    if not js_path.exists():
        raise HTTPException(404, "lightweight-charts bundle missing")
    return Response(
        content=js_path.read_bytes(),
        media_type="application/javascript; charset=utf-8",
        headers={"Cache-Control": "public, max-age=86400"},
    )


@app.get("/v1/oi/klines")
def oi_klines_api(
    sym: str = Query(..., description="目标币种，如 EVAA"),
    interval: Literal["1m", "5m", "15m", "1h", "4h", "1d"] = Query("15m"),
    venue: str = Query("auto", description="交易所或 auto 自动主力所"),
    limit: int = Query(1000, ge=30, le=1500),
    before: int | None = Query(None, ge=1, description="向前翻页：拉取不晚于该Unix秒时间戳的历史K线"),
    oi_scope: Literal["venue", "all"] = Query("venue", description="OI副图口径：venue=当前所单所OI，all=多所有历史所一致口径聚合OI"),
) -> dict:
    """交易所/CoinGlass 风格合约分K与日K OHLCV K线数据及同步持仓量副图序列（支持全量深度、多所聚合与向前无限翻页）。"""
    from quant_hub.api.oi_monitor import get_coin_klines
    try:
        return get_coin_klines(sym=sym, interval=interval, venue=venue, limit=limit, before=before, oi_scope=oi_scope)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@app.get("/v1/oi/overview")
def oi_overview_api(
    mode: Literal["anomaly", "ratio50", "ratio80", "highfreq", "oi_drop", "dw_blocked", "volatile", "all"] = Query("anomaly"),
    q: str = Query("", description="按币种关键字过滤，如 EVAA、币安人生"),
    min_oi: float = Query(1_000_000.0, ge=0.0, description="最低全网合约 OI 金额 (USD)"),
    limit: int = Query(250, ge=1, le=800),
    offset: int = Query(0, ge=0, description="分页偏移量"),
    sort_by: Literal[
        "anomaly_score", "sym", "fair_price", "oi_to_circ_pct", "total_oi_usd",
        "market_cap_usd", "max_basis_bps", "max_funding_pct", "oi_chg_1h_pct"
    ] = Query("anomaly_score", description="全市场服务端排序字段"),
    sort_dir: Literal["asc", "desc"] = Query("desc", description="排序方向 asc/desc"),
) -> dict:
    """全市场合约单边 OI / 流通量占比、分交易所 OI 分布、统一价差与异动总览母表（支持服务端全量排序与分页）。"""
    from quant_hub.api.oi_monitor import get_oi_overview
    return get_oi_overview(
        filter_mode=mode, q=q, min_oi_usd=min_oi, limit=limit,
        offset=offset, sort_by=sort_by, sort_dir=sort_dir,
    )


@app.get("/v1/oi/dw-status")
def oi_dw_status_api(
    sym: str = Query(..., description="目标币种，如 EVAA"),
    force: bool = Query(False, description="是否跳过45s缓存强制刷新"),
) -> dict:
    """币安、Gate、Bitget、MEXC 和 KuCoin 公布的分链充提状态与首次观测暂停时间。"""
    from quant_hub.api.oi_monitor import get_coin_dw_status
    try:
        return get_coin_dw_status(sym=sym, force=force)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/v1/oi/detail")
def oi_detail_api(
    sym: str = Query(..., description="目标币种，如 EVAA"),
    hours: int = Query(24, ge=1, le=720),
    granularity: Literal["auto", "1m", "5m", "15m", "1h", "4h"] = Query("auto"),
) -> dict:
    """单币种分/时实时持仓曲线、各所合约与现货报价、溢价/费率、充提状态与分链流通核对。"""
    from quant_hub.api.oi_monitor import get_oi_coin_detail
    try:
        return get_oi_coin_detail(sym=sym, hours=hours, granularity=granularity)
    except LookupError as exc:
        raise HTTPException(404, str(exc)) from exc


@app.get("/v1/oi/history")
def oi_history_api(
    sym: str = Query(..., description="目标币种，如 EVAA、币安人生"),
    hours: int = Query(24, ge=1, le=720),
    granularity: Literal["auto", "1m", "5m", "15m", "1h", "4h"] = Query("auto"),
) -> dict:
    """查询长期存储的多交易所单边 OI / 隐含价格 / 溢价 / 资金费率历史序列 (NAS Parquet)。"""
    from quant_hub.api.live_radar import get_full_live_state, is_valid_sym, normalize_sym, resolve_canonical_sym
    from quant_hub.collectors.oi_anomaly_collector import query_coin_oi_history
    raw_sym = normalize_sym(sym)
    if not raw_sym or not is_valid_sym(raw_sym):
        raise HTTPException(404, f"Unknown perpetual symbol: {sym}")
    sym_u = resolve_canonical_sym(raw_sym) or raw_sym
    st = get_full_live_state(touch_viewer=False)
    all_perp = st.get("perp") or {}
    if all_perp and sym_u not in all_perp:
        raise HTTPException(404, f"Unknown perpetual symbol: {sym_u}")
    return query_coin_oi_history(sym=sym_u, hours=hours, granularity=granularity)


@app.get("/v1/oi/auth-check")
def oi_auth_check() -> dict:
    """Operator key verification endpoint (requires X-API-Key when accessed externally)."""
    return {"ok": True, "operator": True}


@app.get("/v1/oi/highfreq")
def oi_highfreq_get() -> dict:
    from quant_hub.collectors.oi_anomaly_collector import get_high_freq_syms
    return {"high_freq_syms": get_high_freq_syms()}


@app.post("/v1/oi/highfreq")
def oi_highfreq_post(payload: dict = Body(...)) -> dict:
    from quant_hub.api.live_radar import is_valid_sym, normalize_sym
    from quant_hub.collectors.oi_anomaly_collector import update_high_freq_syms
    action = str(payload.get("action") or "toggle").strip().lower()
    if action not in ("add", "remove", "toggle", "set"):
        raise HTTPException(400, "action must be one of add, remove, toggle, set")
    sym = normalize_sym(str(payload.get("sym") or ""))
    if payload.get("sym") and not is_valid_sym(sym):
        raise HTTPException(400, "invalid sym format")
    syms = payload.get("syms") if isinstance(payload.get("syms"), list) else None
    if syms is not None:
        if len(syms) > 40:
            raise HTTPException(400, "syms exceeds max length 40")
        for item in syms:
            s_i = normalize_sym(str(item or ""))
            if not is_valid_sym(s_i):
                raise HTTPException(400, f"invalid symbol in syms: {str(item)[:24]}")
    from quant_hub.api.oi_monitor import invalidate_overview_cache
    try:
        res_hf = update_high_freq_syms(action=action, sym=sym, syms=syms)
        invalidate_overview_cache()
        return {"high_freq_syms": res_hf}
    except RuntimeError as exc:
        raise HTTPException(500, str(exc)) from exc


@app.get("/v1/oi/supply-override")
def oi_supply_override_get() -> dict:
    from quant_hub.api.oi_monitor import get_supply_overrides
    return {"overrides": get_supply_overrides()}


@app.post("/v1/oi/supply-override")
def oi_supply_override_post(payload: dict = Body(...)) -> dict:
    from quant_hub.api.live_radar import is_valid_sym, normalize_sym
    from quant_hub.api.oi_monitor import save_supply_override
    sym = normalize_sym(str(payload.get("sym") or ""))
    if not sym or not is_valid_sym(sym):
        raise HTTPException(400, "valid sym is required")
    raw_note = payload.get("note") if "note" in payload else None
    try:
        return {
            "sym": sym,
            "override": save_supply_override(
                sym=sym,
                custom_circ_supply=payload.get("custom_circ_supply"),
                excluded_chains=payload.get("excluded_chains"),
                prefer_source=payload.get("prefer_source"),
                adopted_circ_supply=payload.get("adopted_circ_supply"),
                note=None if raw_note is None else str(raw_note),
                reset=bool(payload.get("reset", False)),
            ),
        }
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@app.get("/v1/oi/dw-note")
def oi_dw_note_get(sym: str = Query("", description="目标币种，如 EVAA")) -> dict:
    from quant_hub.api.oi_monitor import get_dw_notes
    return {"notes": get_dw_notes(sym or None)}


@app.post("/v1/oi/dw-note")
def oi_dw_note_post(payload: dict = Body(...)) -> dict:
    from quant_hub.api.live_radar import is_valid_sym, normalize_sym
    from quant_hub.api.oi_monitor import save_dw_note
    sym = normalize_sym(str(payload.get("sym") or ""))
    venue = str(payload.get("venue") or "").strip().lower()
    if not sym or not is_valid_sym(sym) or not venue or not re.fullmatch(r"[a-z0-9_]{1,24}", venue):
        raise HTTPException(400, "valid sym and venue are required")
    return {
        "sym": sym,
        "venue": venue,
        "notes": save_dw_note(sym=sym, venue=venue, note=str(payload.get("note") or "")),
    }


_BACKFILL_NOW_LOCK = threading.Lock()
_BACKFILL_NOW_LAST_TS = 0.0


@app.post("/v1/oi/backfill-now")
def oi_backfill_now_post(
    payload: dict = Body(default={}),
    sym_q: str | None = Query(default=None, alias="sym"),
) -> dict:
    global _BACKFILL_NOW_LAST_TS
    from quant_hub.collectors.oi_anomaly_collector import (
        backfill_single_coin_8h_5m,
        capture_live_1m_once,
        capture_live_5m_once,
        run_4h_backfill_cycle,
    )
    from quant_hub.api.live_radar import get_full_live_state, is_valid_sym, normalize_sym
    raw_sym_in = str((payload or {}).get("sym") or sym_q or "").strip()
    sym = normalize_sym(raw_sym_in)
    if raw_sym_in:
        if not is_valid_sym(sym):
            raise HTTPException(400, "invalid sym format")
        live_perps = (get_full_live_state(touch_viewer=False).get("perp") or {})
        if live_perps and sym not in live_perps:
            raise HTTPException(404, f"unknown perp symbol: {sym}")
    now_m = time.monotonic()
    with _BACKFILL_NOW_LOCK:
        elapsed = now_m - _BACKFILL_NOW_LAST_TS
        if _BACKFILL_NOW_LAST_TS > 0 and elapsed < 60.0:
            raise HTTPException(429, f"补抓冷却中，请 {max(1, int(60.0 - elapsed))} 秒后再试")
        _BACKFILL_NOW_LAST_TS = now_m
    if sym:
        n_hist = backfill_single_coin_8h_5m(sym, force=False)
        n1 = capture_live_1m_once()
        return {"ok": True, "mode": "single_coin", "sym": sym, "hist_rows": n_hist, "live_1m_rows": n1}
    threading.Thread(target=run_4h_backfill_cycle, kwargs={"max_coins": 160}, daemon=True, name="oi-manual-4h-backfill").start()
    n5 = capture_live_5m_once()
    return {"ok": True, "mode": "full_market_async", "immediate_5m_rows": n5}


@app.get("/v1/oi/storage-status")
def oi_storage_status_api() -> dict:
    from quant_hub.collectors.oi_anomaly_collector import get_storage_status
    return get_storage_status()


@app.post("/v1/oi/alert-test")
def oi_alert_test_post(payload: dict = Body(default={})) -> dict:
    from quant_hub.api.alert_engine import (
        build_ephemeral_test_config,
        build_oi_feishu_card,
        get_active_oi_alerts,
        send_feishu_card,
    )
    try:
        cfg = build_ephemeral_test_config(payload if isinstance(payload, dict) else {})
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    cur = get_active_oi_alerts()
    sample = cur[0] if cur else {
        "sym": "EVAA",
        "price": 3.16,
        "chg_24h_pct": -66.3,
        "oi_usd": 68_400_000.0,
        "oi_coin_fmt": "21.6M EVAA",
        "circ_fmt": "17.85M EVAA",
        "oi_ratio_pct": 121.0,
        "venue_breakdown_txt": "Binance $28.5M (42%) / KuCoin $12.2M (18%) / Bitget $8.1M (12%)",
        "max_basis_bps": 1850.0,
        "min_funding_pct": -0.65,
        "max_funding_pct": 0.05,
        "oi_chg_1h_pct": -18.4,
        "kind_label": "妖币控盘测试卡片",
        "level": "critical",
        "headline": "全网合约持仓达流通量 121.0%（通道连通性实测）",
        "extra_note": "此卡片为妖币 OI 异常预警实测消息，共用现有飞书推送通道",
    }
    ok, msg = send_feishu_card(build_oi_feishu_card(sample), cfg)
    return {"ok": ok, "message": msg, "sample": sample}
