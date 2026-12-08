"""Tier-1 2025-10-11 Crash Forensics Uncapped Full-Market L2 Orderbooks (Bybit + OKX + Gate.io).

Zero artificial coin limits ("有什么下什么"):
1. Stage L1 (`l1_bybit_ob200_36h`):
   All Bybit Linear Perp + Spot USDT pairs (~1,200+ pairs: union of Oct-2025 universe & live Bybit catalog)
   200-level millisecond L2 orderbooks (`ob200.data.zip`) direct from `quote-saver.bycsi.com`.
2. Stage L2 (`l2_okx_400lv_36h`):
   All OKX USDT SWAP + Spot pairs (~900+ pairs: union of Oct-2025 universe & live OKX catalog)
   400-level millisecond L2 orderbooks (`L2orderbook-400lv-*.tar.gz`) via `quant-proxy`.
3. Stage L3 (`l3_gate_l2_all_36h`):
   All Gate.io USDT Futures + Spot pairs (~1,200+ pairs, resuming seamlessly past the initial 160 pairs)
   37-hour (`2025101009..2025101121`) full L2 snapshot + tick-by-tick delta `.csv.gz` archives.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from quant_hub.config import get_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [crash_l2_sup] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("crash_l2_sup")

BYBIT_CDN = "https://quote-saver.bycsi.com/orderbook"
OKX_CDN = "https://static.okx.com/cdn/okx/match/orderbook/L2/400lv/daily"
GATE_BASE = "https://download.gatedata.org"
MANIFEST_PATH = Path(__file__).with_name("crypto_universe_manifest.json")
CRASH_DATES = ("2025-10-10", "2025-10-11")


def _hourly_tags_37h() -> list[str]:
    cur = datetime(2025, 10, 10, 9, 0, tzinfo=timezone.utc)
    end = datetime(2025, 10, 11, 21, 0, tzinfo=timezone.utc)
    out = []
    while cur <= end:
        out.append(cur.strftime("%Y%m%d%H"))
        cur += timedelta(hours=1)
    return out


class L2SupTracker:
    def __init__(self, status_file: Path, scope_meta: dict[str, Any]) -> None:
        self.status_file = status_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "initializing",
            "scope": scope_meta,
            "stages": {},
        }
        self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "", extra_status: str | None = None) -> None:
        with self._lock:
            now = datetime.now(timezone.utc).isoformat()
            self.state["updated_at_utc"] = now
            self.state["current_stage"] = stage
            st_obj: dict[str, Any] = {
                "done": done,
                "total": total,
                "pct": round((done / total * 100.0), 1) if total > 0 else 100.0,
                "detail": detail,
                "updated_at_utc": now,
            }
            if extra_status:
                st_obj["note_status"] = extra_status
            self.state["stages"][stage] = st_obj
            self._flush()

    def finish(self, final_status: str = "completed") -> None:
        with self._lock:
            self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
            self.state["status"] = final_status
            self.state["current_stage"] = "done"
            self._flush()

    def _flush(self) -> None:
        self.status_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.status_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2))
        os.replace(tmp, self.status_file)


def _stream_download(client: httpx.Client, url: str, dst: Path, retries: int = 3) -> bool:
    if dst.exists() and dst.stat().st_size > 0:
        return True
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        for attempt in range(retries):
            try:
                with client.stream("GET", url) as resp:
                    if resp.status_code == 404:
                        return False
                    resp.raise_for_status()
                    with open(tmp, "wb") as fp:
                        for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                            fp.write(chunk)
                os.replace(tmp, dst)
                return True
            except Exception as exc:
                if attempt + 1 >= retries:
                    logger.warning("Download failed %s: %s", url, exc)
                    return False
                time.sleep(1.5 * (attempt + 1))
        return False
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


def _all_oct2025_bases(manifest: dict[str, Any]) -> list[str]:
    out: list[str] = []
    seen = set()
    for section in ("binance_um_perp", "binance_spot_usdt"):
        for x in manifest.get(section, []):
            if "2025-10" not in (x.get("months") or []):
                continue
            b = x["base"]
            if b in ("USDC", "FDUSD", "USDT") or b in seen:
                continue
            seen.add(b)
            out.append(b)
    return out


def _discover_bybit_symbols(proxy_url: str | None, fallback_bases: list[str]) -> tuple[list[str], list[str]]:
    kw: dict[str, Any] = {"timeout": 15.0, "follow_redirects": True}
    if proxy_url:
        kw["proxy"] = proxy_url
    lin_set, sp_set = set(), set()
    try:
        with httpx.Client(**kw) as c:
            for cat, target_set in (("linear", lin_set), ("spot", sp_set)):
                cursor = ""
                for _ in range(5):
                    u = f"https://api.bybit.com/v5/market/instruments-info?category={cat}&limit=1000"
                    if cursor:
                        u += f"&cursor={cursor}"
                    r = c.get(u).json()
                    for item in r.get("result", {}).get("list", []):
                        sym = str(item.get("symbol") or "")
                        if sym.endswith("USDT"):
                            target_set.add(sym)
                    cursor = r.get("result", {}).get("nextPageCursor") or ""
                    if not cursor:
                        break
    except Exception as exc:
        logger.warning("Bybit live catalog fallback: %s", exc)

    # Preserve priority order from fallback_bases first, then append Bybit-exclusive symbols (e.g. MNTUSDT!)
    lin_ordered: list[str] = []
    sp_ordered: list[str] = []
    seen_l, seen_s = set(), set()
    for b in fallback_bases:
        for cand in (f"1000{b}USDT", f"{b}USDT"):
            if (not lin_set or cand in lin_set or cand == f"{b}USDT") and cand not in seen_l:
                if not lin_set or cand in lin_set:
                    lin_ordered.append(cand)
                    seen_l.add(cand)
                    break
        if not lin_set:
            s_cand = f"{b}USDT"
            if s_cand not in seen_l:
                lin_ordered.append(s_cand)
                seen_l.add(s_cand)

        sc = f"{b}USDT"
        if (not sp_set or sc in sp_set) and sc not in seen_s:
            sp_ordered.append(sc)
            seen_s.add(sc)

    # Also include any delisted Oct-2025 base not in current live list + live Bybit-only coins
    for b in fallback_bases:
        lc = f"{b}USDT"
        if lc not in seen_l and f"1000{b}USDT" not in seen_l:
            lin_ordered.append(lc)
            seen_l.add(lc)
    for sym in sorted(lin_set):
        if sym not in seen_l:
            lin_ordered.append(sym)
            seen_l.add(sym)
    for sym in sorted(sp_set):
        if sym not in seen_s:
            sp_ordered.append(sym)
            seen_s.add(sym)
    return lin_ordered, sp_ordered


def _discover_okx_insts(proxy_url: str | None, fallback_bases: list[str]) -> tuple[list[str], list[str]]:
    kw: dict[str, Any] = {"timeout": 15.0, "follow_redirects": True}
    if proxy_url:
        kw["proxy"] = proxy_url
    sw_set, sp_set = set(), set()
    try:
        with httpx.Client(**kw) as c:
            r_sw = c.get("https://www.okx.com/api/v5/public/instruments?instType=SWAP").json()
            for it in r_sw.get("data", []):
                iid = str(it.get("instId") or "")
                if iid.endswith("-USDT-SWAP"):
                    sw_set.add(iid)
            r_sp = c.get("https://www.okx.com/api/v5/public/instruments?instType=SPOT").json()
            for it in r_sp.get("data", []):
                iid = str(it.get("instId") or "")
                if iid.endswith("-USDT"):
                    sp_set.add(iid)
    except Exception as exc:
        logger.warning("OKX live catalog fallback: %s", exc)

    sw_ordered, sp_ordered = [], []
    seen_sw, seen_sp = set(), set()
    for b in fallback_bases:
        sw_id = f"{b}-USDT-SWAP"
        sp_id = f"{b}-USDT"
        if (not sw_set or sw_id in sw_set) and sw_id not in seen_sw:
            sw_ordered.append(sw_id)
            seen_sw.add(sw_id)
        if (not sp_set or sp_id in sp_set) and sp_id not in seen_sp:
            sp_ordered.append(sp_id)
            seen_sp.add(sp_id)
    for iid in sorted(sw_set):
        if iid not in seen_sw:
            sw_ordered.append(iid)
            seen_sw.add(iid)
    for iid in sorted(sp_set):
        if iid not in seen_sp:
            sp_ordered.append(iid)
            seen_sp.add(iid)
    return sw_ordered, sp_ordered


def fetch_bybit_symbol_ob200(client: httpx.Client, mkt: str, sym: str, event_root: Path) -> int:
    saved = 0
    # Probe 2025-10-10 first; if 404 (not listed yet in Oct 2025), skip 2025-10-11 immediately!
    for idx, ds in enumerate(CRASH_DATES):
        dst = event_root / "bybit_l2_ob200" / mkt / sym / f"{ds}_{sym}_ob200.data.zip"
        url = f"{BYBIT_CDN}/{mkt}/{sym}/{ds}_{sym}_ob200.data.zip"
        ok = _stream_download(client, url, dst, retries=2 if idx == 0 else 3)
        if ok:
            saved += 1
        elif idx == 0:
            break
    return saved


def fetch_okx_inst_400lv(client: httpx.Client, mkt: str, inst: str, event_root: Path) -> int:
    saved = 0
    for idx, ds in enumerate(CRASH_DATES):
        ds_compact = ds.replace("-", "")
        fname = f"{inst}-L2orderbook-400lv-{ds}.tar.gz"
        dst = event_root / "okx_l2_400lv" / mkt / inst / fname
        url = f"{OKX_CDN}/{ds_compact}/{fname}"
        ok = _stream_download(client, url, dst, retries=2 if idx == 0 else 3)
        if ok:
            saved += 1
        elif idx == 0:
            break
    return saved


def fetch_gate_l2_symbol_37h(client: httpx.Client, gate_mkt: str, base: str, hours: list[str], event_root: Path) -> int:
    gate_sym = f"{base}_USDT"
    out_dir = event_root / "gate_l2_orderbooks" / gate_mkt / gate_sym
    # Fast skip if all 37 files already exist
    if out_dir.exists() and len(list(out_dir.glob("*.csv.gz"))) >= len(hours):
        return 0

    climax_file = out_dir / f"{gate_sym}-2025101021.csv.gz"
    if not climax_file.exists():
        ok = _stream_download(
            client,
            f"{GATE_BASE}/{gate_mkt}/orderbooks/202510/{gate_sym}-2025101021.csv.gz",
            climax_file,
            retries=2,
        )
        if not ok:
            return 0

    saved = 1
    with ThreadPoolExecutor(max_workers=4) as sub:
        def _dl_hr(hr: str) -> int:
            dst = out_dir / f"{gate_sym}-{hr}.csv.gz"
            if dst.exists() and dst.stat().st_size > 0:
                return 0
            u = f"{GATE_BASE}/{gate_mkt}/orderbooks/202510/{gate_sym}-{hr}.csv.gz"
            return 1 if _stream_download(client, u, dst, retries=3) else 0

        for got in sub.map(_dl_hr, hours):
            saved += got
    return saved


def run_crash_l2_supplement() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    event_root = settings.cold_root / "events" / "crash_20251011_36h"
    event_root.mkdir(parents=True, exist_ok=True)

    # Clean up any orphan .tmp.* partial downloads from earlier restarts
    for sub in ("bybit_l2_ob200", "okx_l2_400lv", "gate_l2_orderbooks"):
        sdir = event_root / sub
        if sdir.exists():
            for tf in sdir.rglob("*.tmp.*"):
                tf.unlink(missing_ok=True)

    manifest = json.loads(MANIFEST_PATH.read_text())
    all_bases = _all_oct2025_bases(manifest)
    proxy_url = settings.crypto_proxy_url.strip() if settings.crypto_proxy_url else None

    byb_lin, byb_sp = _discover_bybit_symbols(proxy_url, all_bases)
    bybit_tasks = [("linear", s) for s in byb_lin] + [("spot", s) for s in byb_sp]

    okx_sw, okx_sp = _discover_okx_insts(proxy_url, all_bases)
    okx_tasks = [("swap", s) for s in okx_sw] + [("spot", s) for s in okx_sp]

    gate_tasks = [(gm, b) for b in all_bases for gm in ("futures_usdt", "spot")]

    tracker = L2SupTracker(
        settings.meta_dir / "tier1_crash_l2_status.json",
        scope_meta={
            "bybit_pairs": len(bybit_tasks),
            "okx_pairs": len(okx_tasks),
            "gate_pairs": len(gate_tasks),
        },
    )
    logger.info(
        "Uncapped L2 universe ready -> Bybit=%d pairs, OKX=%d pairs, Gate=%d pairs",
        len(bybit_tasks),
        len(okx_tasks),
        len(gate_tasks),
    )

    # Stage L1: ALL Bybit Linear + Spot 200-level L2 Orderbooks (direct, zero proxy!)
    limits = httpx.Limits(max_connections=24, max_keepalive_connections=20)
    with httpx.Client(timeout=180.0, follow_redirects=True, limits=limits, trust_env=False) as bybit_client:
        done_l1 = 0
        with ThreadPoolExecutor(max_workers=5) as pool:
            pending = {}
            it = iter(bybit_tasks)
            for _ in range(5):
                nxt = next(it, None)
                if nxt is not None:
                    m, sym = nxt
                    f = pool.submit(fetch_bybit_symbol_ob200, bybit_client, m, sym, event_root)
                    pending[f] = f"Bybit {m} {sym}"

            while pending:
                done_f = next(as_completed(pending))
                label = pending.pop(done_f)
                try:
                    done_f.result()
                except Exception as exc:
                    logger.error("Bybit L2 error %s: %s", label, exc)
                done_l1 += 1
                if done_l1 % 5 == 0 or done_l1 == len(bybit_tasks):
                    tracker.update("l1_bybit_ob200_36h", done_l1, len(bybit_tasks), label)

                nxt = next(it, None)
                if nxt is not None:
                    m, sym = nxt
                    f = pool.submit(fetch_bybit_symbol_ob200, bybit_client, m, sym, event_root)
                    pending[f] = f"Bybit {m} {sym}"

    # Stage L2: ALL OKX SWAP + Spot 400-level L2 Orderbooks (via quant-proxy)
    okx_kw: dict[str, Any] = {"timeout": 240.0, "follow_redirects": True, "limits": limits}
    if proxy_url:
        okx_kw["proxy"] = proxy_url
    with httpx.Client(**okx_kw) as okx_client:
        done_l2 = 0
        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = {}
            it = iter(okx_tasks)
            for _ in range(4):
                nxt = next(it, None)
                if nxt is not None:
                    m, inst = nxt
                    f = pool.submit(fetch_okx_inst_400lv, okx_client, m, inst, event_root)
                    pending[f] = f"OKX {m} {inst}"

            while pending:
                done_f = next(as_completed(pending))
                label = pending.pop(done_f)
                try:
                    done_f.result()
                except Exception as exc:
                    logger.error("OKX L2 error %s: %s", label, exc)
                done_l2 += 1
                if done_l2 % 3 == 0 or done_l2 == len(okx_tasks):
                    tracker.update("l2_okx_400lv_36h", done_l2, len(okx_tasks), label)

                nxt = next(it, None)
                if nxt is not None:
                    m, inst = nxt
                    f = pool.submit(fetch_okx_inst_400lv, okx_client, m, inst, event_root)
                    pending[f] = f"OKX {m} {inst}"

    # Stage L3: ALL Gate.io Futures + Spot 37-hour L2 Orderbooks (direct, zero proxy!)
    hours_37 = _hourly_tags_37h()
    with httpx.Client(timeout=120.0, follow_redirects=True, limits=limits, trust_env=False) as gate_client:
        done_l3 = 0
        for gm, base in gate_tasks:
            try:
                fetch_gate_l2_symbol_37h(gate_client, gm, base, hours_37, event_root)
            except Exception as exc:
                logger.error("Gate L2 error %s %s: %s", gm, base, exc)
            done_l3 += 1
            if done_l3 % 5 == 0 or done_l3 == len(gate_tasks):
                tracker.update("l3_gate_l2_all_36h", done_l3, len(gate_tasks), f"Gate {gm} {base}_USDT")

    tracker.finish()
    logger.info("UNCAPPED BYBIT + OKX + GATE 2025-10-11 FULL-MARKET L2 COMPLETED!")


if __name__ == "__main__":
    run_crash_l2_supplement()
