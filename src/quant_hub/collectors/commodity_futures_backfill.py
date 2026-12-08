"""Dedicated Domestic Commodity & Financial Futures Historical 1d + 1m(OI) Backfill Engine.

Runs immediately in parallel (polite 1-worker pacing, zero conflict with A-share 1m backfill):
  - Covers all remaining 99 domestic futures products across SHFE, DCE, CZCE, INE, GFEX, CFFEX (IM already 100%).
  - Phase F1 (`f1_all_99_1d_and_meta`): pulls ALL historical contracts `1d` + `futures_daily_ext` (settle/oi)
    + `futures_meta/{PROD}_contracts.parquet` + `futures_meta/{PROD}_main_mapping.parquet` + main continuous `1d`.
    All 99 products become 1d-queryable first before 1m starts!
  - Phase F2 (`f2_all_99_1m_oi`): pulls all 2016~2026 contracts `1m` (with per-minute `oi`) into
    `futures_1m_oi/product={PROD}/{SYM}.parquet` + builds main continuous `1m` (`{PROD}.parquet`).
  - Prioritizes liquid mainstream commodities (RB, HC, I, J, JM, CU, AL, ZN, AU, AG, SC, MA, TA, FG, SA, M, Y, P, LC, SI, IF, IH, IC, T, TL...).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import threading
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from quant_hub.collectors.crypto_kline_universe import _atomic_write_table, _dedup_sort_table
from quant_hub.collectors.csi1000_backfill import FUT_DAILY_EXT_SCHEMA, _rows_to_1m_fut_ext_table
from quant_hub.collectors.phase1_and_queue_runner import _f, _ts_call
from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [futures_all] %(message)s", force=True)
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("futures_all")

CN_TZ = ZoneInfo("Asia/Shanghai")

PRIORITY_PRODUCTS = [
    # Black & ferrous
    "RB", "HC", "I", "J", "JM", "SF", "SM", "SS",
    # Non-ferrous & precious
    "CU", "AL", "ZN", "NI", "SN", "PB", "AO", "AU", "AG",
    # Energy & chemicals
    "SC", "FU", "LU", "BU", "PG", "MA", "TA", "EG", "EB", "PP", "L", "V", "FG", "SA", "SH", "PX", "UR", "RU", "NR", "BR", "SP",
    # New energy / shipping
    "LC", "SI", "PS", "EC",
    # Agri & softs
    "M", "Y", "P", "OI", "RM", "C", "CS", "A", "B", "JD", "LH", "SR", "CF", "AP", "CJ", "PK",
    # Remaining financial futures
    "IF", "IH", "IC", "T", "TF", "TS", "TL",
]
PRIO_RANK = {p: i for i, p in enumerate(PRIORITY_PRODUCTS)}


class FuturesTracker:
    def __init__(self, status_file: Path, p1_queue_file: Path) -> None:
        self.status_file = status_file
        self.p1_queue_file = p1_queue_file
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        existing = {}
        if status_file.exists():
            try:
                existing = json.loads(status_file.read_text(encoding="utf-8"))
            except Exception:
                existing = {}
        self.state: dict[str, Any] = {
            "started_at_utc": existing.get("started_at_utc", now),
            "updated_at_utc": now,
            "status": "running",
            "current_stage": existing.get("current_stage", "f1_all_99_1d_and_meta"),
            "stages": existing.get("stages", {}),
        }
        self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "") -> None:
        with self._lock:
            now = datetime.now(timezone.utc).isoformat()
            self.state["updated_at_utc"] = now
            self.state["current_stage"] = stage
            self.state["stages"][stage] = {
                "done": done,
                "total": total,
                "pct": round(done / total * 100.0, 1) if total > 0 else 100.0,
                "detail": detail,
                "updated_at_utc": now,
            }
            self._flush()
            self._mirror_to_p1(stage, done, total, detail, now)

    def finish(self) -> None:
        with self._lock:
            self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
            self.state["status"] = "completed"
            self.state["current_stage"] = "done"
            self._flush()

    def _flush(self) -> None:
        self.status_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.status_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.status_file)

    def _mirror_to_p1(self, stage: str, done: int, total: int, detail: str, now: str) -> None:
        if not self.p1_queue_file.exists():
            return
        try:
            q = json.loads(self.p1_queue_file.read_text(encoding="utf-8"))
            q.setdefault("stages", {})["p5_futures_all_1d_1m"] = {
                "done": done,
                "total": total,
                "pct": round(done / total * 100.0, 1) if total > 0 else 100.0,
                "detail": f"[{stage}] {detail}",
                "updated_at_utc": now,
            }
            tmp = self.p1_queue_file.with_suffix(".p5tmp")
            tmp.write_text(json.dumps(q, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self.p1_queue_file)
        except Exception:
            pass


def _build_main_mapping_and_continuous_1d(clean: Path, ex: str, prod: str, ext_tbl: pa.Table) -> None:
    """Compute daily dominant contract (highest OI, tiebreak volume) + save main_mapping & continuous 1d."""
    rows = ext_tbl.to_pylist()
    by_day: dict[date, list[dict[str, Any]]] = {}
    for r in rows:
        sym = str(r["sid"]).split(":")[-1]
        if sym == prod or sym.endswith(("L", "L1", "L2", "L3")):
            continue
        by_day.setdefault(r["trade_date"], []).append(r)

    map_rows = []
    cont_rows = []
    for td in sorted(by_day.keys()):
        best = max(by_day[td], key=lambda x: (x["oi"], x["volume"]))
        map_rows.append({
            "trade_date": td,
            "product": prod,
            "exchange": ex,
            "main_sid": best["sid"],
            "main_ts_code": best["ts_code"],
            "oi": best["oi"],
            "volume": best["volume"],
        })
        cont_rows.append({
            "trade_date": td,
            "sid": f"FUT:{ex}:{prod}",
            "open": best["open"],
            "high": best["high"],
            "low": best["low"],
            "close": best["close"],
            "volume": best["volume"],
            "turnover": best["turnover"],
            "currency": "CNY",
            "adj_method": "bfq",
            "source": "miana:fut_daily_main",
        })
    if map_rows:
        _atomic_write_table(pa.Table.from_pylist(map_rows), clean / "futures_meta" / f"{prod.lower()}_main_mapping.parquet")
    if cont_rows:
        _atomic_write_table(
            pa.Table.from_pylist(cont_rows, schema=BARS_1D_SCHEMA),
            clean / "bars_1d" / "asset=futures_cn" / f"product={prod}" / f"{prod}.parquet",
        )


def run_futures_backfill(only_1d: bool = False, products_filter: set[str] | None = None) -> None:
    s = get_settings()
    s.ensure_dirs()
    token = s.miana_api_token
    if not token:
        raise RuntimeError("Missing MIANA_API_TOKEN")
    clean = s.clean_dir
    tracker = FuturesTracker(s.meta_dir / "futures_all_status.json", s.meta_dir / "phase1_queue_status.json")

    exchanges = ("SHFE", "DCE", "CZCE", "INE", "GFEX", "CFFEX")
    prod_contracts: dict[tuple[str, str], list[dict[str, Any]]] = {}
    all_meta_rows: list[dict[str, Any]] = []
    for ex in exchanges:
        rows = _ts_call(token, "fut_basic", {"exchange": ex, "fut_type": "1"}, fields="ts_code,symbol,fut_code,name,list_date,delist_date,multiplier")
        for r in rows:
            prod = str(r.get("fut_code") or "").upper()
            if not prod or prod == "IM":
                continue
            if products_filter and prod not in products_filter:
                continue
            r["exchange"] = ex
            all_meta_rows.append(r)
            prod_contracts.setdefault((ex, prod), []).append(r)

    if all_meta_rows:
        _atomic_write_table(pa.Table.from_pylist(all_meta_rows), clean / "futures_meta" / "all_futures_contracts.parquet")

    prod_keys = sorted(prod_contracts.keys(), key=lambda x: (PRIO_RANK.get(x[1], 999), x[0], x[1]))
    total_prods = len(prod_keys)
    logger.info("Discovered %d domestic futures products (%d total contracts, excluding IM)", total_prods, len(all_meta_rows))

    # --- Phase F1: Pull ALL 99 products 1d + futures_daily_ext + main_mapping first ---
    tracker.update("f1_all_99_1d_and_meta", 0, total_prods, f"开始拉取全部 {total_prods} 个期货品种历史日K + 主力映射...")
    for idx, (ex, prod) in enumerate(prod_keys, 1):
        contracts = sorted(prod_contracts[(ex, prod)], key=lambda c: str(c.get("delist_date") or "99999999"), reverse=True)
        ext_p = clean / "futures_daily_ext" / f"product={prod}" / "all_contracts.parquet"
        map_p = clean / "futures_meta" / f"{prod.lower()}_main_mapping.parquet"
        if ext_p.exists() and ext_p.stat().st_size > 2_000 and map_p.exists():
            tracker.update("f1_all_99_1d_and_meta", idx, total_prods, f"跳过已完成日K {ex}.{prod}")
            continue

        d1_parts: list[pa.Table] = []
        for c_meta in contracts:
            tc = str(c_meta["ts_code"])
            sym = tc.split(".")[0].upper()
            sid = f"FUT:{ex}:{sym}"
            time.sleep(random.uniform(0.08, 0.20))
            d_rows = _ts_call(token, "fut_daily", {"ts_code": tc}, fields="ts_code,trade_date,pre_close,pre_settle,open,high,low,close,settle,vol,amount,oi,oi_chg")
            valid = [r for r in d_rows if r.get("trade_date") and _f(r.get("close"), _f(r.get("settle"))) > 0]
            if not valid:
                continue
            valid.sort(key=lambda x: str(x["trade_date"]))
            n = len(valid)
            tds = [date(int(str(r["trade_date"])[:4]), int(str(r["trade_date"])[4:6]), int(str(r["trade_date"])[6:8])) for r in valid]
            closes = [_f(r.get("close"), _f(r.get("settle"))) for r in valid]
            t_ext = pa.Table.from_arrays(
                [
                    pa.array(tds, type=pa.date32()),
                    pa.repeat(pa.scalar(sid, type=pa.string()), n),
                    pa.repeat(pa.scalar(tc, type=pa.string()), n),
                    pa.array([_f(r.get("open"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array([_f(r.get("high"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array([_f(r.get("low"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array(closes, type=pa.float64()),
                    pa.array([_f(r.get("pre_close"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array([_f(r.get("pre_settle"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array([_f(r.get("settle"), c) for r, c in zip(valid, closes)], type=pa.float64()),
                    pa.array([_f(r.get("vol")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("amount")) * 10000.0 for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("oi")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("oi_chg")) for r in valid], type=pa.float64()),
                    pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                ],
                schema=FUT_DAILY_EXT_SCHEMA,
            )
            d1_parts.append(t_ext)
            t_std = pa.Table.from_arrays(
                [
                    t_ext["trade_date"], t_ext["sid"], t_ext["open"], t_ext["high"], t_ext["low"], t_ext["close"],
                    t_ext["volume"], t_ext["turnover"],
                    pa.repeat(pa.scalar("CNY", type=pa.string()), n),
                    pa.repeat(pa.scalar("bfq", type=pa.string()), n),
                    pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                ],
                schema=BARS_1D_SCHEMA,
            )
            _atomic_write_table(t_std, clean / "bars_1d" / "asset=futures_cn" / f"product={prod}" / f"{sym}.parquet")

        if d1_parts:
            full_ext = pa.concat_tables(d1_parts)
            _atomic_write_table(full_ext, ext_p)
            _build_main_mapping_and_continuous_1d(clean, ex, prod, full_ext)
        tracker.update("f1_all_99_1d_and_meta", idx, total_prods, f"完成日K {ex}.{prod} ({len(d1_parts)}/{len(contracts)} 合约)")
        logger.info("F1 [%d/%d] %s.%s 1d done (%d contracts)", idx, total_prods, ex, prod, len(d1_parts))

    if only_1d:
        tracker.finish()
        return

    # --- Phase F2: Pull ALL 99 products 2016~2026 1m(OI) bars ---
    tracker.update("f2_all_99_1m_oi", 0, total_prods, f"开始拉取全部 {total_prods} 个期货品种 2016~2026 1m(含OI)...")
    for idx, (ex, prod) in enumerate(prod_keys, 1):
        c_2016 = [c for c in prod_contracts[(ex, prod)] if str(c.get("delist_date") or "99999999") >= "20160101"]
        c_2016.sort(key=lambda c: str(c.get("delist_date") or "99999999"), reverse=True)
        done_c = 0
        for c_meta in c_2016:
            tc = str(c_meta["ts_code"])
            sym = tc.split(".")[0].upper()
            dst_1m = clean / "futures_1m_oi" / f"product={prod}" / f"{sym}.parquet"
            if dst_1m.exists() and dst_1m.stat().st_size > 2_000:
                done_c += 1
                continue
            ld = str(c_meta.get("list_date") or "20160101")
            dd = str(c_meta.get("delist_date") or datetime.now(CN_TZ).strftime("%Y%m%d"))
            min_bj = f"{max('20160101', ld)[:4]}-{max('20160101', ld)[4:6]}-{max('20160101', ld)[6:8]} 00:00:00"
            cur_end = f"{dd[:4]}-{dd[4:6]}-{dd[6:8]} 23:59:59"
            all_m: dict[str, dict[str, Any]] = {}
            for _ in range(90):
                time.sleep(random.uniform(0.10, 0.25))
                b = _ts_call(token, "ft_mins", {"ts_code": tc, "freq": "1min", "start_date": min_bj, "end_date": cur_end})
                if not b:
                    break
                tms = []
                for r in b:
                    tm = str(r.get("trade_time") or "").strip()
                    if tm:
                        all_m[tm] = r
                        tms.append(tm)
                if not tms or len(b) < 7500:
                    break
                oldest = min(tms)
                if oldest <= min_bj:
                    break
                cur_end = (datetime.fromisoformat(oldest[:19]) - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")
            if all_m:
                s_rows = [all_m[k] for k in sorted(all_m.keys()) if _f(all_m[k].get("close")) > 0]
                if s_rows:
                    sid = f"FUT:{ex}:{sym}"
                    t_m = _rows_to_1m_fut_ext_table(s_rows, sid, tc, "miana:ft_mins_1m")
                    _atomic_write_table(t_m, dst_1m)
                    done_c += 1
            if done_c % 5 == 0:
                tracker.update("f2_all_99_1m_oi", idx - 1, total_prods, f"正在拉 {ex}.{prod} 1m ({done_c}/{len(c_2016)} 合约)")
        tracker.update("f2_all_99_1m_oi", idx, total_prods, f"完成1m {ex}.{prod} ({done_c}/{len(c_2016)} 合约)")
        logger.info("F2 [%d/%d] %s.%s 1m done (%d/%d contracts)", idx, total_prods, ex, prod, done_c, len(c_2016))

    tracker.finish()
    logger.info("All %d domestic futures products 1d+1m backfill completed!", total_prods)


def main() -> None:
    parser = argparse.ArgumentParser(description="Domestic commodity & financial futures 1d+1m backfill")
    parser.add_argument("--only-1d", action="store_true")
    parser.add_argument("--products", type=str, default="", help="Comma-separated product codes, e.g. RB,CU,AU")
    args = parser.parse_args()
    p_filt = {x.strip().upper() for x in args.products.split(",") if x.strip()} if args.products else None
    run_futures_backfill(only_1d=args.only_1d, products_filter=p_filt)


if __name__ == "__main__":
    main()
