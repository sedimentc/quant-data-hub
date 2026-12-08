"""CSI 1000 (中证1000: IM 股指期货全合约 + MO 股指期权全合约 + 000852 现货指数/ETF) 全周期数据入湖与实盘 Tick 录制引擎.

覆盖范围（全部走国内直连，0 代理流量消耗）：
1. Stage C1 (`c1_im_index_1d`):
   - 中金所 `IM` 中证1000股指期货 2022-07-22 上市至今全部 61 个合约（含全部已交割下市合约 IM2208..IM2611 + 在市合约 IM2612..IM2706 + 主连 IM.CFX）全历史日线、结算价与持仓量 OI
   - 每日主力连续合约映射表 (`im_main_mapping.parquet`) + 合约元数据表 (`im_contracts.parquet`)
   - 中证1000现货指数 (`000852.SH`) 与核心 ETF (`512100.SH`, `159845.SZ`) 全历史日线
2. Stage C2 (`c2_mo_options_1d`):
   - 中金所 `MO` 中证1000股指期权 2022-07-22 上市至今全部 3,448+ 个看涨/看跌合约全历史日线与持仓量
3. Stage C3 (`c3_im_index_1m`):
   - 全部 61 个 `IM` 期货合约自 2022-07-22 首日起完整 `1m` 分钟 K 线（含分钟级实时持仓量 `oi`！）
   - `000852.SH` 指数 + `512100.SH` / `159845.SZ` ETF 2022 至今完整 `1m` 分钟 K 线
4. Stage C4 (`c4_im_ticks_500ms`):
   - 自动检测快期账户 (`TQ_USER` / `TQ_PASSWORD`) 权限：
     * 若账户已激活 TqSdk 专业版 (`DataDownloader` 可用)，自动全量回补全部 56 个月份合约的历史 500ms 五档 Tick；
     * 若账户处于免费版权限，合规调用官方 `get_tick_serial(data_length=8964)` 立即落盘全部在市合约 + 主连 + `000852` 指数的最新 500ms Tick 序列，并在交易时段 (`09:25~11:32`, `12:59~15:02`) 常驻实时无损录制每一笔新增 500ms Tick 落盘！
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from quant_hub.config import get_settings
from quant_hub.schemas import BARS_1D_SCHEMA, BARS_1M_SCHEMA
from quant_hub.storage import upsert_parquet_partition

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [csi1000] %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("csi1000")

CN_TZ = ZoneInfo("Asia/Shanghai")
MIANA_TS_BASE = "https://miana.com.cn/api/tushare/v1"

FUT_DAILY_EXT_SCHEMA = pa.schema(
    [
        ("trade_date", pa.date32()),
        ("sid", pa.string()),
        ("ts_code", pa.string()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("pre_close", pa.float64()),
        ("pre_settle", pa.float64()),
        ("settle", pa.float64()),
        ("volume", pa.float64()),
        ("turnover", pa.float64()),
        ("oi", pa.float64()),
        ("oi_chg", pa.float64()),
        ("source", pa.string()),
    ]
)

FUT_1M_EXT_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("trade_time_bj", pa.string()),
        ("sid", pa.string()),
        ("ts_code", pa.string()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("turnover", pa.float64()),
        ("oi", pa.float64()),
        ("source", pa.string()),
    ]
)

FUT_TICK_SCHEMA = pa.schema(
    [
        ("ts_utc_ms", pa.int64()),
        ("datetime_ns", pa.int64()),
        ("sid", pa.string()),
        ("symbol", pa.string()),
        ("last_price", pa.float64()),
        ("average", pa.float64()),
        ("highest", pa.float64()),
        ("lowest", pa.float64()),
        ("volume", pa.float64()),
        ("amount", pa.float64()),
        ("open_interest", pa.float64()),
        ("bid_price1", pa.float64()),
        ("bid_volume1", pa.float64()),
        ("ask_price1", pa.float64()),
        ("ask_volume1", pa.float64()),
        ("bid_price2", pa.float64()),
        ("bid_volume2", pa.float64()),
        ("ask_price2", pa.float64()),
        ("ask_volume2", pa.float64()),
        ("bid_price3", pa.float64()),
        ("bid_volume3", pa.float64()),
        ("ask_price3", pa.float64()),
        ("ask_volume3", pa.float64()),
        ("bid_price4", pa.float64()),
        ("bid_volume4", pa.float64()),
        ("ask_price4", pa.float64()),
        ("ask_volume4", pa.float64()),
        ("bid_price5", pa.float64()),
        ("bid_volume5", pa.float64()),
        ("ask_price5", pa.float64()),
        ("ask_volume5", pa.float64()),
        ("source", pa.string()),
    ]
)


def _f(v: Any, default: float = 0.0) -> float:
    try:
        if v is None or v == "":
            return default
        val = float(v)
        return val if math.isfinite(val) else default
    except Exception:
        return default


def _parse_ymd(s: Any) -> date | None:
    st = str(s or "").strip().replace("-", "")
    if len(st) != 8 or not st.isdigit():
        return None
    try:
        return date(int(st[:4]), int(st[4:6]), int(st[6:8]))
    except ValueError:
        return None


def _bj_str_to_utc_ms(s: str) -> int:
    dt = datetime.strptime(s.strip()[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=CN_TZ)
    return int(dt.timestamp() * 1000)


def _bj_ms_to_date_str(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, CN_TZ).strftime("%Y-%m-%d")


def _atomic_write_pq(tbl: pa.Table, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tid = threading.get_ident()
    tmp = dst.with_suffix(dst.suffix + f".tmp.{os.getpid()}.{tid}")
    try:
        pq.write_table(tbl, tmp, compression="zstd", compression_level=3, use_dictionary=True, write_statistics=True)
        os.replace(tmp, dst)
    finally:
        if tmp.exists():
            tmp.unlink(missing_ok=True)


class CsiTracker:
    def __init__(self, path: Path, preserve_state: bool = False) -> None:
        self.path = path
        self._preserve_state = preserve_state
        self._lock = threading.Lock()
        now = datetime.now(timezone.utc).isoformat()
        self.state: dict[str, Any] = {
            "started_at_utc": now,
            "updated_at_utc": now,
            "status": "running",
            "current_stage": "init",
            "tq_pro_trial_active": False,
            "tq_permission_note": "",
            "stages": {},
        }
        if path.exists():
            try:
                prev = json.loads(path.read_text())
                if isinstance(prev.get("stages"), dict):
                    self.state["stages"] = prev["stages"]
                if preserve_state:
                    for key in ("started_at_utc", "status", "current_stage", "tq_pro_trial_active", "tq_permission_note"):
                        if key in prev:
                            self.state[key] = prev[key]
            except Exception:
                pass
        self._flush()

    def update(self, stage: str, done: int, total: int, detail: str = "", mark_current: bool = True) -> None:
        with self._lock:
            now = datetime.now(timezone.utc).isoformat()
            self.state["updated_at_utc"] = now
            if mark_current:
                self.state["current_stage"] = stage
            self.state["stages"][stage] = {
                "done": done,
                "total": total,
                "pct": round(done / total * 100.0, 1) if total > 0 else 100.0,
                "detail": detail,
                "updated_at_utc": now,
            }
            self._flush()

    def set_meta(self, **kwargs: Any) -> None:
        with self._lock:
            self.state.update(kwargs)
            self.state["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
            self._flush()

    def _flush(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            try:
                disk = json.loads(self.path.read_text())
                disk_stages = disk.get("stages")
                if isinstance(disk_stages, dict):
                    merged_stages = dict(disk_stages)
                    for k, v in self.state.get("stages", {}).items():
                        dv = merged_stages.get(k)
                        if not isinstance(dv, dict) or str(v.get("updated_at_utc", "")) >= str(dv.get("updated_at_utc", "")):
                            merged_stages[k] = v
                    self.state["stages"] = merged_stages
                if self._preserve_state:
                    for key in ("status", "current_stage", "tq_pro_trial_active", "tq_permission_note"):
                        if key in disk and disk[key]:
                            self.state[key] = disk[key]
            except Exception:
                pass
        tmp = self.path.with_suffix(f".tmp.{os.getpid()}.{threading.get_ident()}")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2))
        os.replace(tmp, self.path)


def _ts_call_ex(
    client: httpx.Client, token: str, endpoint: str, params: dict[str, Any], retries: int = 8
) -> tuple[bool, list[dict[str, Any]]]:
    for attempt in range(retries):
        try:
            r = client.get(f"{MIANA_TS_BASE}/{endpoint}", params={"token": token, **params})
            r.raise_for_status()
            j = r.json()
            if str(j.get("code")) not in ("0", "200"):
                msg = str(j.get("msg") or "")
                if attempt + 1 >= retries:
                    logger.warning("ts_call %s %s failed after %d tries: %s", endpoint, params.get("ts_code") or params.get("trade_date"), retries, msg)
                    return False, []
                wait_s = 20.0 + 8.0 * attempt if ("分钟" in msg or "频" in msg or "limit" in msg.lower()) else 1.5 * (attempt + 1)
                time.sleep(wait_s)
                continue
            d = j.get("data") or {}
            fields = d.get("fields") or []
            items = d.get("items") or []
            return True, [dict(zip(fields, row)) for row in items]
        except Exception as exc:
            if attempt + 1 >= retries:
                logger.warning("ts_call %s %s error: %s", endpoint, params.get("ts_code") or params.get("trade_date"), exc)
                return False, []
            time.sleep(2.0 * (attempt + 1))
    return False, []


def _ts_call(client: httpx.Client, token: str, endpoint: str, params: dict[str, Any], retries: int = 6) -> list[dict[str, Any]]:
    _, rows = _ts_call_ex(client, token, endpoint, params, retries=retries)
    return rows


# ---------------------------------------------------------------------------
# Stage C1: IM All 61 Contracts 1d + Mapping + 000852 Index & ETFs 1d
# ---------------------------------------------------------------------------

def run_stage_c1_daily(
    clean_dir: Path, token: str, tracker: CsiTracker, mark_current: bool = True
) -> list[dict[str, Any]]:
    with httpx.Client(timeout=25.0) as c:
        fb = _ts_call(c, token, "fut_basic", {"exchange": "CFFEX"})
        im_contracts = sorted(
            [r for r in fb if str(r.get("ts_code") or "").startswith("IM")],
            key=lambda r: str(r.get("list_date") or "99999999"),
        )
        if im_contracts:
            keys = list(im_contracts[0].keys())
            meta_tbl = pa.Table.from_pydict({k: [str(r.get(k) or "") for r in im_contracts] for k in keys})
            _atomic_write_pq(meta_tbl, clean_dir / "futures_meta" / "im_contracts.parquet")

        # Main contract mapping (IM.CFX -> IM2412.CFX etc.), deduplicated & sorted
        mp = _ts_call(c, token, "fut_mapping", {"ts_code": "IM.CFX"})
        mp_by_date: dict[date, dict[str, Any]] = {}
        for r in mp:
            d = _parse_ymd(r.get("trade_date"))
            if d:
                mp_by_date[d] = r
        if mp_by_date:
            sorted_dates = sorted(mp_by_date.keys())
            mp_tbl = pa.Table.from_pydict(
                {
                    "trade_date": sorted_dates,
                    "ts_code": [str(mp_by_date[d].get("ts_code") or "") for d in sorted_dates],
                    "mapping_ts_code": [str(mp_by_date[d].get("mapping_ts_code") or "") for d in sorted_dates],
                }
            )
            _atomic_write_pq(mp_tbl, clean_dir / "futures_meta" / "im_main_mapping.parquet")

        tot = len(im_contracts) + 3
        done = 0
        all_ext_tables: list[pa.Table] = []

        def _pull_one_im_1d(meta: dict[str, Any]) -> pa.Table | None:
            ts_code = str(meta["ts_code"])
            code_short = ts_code.split(".")[0]
            sid = f"FUT:CFFEX:{code_short}"
            rows = _ts_call(c, token, "fut_daily", {"ts_code": ts_code})
            valid = [r for r in rows if _parse_ymd(r.get("trade_date")) and _f(r.get("close")) > 0]
            if not valid:
                return None
            valid.sort(key=lambda x: str(x["trade_date"]))
            n = len(valid)
            # Note: TuShare fut_daily amount is in 10k CNY (万元) -> * 10000.0 to CNY!
            std_tbl = pa.Table.from_arrays(
                [
                    pa.array([_parse_ymd(r["trade_date"]) for r in valid], type=pa.date32()),
                    pa.repeat(pa.scalar(sid, type=pa.string()), n),
                    pa.array([_f(r.get("open"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("high"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("low"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("close")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("vol")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("amount")) * 10000.0 for r in valid], type=pa.float64()),
                    pa.repeat(pa.scalar("CNY", type=pa.string()), n),
                    pa.repeat(pa.scalar("bfq", type=pa.string()), n),
                    pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                ],
                schema=BARS_1D_SCHEMA,
            )
            _atomic_write_pq(std_tbl, clean_dir / "bars_1d" / "asset=futures_cn" / "product=IM" / f"{code_short}.parquet")

            return pa.Table.from_arrays(
                [
                    pa.array([_parse_ymd(r["trade_date"]) for r in valid], type=pa.date32()),
                    pa.repeat(pa.scalar(sid, type=pa.string()), n),
                    pa.repeat(pa.scalar(ts_code, type=pa.string()), n),
                    pa.array([_f(r.get("open"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("high"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("low"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("close")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("pre_close")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("pre_settle")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("settle")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("vol")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("amount")) * 10000.0 for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("oi")) for r in valid], type=pa.float64()),
                    pa.array([_f(r.get("oi_chg")) for r in valid], type=pa.float64()),
                    pa.repeat(pa.scalar("miana:fut_daily", type=pa.string()), n),
                ],
                schema=FUT_DAILY_EXT_SCHEMA,
            )

        with ThreadPoolExecutor(max_workers=8) as pool:
            for ext_t in pool.map(_pull_one_im_1d, im_contracts):
                done += 1
                if ext_t is not None:
                    all_ext_tables.append(ext_t)
                if done % 5 == 0 or done == len(im_contracts):
                    tracker.update("c1_im_index_1d", done, tot, f"IM 期货日线 ({done}/{len(im_contracts)})", mark_current=mark_current)

        if all_ext_tables:
            _atomic_write_pq(pa.concat_tables(all_ext_tables), clean_dir / "futures_daily_ext" / "product=IM" / "all_contracts.parquet")

        # 000852.SH Index & 512100.SH / 159845.SZ ETFs 1d
        for ep, ts_code, sid, sub_dir, amt_mult in [
            ("index_daily", "000852.SH", "IDX:SSE:000852", "asset=index_cn", 1000.0),
            ("fund_daily", "512100.SH", "ETF:SSE:512100", "asset=etf_cn", 1000.0),
            ("fund_daily", "159845.SZ", "ETF:SZSE:159845", "asset=etf_cn", 1000.0),
        ]:
            rows = _ts_call(c, token, ep, {"ts_code": ts_code, "start_date": "20140101"})
            valid = [r for r in rows if _parse_ymd(r.get("trade_date")) and _f(r.get("close")) > 0]
            valid.sort(key=lambda x: str(x["trade_date"]))
            if valid:
                n = len(valid)
                itbl = pa.Table.from_arrays(
                    [
                        pa.array([_parse_ymd(r["trade_date"]) for r in valid], type=pa.date32()),
                        pa.repeat(pa.scalar(sid, type=pa.string()), n),
                        pa.array([_f(r.get("open"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("high"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("low"), _f(r.get("close"))) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("close")) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("vol")) for r in valid], type=pa.float64()),
                        pa.array([_f(r.get("amount")) * amt_mult for r in valid], type=pa.float64()),
                        pa.repeat(pa.scalar("CNY", type=pa.string()), n),
                        pa.repeat(pa.scalar("bfq", type=pa.string()), n),
                        pa.repeat(pa.scalar(f"miana:{ep}", type=pa.string()), n),
                    ],
                    schema=BARS_1D_SCHEMA,
                )
                _atomic_write_pq(itbl, clean_dir / "bars_1d" / sub_dir / f"{ts_code}.parquet")
            done += 1
            tracker.update("c1_im_index_1d", done, tot, f"已完成 {ts_code} 日线", mark_current=mark_current)

    logger.info("Stage C1 completed: %d IM contracts + 000852 index + ETFs 1d ready", len(im_contracts))
    return im_contracts


# ---------------------------------------------------------------------------
# Stage C2: All 3,448+ MO Option Contracts 1d (by trading date)
# ---------------------------------------------------------------------------

def _mo_rows_to_table(rows: list[dict[str, Any]]) -> pa.Table:
    rows.sort(key=lambda r: (str(r.get("trade_date") or ""), str(r.get("ts_code") or "")))
    n = len(rows)
    return pa.Table.from_arrays(
        [
            pa.array([_parse_ymd(r["trade_date"]) for r in rows], type=pa.date32()),
            pa.array([f"OPT:CFFEX:{str(r['ts_code']).split('.')[0]}" for r in rows], type=pa.string()),
            pa.array([str(r["ts_code"]) for r in rows], type=pa.string()),
            pa.array([_f(r.get("open"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("high"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("low"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("close")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("pre_close")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("pre_settle")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("settle")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("vol")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("amount")) * 10000.0 for r in rows], type=pa.float64()),
            pa.array([_f(r.get("oi")) for r in rows], type=pa.float64()),
            pa.repeat(pa.scalar(0.0, type=pa.float64()), n),
            pa.repeat(pa.scalar("miana:opt_daily", type=pa.string()), n),
        ],
        schema=FUT_DAILY_EXT_SCHEMA,
    )


def run_stage_c2_mo_options_1d(
    clean_dir: Path, token: str, tracker: CsiTracker, mark_current: bool = True
) -> list[str]:
    active_mo_codes: list[str] = []
    with httpx.Client(timeout=25.0) as c:
        ob = _ts_call(c, token, "opt_basic", {"exchange": "CFFEX"})
        mo_contracts = [r for r in ob if str(r.get("ts_code") or "").startswith("MO")]
        today_ymd = datetime.now(CN_TZ).strftime("%Y%m%d")
        active_mo_codes = [
            str(r["ts_code"])
            for r in mo_contracts
            if str(r.get("delist_date") or "0") >= today_ymd
        ]
        if mo_contracts:
            keys = list(mo_contracts[0].keys())
            _atomic_write_pq(
                pa.Table.from_pydict({k: [str(r.get(k) or "") for r in mo_contracts] for k in keys}),
                clean_dir / "futures_meta" / "mo_option_contracts.parquet",
            )

        # Get exact trading dates since 2022-07-22 from 000852.SH
        idx_rows = _ts_call(c, token, "index_daily", {"ts_code": "000852.SH", "start_date": "20220722"})
        trade_dates = sorted({str(r["trade_date"]) for r in idx_rows if r.get("trade_date")})
        by_year: dict[str, list[str]] = {}
        for td in trade_dates:
            by_year.setdefault(td[:4], []).append(td)

        tot_d = len(trade_dates)
        done_d = 0
        lock = threading.Lock()

        for yr, tds in sorted(by_year.items()):
            dst = clean_dir / "options_daily" / "product=MO" / f"year={yr}.parquet"
            existing_tbl: pa.Table | None = None
            existing_dates: set[str] = set()
            if dst.exists() and dst.stat().st_size > 1000:
                try:
                    existing_tbl = pq.read_table(dst)
                    existing_dates = {
                        d.strftime("%Y%m%d") for d in existing_tbl["trade_date"].to_pylist() if d is not None
                    }
                except Exception as exc:
                    logger.warning("Failed reading existing MO %s (%s), will re-fetch full year", yr, exc)
                    existing_tbl = None
                    existing_dates = set()

            missing_tds = [td for td in tds if td not in existing_dates]
            already_cnt = len(tds) - len(missing_tds)
            if not missing_tds:
                done_d += len(tds)
                tracker.update("c2_mo_options_1d", done_d, tot_d, f"已完整 MO 期权 {yr} 年 ({len(tds)}/{len(tds)} 交易日)", mark_current=mark_current)
                continue

            done_d += already_cnt
            tracker.update("c2_mo_options_1d", done_d, tot_d, f"补齐 MO 期权 {yr} 年缺口 ({len(missing_tds)} 交易日)", mark_current=mark_current)
            yr_rows: list[dict[str, Any]] = []
            failed_tds: list[str] = []

            def _fetch_td(td: str) -> tuple[str, bool, list[dict[str, Any]]]:
                time.sleep(0.15)
                ok, rows = _ts_call_ex(c, token, "opt_daily", {"exchange": "CFFEX", "trade_date": td}, retries=8)
                mo = [r for r in rows if str(r.get("ts_code") or "").startswith("MO")]
                return td, ok, mo

            with ThreadPoolExecutor(max_workers=3) as pool:
                for td, ok, batch in pool.map(_fetch_td, missing_tds):
                    if ok:
                        yr_rows.extend(batch)
                        with lock:
                            done_d += 1
                            if done_d % 15 == 0 or done_d == tot_d:
                                tracker.update("c2_mo_options_1d", done_d, tot_d, f"MO 期权全合约日线 ({done_d}/{tot_d} 交易日)", mark_current=mark_current)
                    else:
                        failed_tds.append(td)

            # Sequential calm retry for any rate-limited dates
            still_failed: list[str] = []
            for td in failed_tds:
                time.sleep(5.0)
                ok, rows = _ts_call_ex(c, token, "opt_daily", {"exchange": "CFFEX", "trade_date": td}, retries=8)
                if ok:
                    yr_rows.extend([r for r in rows if str(r.get("ts_code") or "").startswith("MO")])
                    with lock:
                        done_d += 1
                else:
                    still_failed.append(td)
            if still_failed:
                logger.warning("MO options %s still missing %d dates after retry: %s", yr, len(still_failed), still_failed[:10])

            if yr_rows:
                new_tbl = _mo_rows_to_table(yr_rows)
                if existing_tbl is not None and existing_tbl.num_rows > 0:
                    fetched_date_objs = {_parse_ymd(r["trade_date"]) for r in yr_rows if _parse_ymd(r.get("trade_date"))}
                    keep_mask = pa.array([d not in fetched_date_objs for d in existing_tbl["trade_date"].to_pylist()], type=pa.bool_())
                    kept_tbl = existing_tbl.filter(keep_mask)
                    comb = pa.concat_tables([kept_tbl, new_tbl]) if kept_tbl.num_rows > 0 else new_tbl
                    comb = comb.take(pc.sort_indices(comb, sort_keys=[("trade_date", "ascending"), ("ts_code", "ascending")]))
                    _atomic_write_pq(comb, dst)
                else:
                    _atomic_write_pq(new_tbl, dst)

    tracker.update("c2_mo_options_1d", tot_d, tot_d, f"已完成全部 {len(mo_contracts)} 个 MO 期权合约日线", mark_current=mark_current)
    logger.info("Stage C2 completed: %d MO option contracts daily bars saved", len(mo_contracts))
    return active_mo_codes


# ---------------------------------------------------------------------------
# Stage C3: All 61 IM Futures Contracts + 000852 Index + ETFs Full 1m History!
# ---------------------------------------------------------------------------

def _pull_paginated_mins(
    client: httpx.Client,
    token: str,
    endpoint: str,
    ts_code: str,
    start_str: str,
    end_str: str,
) -> list[dict[str, Any]]:
    cur_end = end_str
    acc: dict[str, dict[str, Any]] = {}
    for _ in range(80):
            time.sleep(0.45)
            rows = _ts_call(
                client,
                token,
                endpoint,
                {"ts_code": ts_code, "freq": "1min", "start_date": start_str, "end_date": cur_end},
            )
            if not rows:
                break
            for r in rows:
                tt = str(r.get("trade_time") or "")
                if tt:
                    acc[tt] = r
            oldest = min(str(r.get("trade_time") or "9999") for r in rows)
            if len(rows) < 7500 or oldest >= cur_end or oldest <= start_str:
                break
            dt_old = datetime.strptime(oldest[:19], "%Y-%m-%d %H:%M:%S") - timedelta(minutes=1)
            cur_end = dt_old.strftime("%Y-%m-%d %H:%M:%S")
    return [acc[k] for k in sorted(acc.keys())]


def _build_im_main_continuous_1m(clean_dir: Path) -> int:
    mp_path = clean_dir / "futures_meta" / "im_main_mapping.parquet"
    m1_dir = clean_dir / "futures_1m_oi" / "product=IM"
    if not mp_path.exists() or not m1_dir.exists():
        return 0
    mp_tbl = pq.read_table(mp_path)
    dates_by_sym: dict[str, set[str]] = {}
    for d_val, map_code in zip(mp_tbl.column("trade_date").to_pylist(), mp_tbl.column("mapping_ts_code").to_pylist()):
        if d_val and map_code:
            short = str(map_code).split(".")[0]
            dates_by_sym.setdefault(short, set()).add(d_val.isoformat())

    ext_chunks: list[pa.Table] = []
    for short, valid_days in sorted(dates_by_sym.items()):
        p = m1_dir / f"{short}.parquet"
        if not p.exists():
            continue
        t = pq.read_table(p)
        tt_list = t.column("trade_time_bj").to_pylist()
        mask = pa.array([str(tt)[:10] in valid_days for tt in tt_list], type=pa.bool_())
        sub = t.filter(mask)
        if sub.num_rows > 0:
            n = sub.num_rows
            sub = sub.set_column(sub.schema.get_field_index("sid"), "sid", pa.repeat(pa.scalar("FUT:CFFEX:IM", type=pa.string()), n))
            sub = sub.set_column(sub.schema.get_field_index("ts_code"), "ts_code", pa.repeat(pa.scalar("IM.CFX", type=pa.string()), n))
            ext_chunks.append(sub)

    if not ext_chunks:
        return 0
    comb = pa.concat_tables(ext_chunks)
    comb = comb.take(pc.sort_indices(comb, sort_keys=[("ts_utc_ms", "ascending")]))
    _atomic_write_pq(comb, m1_dir / "IM.parquet")

    n_all = comb.num_rows
    std_comb = pa.Table.from_arrays(
        [
            comb.column("ts_utc_ms"),
            comb.column("sid"),
            comb.column("open"),
            comb.column("high"),
            comb.column("low"),
            comb.column("close"),
            comb.column("volume"),
            comb.column("turnover"),
            pa.repeat(pa.scalar(0, type=pa.int64()), n_all),
            pa.repeat(pa.scalar("REG", type=pa.string()), n_all),
            pa.repeat(pa.scalar("miana:ft_mins_main", type=pa.string()), n_all),
        ],
        schema=BARS_1M_SCHEMA,
    )
    _atomic_write_pq(std_comb, clean_dir / "bars_1m" / "asset=futures_cn" / "product=IM" / "IM.parquet")
    return n_all


def _rows_to_1m_std_table(rows: list[dict[str, Any]], sid: str, source_tag: str) -> pa.Table:
    n = len(rows)
    ts_ms_list = [_bj_str_to_utc_ms(str(r["trade_time"])) for r in rows]
    return pa.Table.from_arrays(
        [
            pa.array(ts_ms_list, type=pa.int64()),
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            pa.array([_f(r.get("open"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("high"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("low"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("close")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("vol")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("amount")) for r in rows], type=pa.float64()),
            pa.repeat(pa.scalar(0, type=pa.int64()), n),
            pa.repeat(pa.scalar("REG", type=pa.string()), n),
            pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
        ],
        schema=BARS_1M_SCHEMA,
    )


def _rows_to_1m_fut_ext_table(
    rows: list[dict[str, Any]], sid: str, ts_code: str, source_tag: str
) -> pa.Table:
    n = len(rows)
    ts_ms_list = [_bj_str_to_utc_ms(str(r["trade_time"])) for r in rows]
    return pa.Table.from_arrays(
        [
            pa.array(ts_ms_list, type=pa.int64()),
            pa.array([str(r["trade_time"])[:19] for r in rows], type=pa.string()),
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            pa.repeat(pa.scalar(ts_code, type=pa.string()), n),
            pa.array([_f(r.get("open"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("high"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("low"), _f(r.get("close"))) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("close")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("vol")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("amount")) for r in rows], type=pa.float64()),
            pa.array([_f(r.get("oi")) for r in rows], type=pa.float64()),
            pa.repeat(pa.scalar(source_tag, type=pa.string()), n),
        ],
        schema=FUT_1M_EXT_SCHEMA,
    )


def _1m_file_state(path: Path) -> tuple[int, str | None]:
    if not path.exists() or path.stat().st_size < 200:
        return 0, None
    try:
        tbl = pq.read_table(path, columns=["ts_utc_ms"])
        if tbl.num_rows == 0:
            return 0, None
        mx = pc.max(tbl["ts_utc_ms"]).as_py()
        return tbl.num_rows, (_bj_ms_to_date_str(int(mx)) if mx is not None else None)
    except Exception:
        return 0, None


def _max_1d_date_str(path: Path) -> str | None:
    if not path.exists() or path.stat().st_size < 200:
        return None
    try:
        tbl = pq.read_table(path, columns=["trade_date"])
        mx = pc.max(tbl["trade_date"]).as_py()
        return mx.isoformat() if mx is not None else None
    except Exception:
        return None


def run_stage_c3_minutes(
    clean_dir: Path,
    token: str,
    im_contracts: list[dict[str, Any]],
    tracker: CsiTracker,
    mark_current: bool = True,
) -> None:
    today_ymd = datetime.now(CN_TZ).strftime("%Y%m%d")
    now_str = datetime.now(CN_TZ).strftime("%Y-%m-%d 23:59:59")
    target_end_date = _max_1d_date_str(clean_dir / "bars_1d" / "asset=index_cn" / "000852.SH.parquet") or datetime.now(CN_TZ).strftime("%Y-%m-%d")
    month_contracts = [m for m in im_contracts if str(m.get("ts_code") or "").startswith("IM2")]
    tot = len(month_contracts) + 4
    done = 0
    lock = threading.Lock()

    with httpx.Client(timeout=30.0) as c:
        def _do_im_1m(meta: dict[str, Any]) -> None:
            nonlocal done
            ts_code = str(meta["ts_code"])
            code_short = ts_code.split(".")[0]
            sid = f"FUT:CFFEX:{code_short}"
            delist = str(meta.get("delist_date") or "")
            is_expired = bool(delist and delist < today_ymd)

            dst_std = clean_dir / "bars_1m" / "asset=futures_cn" / "product=IM" / f"{code_short}.parquet"
            dst_ext = clean_dir / "futures_1m_oi" / "product=IM" / f"{code_short}.parquet"
            d1_path = clean_dir / "bars_1d" / "asset=futures_cn" / "product=IM" / f"{code_short}.parquet"
            exp_days = pq.read_metadata(d1_path).num_rows if d1_path.exists() else 0
            d1_max = _max_1d_date_str(d1_path) or target_end_date
            min_ok_rows = max(200, exp_days * 235)

            n_ext, max_bj = _1m_file_state(dst_ext)
            n_std, _ = _1m_file_state(dst_std)
            if is_expired and n_ext >= min_ok_rows and n_std == n_ext:
                with lock:
                    done += 1
                return

            ld = _parse_ymd(meta.get("list_date"))
            dd = _parse_ymd(delist)
            exp_end = min(dd.isoformat(), d1_max) if dd else d1_max
            if n_ext > 0 and n_std == n_ext and max_bj and max_bj >= exp_end and n_ext >= max(200, (exp_days - 2) * 235):
                with lock:
                    done += 1
                return

            can_incremental = (
                n_ext > 0
                and n_std == n_ext
                and max_bj is not None
                and n_ext >= max(241, (exp_days - 15) * 235)
            )
            if can_incremental:
                s_str = f"{(date.fromisoformat(max_bj) - timedelta(days=3)).isoformat()} 09:00:00"
            else:
                s_str = f"{ld.isoformat()} 09:00:00" if ld else "2022-07-22 09:00:00"
            e_str = f"{(dd + timedelta(days=2)).isoformat()} 16:00:00" if (dd and is_expired) else now_str

            rows = _pull_paginated_mins(c, token, "ft_mins", ts_code, s_str, e_str)
            if rows:
                std_tbl = _rows_to_1m_std_table(rows, sid, "miana:ft_mins")
                ext_tbl = _rows_to_1m_fut_ext_table(rows, sid, ts_code, "miana:ft_mins")
                if can_incremental:
                    upsert_parquet_partition(std_tbl, dst_std, dedup_keys=["ts_utc_ms"], order_by=["ts_utc_ms"], schema=BARS_1M_SCHEMA)
                    upsert_parquet_partition(ext_tbl, dst_ext, dedup_keys=["ts_utc_ms"], order_by=["ts_utc_ms"], schema=FUT_1M_EXT_SCHEMA)
                else:
                    _atomic_write_pq(std_tbl, dst_std)
                    _atomic_write_pq(ext_tbl, dst_ext)

            with lock:
                done += 1
                if done % 2 == 0 or done >= len(month_contracts):
                    tracker.update("c3_im_index_1m", done, tot, f"IM 全合约 1m 分钟线 ({done}/{len(month_contracts)}: {code_short} {len(rows)}根)", mark_current=mark_current)

        with ThreadPoolExecutor(max_workers=2) as pool:
            futs = [pool.submit(_do_im_1m, m) for m in month_contracts]
            for f in as_completed(futs):
                f.result()

        main_rows = _build_im_main_continuous_1m(clean_dir)
        done += 1
        tracker.update("c3_im_index_1m", done, tot, f"已合成 IM 主力连续 1m ({main_rows:,}根)", mark_current=mark_current)

        # Pull 000852.SH + 512100.SH + 159845.SZ 1m history (2022-01-01 ~ present) and keep incrementally synced!
        for ts_code, sid, sub_dir in [
            ("000852.SH", "IDX:SSE:000852", "asset=index_cn"),
            ("512100.SH", "ETF:SSE:512100", "asset=etf_cn"),
            ("159845.SZ", "ETF:SZSE:159845", "asset=etf_cn"),
        ]:
            dst_idx = clean_dir / "bars_1m" / sub_dir / f"{ts_code}.parquet"
            d1_max = _max_1d_date_str(clean_dir / "bars_1d" / sub_dir / f"{ts_code}.parquet") or target_end_date
            n_existing, max_bj = _1m_file_state(dst_idx)
            if n_existing >= 280_000 and max_bj and max_bj >= d1_max:
                done += 1
                tracker.update("c3_im_index_1m", done, tot, f"已就绪 {ts_code} 1m ({n_existing:,}根)", mark_current=mark_current)
                continue

            can_inc = n_existing >= 280_000 and max_bj is not None
            s_str = (
                f"{(date.fromisoformat(max_bj) - timedelta(days=3)).isoformat()} 09:00:00"
                if can_inc
                else "2022-01-01 09:00:00"
            )
            rows = _pull_paginated_mins(c, token, "stk_mins", ts_code, s_str, now_str)
            if rows:
                stbl = _rows_to_1m_std_table(rows, sid, "miana:stk_mins")
                if can_inc:
                    final_n = upsert_parquet_partition(
                        stbl, dst_idx, dedup_keys=["ts_utc_ms"], order_by=["ts_utc_ms"], schema=BARS_1M_SCHEMA
                    )
                else:
                    _atomic_write_pq(stbl, dst_idx)
                    final_n = len(rows)
            else:
                final_n = n_existing
            done += 1
            tracker.update("c3_im_index_1m", done, tot, f"已完成 {ts_code} 1m ({final_n:,}根)", mark_current=mark_current)

    logger.info("Stage C3 completed: All %d IM month contracts + IM main + 000852 + ETFs 1m history ready!", len(month_contracts))


# ---------------------------------------------------------------------------
# Stage C4: TqSdk 500ms 5-Level Tick Engine (Pro Historical + Live Recorder)
# ---------------------------------------------------------------------------

def _df_ticks_to_parquet(df: Any, sid: str, tq_sym: str, dst: Path) -> int:
    valid = df.dropna(subset=["datetime", "last_price"]).copy()
    if len(valid) == 0:
        return 0
    valid = valid[valid["datetime"] > 0].drop_duplicates(subset=["datetime"], keep="last").sort_values("datetime")
    n = len(valid)
    if n == 0:
        return 0

    # Merge with existing file on disk if appending live session ticks!
    dt_ns = [int(x) for x in valid["datetime"].tolist()]
    ts_ms = [x // 1_000_000 for x in dt_ns]

    def _col(name: str) -> list[float]:
        if name not in valid.columns:
            return [0.0] * n
        return [_f(x, 0.0) for x in valid[name].tolist()]

    arrays = [
        pa.array(ts_ms, type=pa.int64()),
        pa.array(dt_ns, type=pa.int64()),
        pa.repeat(pa.scalar(sid, type=pa.string()), n),
        pa.repeat(pa.scalar(tq_sym, type=pa.string()), n),
        pa.array(_col("last_price"), type=pa.float64()),
        pa.array(_col("average"), type=pa.float64()),
        pa.array(_col("highest"), type=pa.float64()),
        pa.array(_col("lowest"), type=pa.float64()),
        pa.array(_col("volume"), type=pa.float64()),
        pa.array(_col("amount"), type=pa.float64()),
        pa.array(_col("open_interest"), type=pa.float64()),
    ]
    for lv in range(1, 6):
        arrays.append(pa.array(_col(f"bid_price{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"bid_volume{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"ask_price{lv}"), type=pa.float64()))
        arrays.append(pa.array(_col(f"ask_volume{lv}"), type=pa.float64()))
    arrays.append(pa.repeat(pa.scalar("tqsdk:tick_500ms", type=pa.string()), n))

    new_tbl = pa.Table.from_arrays(arrays, schema=FUT_TICK_SCHEMA)
    if dst.exists() and dst.stat().st_size > 200:
        try:
            old_tbl = pq.read_table(dst)
            comb = pa.concat_tables([old_tbl, new_tbl])
            idx = pc.sort_indices(comb, sort_keys=[("datetime_ns", "ascending")])
            s_tbl = comb.take(idx)
            c_ns = s_tbl.column("datetime_ns")
            if len(c_ns) > 1:
                diff = pc.not_equal(c_ns.slice(0, len(c_ns) - 1), c_ns.slice(1, len(c_ns) - 1))
                mask = pa.chunked_array([pa.array([True], type=pa.bool_())] + diff.chunks)
                new_tbl = s_tbl.filter(mask)
        except Exception:
            pass

    _atomic_write_pq(new_tbl, dst)
    return new_tbl.num_rows


def _df_klines_1m_to_parquet(
    df: Any, sid: str, ts_code: str, dst: Path, multiplier: float = 200.0
) -> int:
    valid = df.dropna(subset=["datetime", "close"]).copy()
    if len(valid) == 0:
        return 0
    valid = valid[(valid["datetime"] > 0) & (valid["close"] > 0)].drop_duplicates(subset=["datetime"], keep="last").sort_values("datetime")
    n = len(valid)
    if n == 0:
        return 0

    # TqSdk 1m kline `datetime` is bar OPEN time in ns; add 60,000ms to match bar-END timestamp convention (09:31..15:00)
    ts_ms_list = [int(x) // 1_000_000 + 60_000 for x in valid["datetime"].tolist()]
    bj_strs = [
        datetime.fromtimestamp(ms / 1000.0, tz=CN_TZ).strftime("%Y-%m-%d %H:%M:%S")
        for ms in ts_ms_list
    ]
    opens = [_f(x) for x in valid["open"].tolist()]
    highs = [_f(x) for x in valid["high"].tolist()]
    lows = [_f(x) for x in valid["low"].tolist()]
    closes = [_f(x) for x in valid["close"].tolist()]
    vols = [_f(x, 0.0) for x in valid["volume"].tolist()] if "volume" in valid.columns else [0.0] * n
    ois = [_f(x, 0.0) for x in valid["close_oi"].tolist()] if "close_oi" in valid.columns else [0.0] * n
    turnovers = [round(v * c * multiplier, 2) for v, c in zip(vols, closes)]

    tbl = pa.Table.from_arrays(
        [
            pa.array(ts_ms_list, type=pa.int64()),
            pa.array(bj_strs, type=pa.string()),
            pa.repeat(pa.scalar(sid, type=pa.string()), n),
            pa.repeat(pa.scalar(ts_code, type=pa.string()), n),
            pa.array(opens, type=pa.float64()),
            pa.array(highs, type=pa.float64()),
            pa.array(lows, type=pa.float64()),
            pa.array(closes, type=pa.float64()),
            pa.array(vols, type=pa.float64()),
            pa.array(turnovers, type=pa.float64()),
            pa.array(ois, type=pa.float64()),
            pa.repeat(pa.scalar("tqsdk:live_1m", type=pa.string()), n),
        ],
        schema=FUT_1M_EXT_SCHEMA,
    )
    _atomic_write_pq(tbl, dst)
    return n


def _sync_eastmoney_etf_live_1m_and_quotes(clean_dir: Path, http_cli: httpx.Client) -> dict[str, dict[str, Any]]:
    etf_quotes: dict[str, dict[str, Any]] = {}
    today_ymd = datetime.now(CN_TZ).strftime("%Y%m%d")
    specs = [
        ("1.512100", "512100", "ETF:SSE:512100", "512100.SH", "华夏中证1000ETF"),
        ("0.159845", "159845", "ETF:SZSE:159845", "159845.SZ", "富国中证1000ETF"),
    ]
    for secid, code, sid, ts_code, name_cn in specs:
        try:
            r = http_cli.get(
                "https://push2his.eastmoney.com/api/qt/stock/kline/get",
                params={
                    "secid": secid,
                    "fields1": "f1,f2,f3,f4,f5,f6",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57",
                    "klt": "1",
                    "fqt": "0",
                    "beg": today_ymd,
                    "end": today_ymd,
                },
            ).json()
            data_obj = r.get("data") or {}
            klines = data_obj.get("klines") or []
            if not klines:
                continue
            rows = []
            day_vol = 0.0
            day_amt = 0.0
            day_high = 0.0
            day_low = 1e18
            day_open = 0.0
            last_px = 0.0
            last_tm = ""
            for i, line in enumerate(klines):
                parts = line.split(",")
                if len(parts) < 7:
                    continue
                tm_s = parts[0].strip() + ":00"
                o, c, h, l = _f(parts[1]), _f(parts[2]), _f(parts[3]), _f(parts[4])
                v_sh = _f(parts[5], 0.0) * 100.0
                amt = _f(parts[6], 0.0)
                if i == 0:
                    day_open = o
                day_high = max(day_high, h)
                day_low = min(day_low, l) if l > 0 else day_low
                day_vol += v_sh
                day_amt += amt
                last_px = c
                last_tm = tm_s
                rows.append({"trade_time": tm_s, "open": o, "high": h, "low": l, "close": c, "vol": v_sh, "amount": amt, "oi": 0.0})
            if rows:
                tbl = _rows_to_1m_fut_ext_table(rows, sid, ts_code, "eastmoney:live_1m")
                _atomic_write_pq(tbl, clean_dir / "futures_1m_live" / f"{code}.parquet")
                pre_c = _f(data_obj.get("preKPrice"), day_open)
                chg = round(last_px - pre_c, 4) if pre_c > 0 else 0.0
                pct = round((chg / pre_c) * 100.0, 2) if pre_c > 0 else 0.0
                etf_quotes[sid] = {
                    "sid": sid,
                    "symbol": ts_code,
                    "name": name_cn,
                    "trade_date": last_tm[:10],
                    "quote_time_bj": last_tm,
                    "last_price": last_px,
                    "open": day_open,
                    "high": day_high,
                    "low": day_low if day_low < 1e17 else last_px,
                    "pre_close": pre_c,
                    "chg": chg,
                    "pct_chg": pct,
                    "volume": day_vol,
                    "turnover": round(day_amt, 2),
                }
        except Exception as exc:
            logger.debug("Eastmoney ETF live 1m sync warning (%s): %s", code, exc)
    return etf_quotes


def _load_im_delist_dates(clean_dir: Path) -> dict[str, date]:
    out: dict[str, date] = {}
    cp = clean_dir / "futures_meta" / "im_contracts.parquet"
    if not cp.exists():
        return out
    try:
        tbl = pq.read_table(cp, columns=["ts_code", "delist_date"])
        for tc, dd in zip(tbl["ts_code"].to_pylist(), tbl["delist_date"].to_pylist()):
            sym = str(tc).split(".")[0].upper()
            if isinstance(dd, date):
                out[sym] = dd
            elif dd:
                s = str(dd).replace("-", "")
                if len(s) >= 8:
                    out[sym] = date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    except Exception:
        pass
    return out


def _sf(val: Any, default: float = 0.0) -> float:
    try:
        v = float(val)
        return default if (math.isnan(v) or math.isinf(v)) else v
    except Exception:
        return default


def _flush_live_quotes_json(
    quotes: dict[str, Any],
    etf_quotes: dict[str, dict[str, Any]],
    delist_map: dict[str, date],
    buffer_dir: Path,
) -> None:
    now_bj = datetime.now(CN_TZ)
    spot_q = quotes.get("SSE.000852")
    spot_px = _sf(getattr(spot_q, "last_price", 0.0)) if spot_q is not None else 0.0
    items: list[dict[str, Any]] = []

    for sym, q in quotes.items():
        last_px = _sf(getattr(q, "last_price", 0.0))
        if last_px <= 0:
            continue
        dt_str = str(getattr(q, "datetime", "") or "")[:19]
        trade_d = dt_str[:10] if len(dt_str) >= 10 and dt_str[4] == "-" else now_bj.strftime("%Y-%m-%d")
        pre_c = _sf(getattr(q, "pre_close", 0.0))
        pre_s = _sf(getattr(q, "pre_settlement", 0.0))
        ref_px = pre_s if pre_s > 0 else pre_c
        chg = round(last_px - ref_px, 2) if ref_px > 0 else 0.0
        pct = round((chg / ref_px) * 100.0, 2) if ref_px > 0 else 0.0

        if "000852" in sym:
            sid = "IDX:SSE:000852"
            code = "000852.SH"
        elif "KQ.m@" in sym:
            sid = "FUT:CFFEX:IM"
            code = "IM.CFX"
        else:
            raw_c = sym.split(".")[-1]
            sid = f"FUT:CFFEX:{raw_c}"
            code = f"{raw_c}.CFX"

        rec: dict[str, Any] = {
            "sid": sid,
            "symbol": code,
            "trade_date": trade_d,
            "quote_time_bj": dt_str or now_bj.strftime("%Y-%m-%d %H:%M:%S"),
            "last_price": last_px,
            "open": _sf(getattr(q, "open", last_px), last_px),
            "high": _sf(getattr(q, "highest", last_px), last_px),
            "low": _sf(getattr(q, "lowest", last_px), last_px),
            "pre_close": pre_c,
            "pre_settle": pre_s,
            "settle": _sf(getattr(q, "settlement", 0.0)),
            "chg": chg,
            "pct_chg": pct,
            "bid_price1": _sf(getattr(q, "bid_price1", 0.0)),
            "bid_volume1": _sf(getattr(q, "bid_volume1", 0.0)),
            "ask_price1": _sf(getattr(q, "ask_price1", 0.0)),
            "ask_volume1": _sf(getattr(q, "ask_volume1", 0.0)),
            "volume": _sf(getattr(q, "volume", 0.0)),
            "turnover": _sf(getattr(q, "amount", 0.0)),
            "oi": _sf(getattr(q, "open_interest", 0.0)),
            "pre_oi": _sf(getattr(q, "pre_open_interest", 0.0)),
        }
        if sid.startswith("FUT:CFFEX:") and spot_px > 0:
            basis = round(last_px - spot_px, 2)
            basis_pct = round((basis / spot_px) * 100.0, 3)
            rec["spot_000852"] = spot_px
            rec["basis_points"] = basis
            rec["basis_pct"] = basis_pct
            raw_sym = code.split(".")[0]
            if raw_sym in delist_map:
                rem_days = max(1, (delist_map[raw_sym] - now_bj.date()).days)
                rec["days_to_expiry"] = rem_days
                rec["annualized_basis_pct"] = round(basis_pct * (365.0 / rem_days), 2)
        items.append(rec)

    for etf_rec in etf_quotes.values():
        items.append(etf_rec)

    payload = {
        "updated_at_bj": now_bj.strftime("%Y-%m-%d %H:%M:%S"),
        "updated_ts_ms": int(now_bj.timestamp() * 1000),
        "is_trading_session": _is_cffex_trading_window(),
        "spot_000852": spot_px,
        "count": len(items),
        "quotes": {x["sid"]: x for x in items},
        "data": items,
    }
    buffer_dir.mkdir(parents=True, exist_ok=True)
    dst = buffer_dir / "csi1000_live_quotes.json"
    tmp = dst.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, dst)


def _is_cffex_trading_window() -> bool:
    now_bj = datetime.now(CN_TZ)
    if now_bj.weekday() >= 5:
        return False
    hm = now_bj.hour * 100 + now_bj.minute
    return (924 <= hm <= 1132) or (1258 <= hm <= 1505)


def run_stage_c4_ticks_and_live_recorder(clean_dir: Path, tracker: CsiTracker) -> None:
    tq_u = os.environ.get("TQ_USER", "").strip()
    tq_p = os.environ.get("TQ_PASSWORD", "").strip()
    if not tq_u or not tq_p:
        tracker.set_meta(tq_permission_note="未配置 TQ_USER / TQ_PASSWORD")
        return

    from tqsdk import TqApi, TqAuth
    from tqsdk.tools import DataDownloader

    auth = TqAuth(tq_u, tq_p)
    api = TqApi(auth=auth)
    im_active = sorted(api.query_quotes(ins_class="FUTURE", product_id="IM", expired=False))
    im_expired = sorted(api.query_quotes(ins_class="FUTURE", product_id="IM", expired=True))
    all_im = im_expired + im_active

    # 1. Probe whether TqSdk Pro DataDownloader is authorized on this account
    pro_ok = False
    probe_csv = tempfile.mktemp(suffix=".csv")
    try:
        dd_test = DataDownloader(
            api,
            symbol_list="CFFEX.IM2208",
            dur_sec=0,
            start_dt=datetime(2022, 7, 22, 9, 29, 0),
            end_dt=datetime(2022, 7, 22, 9, 31, 0),
            csv_file_name=probe_csv,
        )
        while not dd_test.is_finished():
            api.wait_update()
        pro_ok = True
    except Exception as exc:
        msg = str(exc)
        logger.info("TqSdk DataDownloader check: %s", msg)
        tracker.set_meta(
            tq_pro_trial_active=False,
            tq_permission_note=f"当前账户为天勤免费版（DataDownloader 提示: {msg}）；已启用合规 8964 笔五档 Tick 落盘 + 盘中实时无损录制",
        )
    finally:
        if os.path.exists(probe_csv):
            os.remove(probe_csv)

    # Close initial probe session cleanly and open clean session
    try:
        api.close()
    except Exception:
        pass

    if pro_ok:
        tracker.set_meta(tq_pro_trial_active=True, tq_permission_note="TqSdk 专业版权限已激活：正在全量下载 56 个 IM 合约全历史 500ms 五档 Tick")
        api = TqApi(auth=TqAuth(tq_u, tq_p))
        try:
            for i, sym in enumerate(all_im, 1):
                code_s = sym.split(".")[-1]
                dst = clean_dir / "futures_ticks" / "product=IM" / f"{code_s}.parquet"
                if sym in im_expired and dst.exists() and dst.stat().st_size > 10_000:
                    tracker.update("c4_im_ticks_500ms", i, len(all_im), f"跳过已完成历史 Tick {code_s}")
                    continue
                tmp_csv = tempfile.mktemp(suffix=".csv")
                try:
                    yr = 2000 + int(code_s[2:4])
                    dd = DataDownloader(
                        api,
                        symbol_list=sym,
                        dur_sec=0,
                        start_dt=datetime(max(2022, yr - 1), 1, 1),
                        end_dt=datetime(min(2027, yr + 1), 12, 31),
                        csv_file_name=tmp_csv,
                    )
                    while not dd.is_finished():
                        api.wait_update()
                    import pandas as pd
                    df = pd.read_csv(tmp_csv)
                    # Normalize DataDownloader prefixed column names -> standard names
                    df.columns = [c.split(".")[-1] if "." in c else c for c in df.columns]
                    if "nano" in df.columns and "datetime" not in df.columns:
                        df["datetime"] = df["nano"]
                    elif "datetime" in df.columns and df["datetime"].dtype == object:
                        df["datetime"] = pd.to_datetime(df["datetime"]).astype("int64") - 8 * 3600 * 1_000_000_000
                    rows_saved = _df_ticks_to_parquet(df, f"FUT:CFFEX:{code_s}", sym, dst)
                    tracker.update("c4_im_ticks_500ms", i, len(all_im), f"专业版历史 Tick {code_s} ({rows_saved:,} 笔)")
                finally:
                    if os.path.exists(tmp_csv):
                        os.remove(tmp_csv)
        finally:
            api.close()
        return

    # 2. Sanctioned Free-Tier Mode: Real-Time 1m Bars (3s) + Quotes/Basis (3s) + 500ms 5-Level Ticks (10s)
    live_targets = im_active + ["KQ.m@CFFEX.IM", "SSE.000852"]
    buffer_dir = clean_dir.parent.parent / "buffer"
    delist_map = _load_im_delist_dates(clean_dir)
    em_cli = httpx.Client(timeout=8.0, trust_env=False)
    etf_quotes = _sync_eastmoney_etf_live_1m_and_quotes(clean_dir, em_cli)

    def _flush_live_1m_all(kl_map: dict[str, Any]) -> None:
        for sym, kdf in kl_map.items():
            if "000852" in sym:
                _df_klines_1m_to_parquet(kdf, "IDX:SSE:000852", "000852.SH", clean_dir / "futures_1m_live" / "000852.parquet", multiplier=1.0)
            elif "KQ.m@" in sym:
                _df_klines_1m_to_parquet(kdf, "FUT:CFFEX:IM", "IM.CFX", clean_dir / "futures_1m_live" / "IM.parquet", multiplier=200.0)
            else:
                c = sym.split(".")[-1]
                _df_klines_1m_to_parquet(kdf, f"FUT:CFFEX:{c}", f"{c}.CFX", clean_dir / "futures_1m_live" / f"{c}.parquet", multiplier=200.0)

    api = TqApi(auth=TqAuth(tq_u, tq_p))
    try:
        serials = {sym: api.get_tick_serial(sym, data_length=8964) for sym in live_targets}
        klines_1m = {sym: api.get_kline_serial(sym, duration_seconds=60, data_length=600) for sym in live_targets}
        quotes = {sym: api.get_quote(sym) for sym in live_targets}
        api.wait_update()

        _flush_live_1m_all(klines_1m)
        _flush_live_quotes_json(quotes, etf_quotes, delist_map, buffer_dir)

        today_str = datetime.now(CN_TZ).strftime("%Y-%m-%d")
        total_saved = 0
        for idx, (sym, ser) in enumerate(serials.items(), 1):
            clean_code = sym.replace("KQ.m@CFFEX.", "MAIN_").replace("CFFEX.", "").replace("SSE.", "IDX_")
            sid = "IDX:SSE:000852" if "000852" in sym else f"FUT:CFFEX:{clean_code}"
            dst = clean_dir / "futures_ticks" / "product=IM" / f"symbol={clean_code}" / f"date={today_str}.parquet"
            cnt = _df_ticks_to_parquet(ser, sid, sym, dst)
            total_saved += cnt
            tracker.update("c4_im_ticks_500ms", idx, len(live_targets), f"已落盘 {clean_code} 实盘1m+5档Tick ({cnt:,} 笔)")

        logger.info("Initial active IM + 000852 live 1m + 500ms Ticks saved: %d rows across %d symbols", total_saved, len(live_targets))
        tracker.set_meta(status="recording_live_ticks_and_1m")

        last_fast_flush = time.monotonic()
        last_tick_flush = time.monotonic()
        while True:
            if _is_cffex_trading_window():
                api.wait_update(deadline=time.time() + 1.5)
                now_m = time.monotonic()
                if now_m - last_fast_flush >= 3.0:
                    last_fast_flush = now_m
                    _flush_live_1m_all(klines_1m)
                    _flush_live_quotes_json(quotes, etf_quotes, delist_map, buffer_dir)
                if now_m - last_tick_flush >= 10.0:
                    last_tick_flush = now_m
                    etf_quotes = _sync_eastmoney_etf_live_1m_and_quotes(clean_dir, em_cli)
                    _flush_live_quotes_json(quotes, etf_quotes, delist_map, buffer_dir)
                    day_s = datetime.now(CN_TZ).strftime("%Y-%m-%d")
                    tot_r = 0
                    for sym, ser in serials.items():
                        clean_code = sym.replace("KQ.m@CFFEX.", "MAIN_").replace("CFFEX.", "").replace("SSE.", "IDX_")
                        sid = "IDX:SSE:000852" if "000852" in sym else f"FUT:CFFEX:{clean_code}"
                        dst = clean_dir / "futures_ticks" / "product=IM" / f"symbol={clean_code}" / f"date={day_s}.parquet"
                        tot_r += _df_ticks_to_parquet(ser.tail(250), sid, sym, dst)
                    tracker.update("c4_im_ticks_500ms", len(live_targets), len(live_targets), f"盘中实时1m(3s)+Tick(10s)录制中 (今日累计 {tot_r:,} 笔)")
            else:
                api.close()
                while not _is_cffex_trading_window():
                    time.sleep(20.0)
                delist_map = _load_im_delist_dates(clean_dir)
                etf_quotes = _sync_eastmoney_etf_live_1m_and_quotes(clean_dir, em_cli)
                api = TqApi(auth=TqAuth(tq_u, tq_p))
                im_active = sorted(api.query_quotes(ins_class="FUTURE", product_id="IM", expired=False))
                live_targets = im_active + ["KQ.m@CFFEX.IM", "SSE.000852"]
                serials = {sym: api.get_tick_serial(sym, data_length=8964) for sym in live_targets}
                klines_1m = {sym: api.get_kline_serial(sym, duration_seconds=60, data_length=600) for sym in live_targets}
                quotes = {sym: api.get_quote(sym) for sym in live_targets}
                api.wait_update()
                _flush_live_1m_all(klines_1m)
                _flush_live_quotes_json(quotes, etf_quotes, delist_map, buffer_dir)
    finally:
        em_cli.close()
        try:
            api.close()
        except Exception:
            pass


def sync_csi1000_daily_incremental(preserve_status: bool = True) -> None:
    """Sync CSI 1000 1d/1m bars & MO options 1d without disturbing the live tick recorder."""
    s = get_settings()
    s.ensure_dirs()
    if not s.miana_api_token:
        raise RuntimeError("Missing MIANA_API_TOKEN")
    tracker = CsiTracker(s.meta_dir / "csi1000_status.json", preserve_state=preserve_status)
    mark_cur = not preserve_status
    im_contracts = run_stage_c1_daily(s.clean_dir, s.miana_api_token, tracker, mark_current=mark_cur)
    run_stage_c2_mo_options_1d(s.clean_dir, s.miana_api_token, tracker, mark_current=mark_cur)
    run_stage_c3_minutes(s.clean_dir, s.miana_api_token, im_contracts, tracker, mark_current=mark_cur)


def main() -> None:
    parser = argparse.ArgumentParser(description="CSI 1000 1d/1m/MO/500ms-tick collector")
    parser.add_argument(
        "--sync-bars-only",
        action="store_true",
        help="Run Stage C1+C2+C3 incremental sync only and exit (preserves live C4 status)",
    )
    parser.add_argument(
        "--live-only",
        action="store_true",
        help="Jump straight to Stage C4 real-time 1m + 500ms tick + quote recorder",
    )
    args = parser.parse_args()

    if args.sync_bars_only:
        sync_csi1000_daily_incremental(preserve_status=True)
        return

    s = get_settings()
    s.ensure_dirs()
    hist_ready = (
        (s.clean_dir / "futures_daily_ext" / "product=IM" / "all_contracts.parquet").exists()
        and (s.clean_dir / "futures_1m_oi" / "product=IM" / "IM.parquet").exists()
    )
    if args.live_only or hist_ready:
        tracker = CsiTracker(s.meta_dir / "csi1000_status.json", preserve_state=True)
        run_stage_c4_ticks_and_live_recorder(s.clean_dir, tracker)
        return

    if not s.miana_api_token:
        raise RuntimeError("Missing MIANA_API_TOKEN")
    tracker = CsiTracker(s.meta_dir / "csi1000_status.json")

    im_contracts = run_stage_c1_daily(s.clean_dir, s.miana_api_token, tracker)
    run_stage_c2_mo_options_1d(s.clean_dir, s.miana_api_token, tracker)
    run_stage_c3_minutes(s.clean_dir, s.miana_api_token, im_contracts, tracker)
    run_stage_c4_ticks_and_live_recorder(s.clean_dir, tracker)


if __name__ == "__main__":
    main()
