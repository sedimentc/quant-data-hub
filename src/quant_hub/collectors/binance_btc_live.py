"""7x24 Live BTC Raw Trades + L2 Orderbook Depth Recorder (Binance Spot & USD-M Perp).

Design highlights for UGREEN DXP4800 Plus (8GB RAM + GM7 4TB NVMe):
1. Maintains an exact in-memory local OrderBook per market, strictly following Binance's
   sequence sync protocol (REST snapshot + U/u/pu continuity verification; auto-resync on gap).
2. Dual-track output:
   - Lossless incremental deltas (`orderbook_l2_delta`) + initial/resync full snapshots
   - Fixed-interval Top-N snapshots (`orderbook_l2_snap`, default 500ms, Top 20 levels) for fast DuckDB research
   - Raw tick-by-tick trades (`trades`)
3. Batched Parquet flushes every N minutes (default 300s) to minimize SSD write amplification.
4. Supports outbound HTTP / SOCKS5 proxy via CRYPTO_PROXY_URL.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import orjson
import pyarrow as pa
import websockets

from quant_hub.config import Settings, get_settings
from quant_hub.schemas import (
    ORDERBOOK_L2_DELTA_SCHEMA,
    ORDERBOOK_L2_SNAP_SCHEMA,
    TRADES_SCHEMA,
)
from quant_hub.storage import write_parquet_atomic

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger("btc_live")


class LocalOrderBook:
    """In-memory L2 order book with exact Binance sequence continuity checks."""

    def __init__(self, market: str) -> None:
        self.market = market  # "spot" or "perp"
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_update_id: int = 0
        self.synced: bool = False

    def load_snapshot(self, last_update_id: int, bids: list[list[str]], asks: list[list[str]]) -> None:
        self.bids = {float(p): float(q) for p, q in bids if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in asks if float(q) > 0}
        self.last_update_id = int(last_update_id)
        self.synced = True

    def apply_diff(self, first_u: int, final_u: int, prev_u: int, bids: list[list[str]], asks: list[list[str]]) -> bool:
        """Apply a Binance depth diff event. Returns False if a sequence gap is detected."""
        if not self.synced:
            return False
        if final_u <= self.last_update_id:
            return True  # Stale event already covered by snapshot

        if self.market == "spot":
            if first_u > self.last_update_id + 1:
                logger.warning("Spot sequence gap: expected <= %d, got U=%d", self.last_update_id + 1, first_u)
                self.synced = False
                return False
        else:
            # USD-M Futures: first event after snapshot has U <= lastUpdateId <= u;
            # subsequent events must satisfy pu == self.last_update_id
            if prev_u and prev_u != self.last_update_id:
                if not (first_u <= self.last_update_id <= final_u):
                    logger.warning("Perp sequence gap: last=%d, pu=%d, U=%d, u=%d", self.last_update_id, prev_u, first_u, final_u)
                    self.synced = False
                    return False

        for p_s, q_s in bids:
            p, q = float(p_s), float(q_s)
            if q == 0.0:
                self.bids.pop(p, None)
            else:
                self.bids[p] = q
        for p_s, q_s in asks:
            p, q = float(p_s), float(q_s)
            if q == 0.0:
                self.asks.pop(p, None)
            else:
                self.asks[p] = q
        self.last_update_id = final_u
        return True

    def top_n(self, levels: int) -> tuple[list[float], list[float], list[float], list[float]]:
        top_bids = sorted(self.bids.items(), key=lambda kv: kv[0], reverse=True)[:levels]
        top_asks = sorted(self.asks.items(), key=lambda kv: kv[0])[:levels]
        return (
            [p for p, _ in top_bids],
            [q for _, q in top_bids],
            [p for p, _ in top_asks],
            [q for _, q in top_asks],
        )


class MarketRecorder:
    def __init__(self, settings: Settings, market: str) -> None:
        self.settings = settings
        self.market = market  # "spot" or "perp"
        self.symbol = settings.btc_symbol.upper()
        self.sid = f"CRYPTO:BINANCE:{self.symbol}-{'SPOT' if market == 'spot' else 'PERP'}"
        self.book = LocalOrderBook(market)
        self.trades_buf: list[dict[str, Any]] = []
        self.snap_buf: list[dict[str, Any]] = []
        self.delta_buf: list[dict[str, Any]] = []
        self.last_snap_ms: int = 0
        self.last_flush_ts: float = time.monotonic()
        self.stop_event = asyncio.Event()

    @property
    def rest_depth_url(self) -> str:
        if self.market == "spot":
            return f"https://api.binance.com/api/v3/depth?symbol={self.symbol}&limit=1000"
        return f"https://fapi.binance.com/fapi/v1/depth?symbol={self.symbol}&limit=1000"

    @property
    def ws_url(self) -> str:
        sym = self.symbol.lower()
        streams = f"{sym}@trade/{sym}@depth@100ms"
        if self.market == "spot":
            return f"wss://stream.binance.com:9443/stream?streams={streams}"
        return f"wss://fstream.binance.com/stream?streams={streams}"

    def _utc_day(self, ts_ms: int) -> str:
        return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")

    def flush(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and (now - self.last_flush_ts) < self.settings.btc_flush_interval_sec:
            return
        self.last_flush_ts = now
        ts_tag = int(time.time() * 1000)

        self._flush_dataset("trades", self.trades_buf, TRADES_SCHEMA, ts_tag)
        self._flush_dataset("orderbook_l2_snap", self.snap_buf, ORDERBOOK_L2_SNAP_SCHEMA, ts_tag)
        self._flush_dataset("orderbook_l2_delta", self.delta_buf, ORDERBOOK_L2_DELTA_SCHEMA, ts_tag)

    def _flush_dataset(self, dataset: str, buf: list[dict[str, Any]], schema: pa.Schema, ts_tag: int) -> None:
        if not buf:
            return
        # Group by UTC date so midnight boundary splits cleanly into per-day buffer dirs
        by_day: dict[str, list[dict[str, Any]]] = {}
        for row in buf:
            d = self._utc_day(row["ts_utc_ms"])
            by_day.setdefault(d, []).append(row)
        buf.clear()

        for day_str, rows in by_day.items():
            out_dir = (
                self.settings.buffer_dir
                / dataset
                / "asset=crypto"
                / "exchange=binance"
                / f"market={self.market}"
                / f"symbol={self.symbol}"
                / f"date={day_str}"
            )
            out_file = out_dir / f"chunk_{ts_tag}.parquet"
            table = pa.Table.from_pylist(rows, schema=schema)
            write_parquet_atomic(table, out_file)
            logger.info("[%s] Flushed %d rows -> %s", self.sid, len(rows), out_file)

    async def _fetch_snapshot(self, http_client: httpx.AsyncClient) -> None:
        resp = await http_client.get(self.rest_depth_url)
        resp.raise_for_status()
        data = resp.json()
        now_ms = int(time.time() * 1000)
        last_uid = int(data["lastUpdateId"])
        bids = data["bids"]
        asks = data["asks"]
        self.book.load_snapshot(last_uid, bids, asks)

        # Record full REST sync snapshot into delta stream for 100% lossless replay
        self.delta_buf.append(
            {
                "ts_utc_ms": now_ms,
                "recv_utc_ms": now_ms,
                "sid": self.sid,
                "first_update_id": last_uid,
                "final_update_id": last_uid,
                "prev_final_update_id": 0,
                "is_snapshot": True,
                "bid_px": [float(p) for p, _ in bids],
                "bid_sz": [float(q) for _, q in bids],
                "ask_px": [float(p) for p, _ in asks],
                "ask_sz": [float(q) for _, q in asks],
                "source": "binance_rest_depth",
            }
        )
        logger.info("[%s] OrderBook synced via REST snapshot (lastUpdateId=%d)", self.sid, last_uid)

    def _maybe_record_snapshot(self, event_ts_ms: int, recv_ms: int) -> None:
        if not self.book.synced:
            return
        if (event_ts_ms - self.last_snap_ms) < self.settings.btc_snapshot_interval_ms:
            return
        b_px, b_sz, a_px, a_sz = self.book.top_n(self.settings.btc_book_levels)
        if not b_px or not a_px:
            return
        best_bid, best_ask = b_px[0], a_px[0]
        mid = 0.5 * (best_bid + best_ask)
        spread_bps = ((best_ask - best_bid) / mid) * 10_000.0 if mid > 0 else 0.0
        self.snap_buf.append(
            {
                "ts_utc_ms": event_ts_ms,
                "recv_utc_ms": recv_ms,
                "sid": self.sid,
                "last_update_id": self.book.last_update_id,
                "bid_px": b_px,
                "bid_sz": b_sz,
                "ask_px": a_px,
                "ask_sz": a_sz,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "mid_px": mid,
                "spread_bps": spread_bps,
                "source": "binance_ws_l2",
            }
        )
        self.last_snap_ms = event_ts_ms

    async def run(self) -> None:
        proxy = self.settings.crypto_proxy_url
        logger.info("[%s] Starting recorder (proxy=%s)", self.sid, proxy or "DIRECT")
        backoff = 2.0

        while not self.stop_event.is_set():
            try:
                async with httpx.AsyncClient(proxy=proxy, timeout=15.0) as http_client:
                    ws_kwargs: dict[str, Any] = {
                        "ping_interval": 20,
                        "ping_timeout": 20,
                        "max_size": 8 * 1024 * 1024,
                    }
                    if proxy:
                        ws_kwargs["proxy"] = proxy

                    async with websockets.connect(self.ws_url, **ws_kwargs) as ws:
                        logger.info("[%s] Connected WS %s", self.sid, self.ws_url)
                        backoff = 2.0
                        pending_diffs: list[dict[str, Any]] = []
                        sync_task = asyncio.create_task(self._fetch_snapshot(http_client))

                        async for raw_msg in ws:
                            if self.stop_event.is_set():
                                break
                            recv_ms = int(time.time() * 1000)
                            msg = orjson.loads(raw_msg)
                            stream = msg.get("stream", "")
                            data = msg.get("data", {})

                            if stream.endswith("@trade"):
                                px = float(data["p"])
                                qty = float(data["q"])
                                is_buyer_maker = bool(data["m"])
                                self.trades_buf.append(
                                    {
                                        "ts_utc_ms": int(data["T"]),
                                        "recv_utc_ms": recv_ms,
                                        "sid": self.sid,
                                        "trade_id": int(data["t"]),
                                        "price": px,
                                        "qty": qty,
                                        "quote_qty": px * qty,
                                        "aggressor_side": -1 if is_buyer_maker else 1,
                                        "source": "binance_ws_trade",
                                    }
                                )
                            elif "@depth" in stream:
                                if not self.book.synced:
                                    pending_diffs.append((recv_ms, data))
                                    if sync_task.done():
                                        sync_task.result()  # Raise if snapshot failed
                                        for p_recv, p_data in pending_diffs:
                                            self._process_depth(p_data, p_recv)
                                        pending_diffs.clear()
                                else:
                                    ok = self._process_depth(data, recv_ms)
                                    if not ok:
                                        logger.warning("[%s] Resyncing order book after gap...", self.sid)
                                        await self._fetch_snapshot(http_client)

                            self.flush(force=False)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("[%s] Connection error: %s. Reconnecting in %.1fs", self.sid, exc, backoff)
                self.book.synced = False
                self.flush(force=True)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)

        self.flush(force=True)
        logger.info("[%s] Recorder stopped cleanly.", self.sid)

    def _process_depth(self, data: dict[str, Any], recv_ms: int) -> bool:
        ev_ts = int(data["E"])
        first_u = int(data["U"])
        final_u = int(data["u"])
        prev_u = int(data.get("pu", 0))
        bids = data.get("b", [])
        asks = data.get("a", [])

        ok = self.book.apply_diff(first_u, final_u, prev_u, bids, asks)
        if not ok:
            return False

        self.delta_buf.append(
            {
                "ts_utc_ms": ev_ts,
                "recv_utc_ms": recv_ms,
                "sid": self.sid,
                "first_update_id": first_u,
                "final_update_id": final_u,
                "prev_final_update_id": prev_u,
                "is_snapshot": False,
                "bid_px": [float(p) for p, _ in bids],
                "bid_sz": [float(q) for _, q in bids],
                "ask_px": [float(p) for p, _ in asks],
                "ask_sz": [float(q) for _, q in asks],
                "source": "binance_ws_depth",
            }
        )
        self._maybe_record_snapshot(ev_ts, recv_ms)
        return True


async def run_all() -> None:
    settings = get_settings()
    settings.ensure_dirs()
    recorders = [MarketRecorder(settings, m) for m in settings.btc_markets]

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: [r.stop_event.set() for r in recorders])
        except NotImplementedError:
            pass

    await asyncio.gather(*(r.run() for r in recorders))


def main() -> None:
    asyncio.run(run_all())


if __name__ == "__main__":
    main()
