"""Live ingestor: backfill, Binance WS streams -> Redis, closed bars -> Postgres.

Run: python -m poller.ingestor
"""
import asyncio
import json
import logging
import time

from poller import config
from poller.adapters.binance import normalize_mini_ticker, normalize_ws_kline
from poller.buffer import ClosedBarBuffer
from poller.leader import Leader
from poller.store import RedisStore

log = logging.getLogger("ingestor")

TF_SECONDS = {"1s": 1, "1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}
ALL_TFS = list(TF_SECONDS)


class Ingestor:
    def __init__(self, redis, db, rest, now=time.time, settings=None):
        self.redis, self.db, self.rest = redis, db, rest
        self.now = now
        self.settings = settings or config.Settings()
        self.store = RedisStore(redis)
        self.buffer = ClosedBarBuffer()
        self.symbol_ids: dict[str, int] = {}
        self.cfg = config.retention()
        self.on_symbols_changed = lambda: None

    # ---- streams -------------------------------------------------------
    def stream_names(self) -> list[str]:
        names = []
        for s in sorted(self.symbol_ids):
            low = s.lower()
            names += [f"{low}@kline_{tf}" for tf in ALL_TFS]
            names.append(f"{low}@miniTicker")  # per active symbol, never !miniTicker@arr
        return names

    # ---- message routing ----------------------------------------------
    async def handle_message(self, raw: str):
        msg = json.loads(raw)
        data = msg.get("data", msg)
        symbol = data.get("s")
        if symbol not in self.symbol_ids:
            return
        if data.get("e") == "kline":
            tick = normalize_ws_kline(data)
            if not await self.store.apply_tick(tick):
                return
            await self.store.heartbeat(symbol, tick["timeframe"], tick["event_time_ms"])
            if tick["is_closed"]:
                if tick["timeframe"] == "1s":
                    await self.store.push_1s(symbol, tick, self.cfg["ring_1s_size"])
                else:
                    self.buffer.add(tick)
        elif data.get("e") == "24hrMiniTicker":
            await self.store.set_quote(symbol, normalize_mini_ticker(data))

    # ---- persistence ----------------------------------------------------
    async def flush_once(self):
        rows = self.buffer.drain()
        if not rows:
            return
        try:
            await self.db.upsert_candles(rows, self.symbol_ids)
        except Exception:
            log.exception("flush failed, requeueing %d bars", len(rows))
            self.buffer.requeue(rows)

    async def flush_loop(self):
        while True:
            await asyncio.sleep(self.settings.flush_interval)
            await self.flush_once()

    # ---- backfill -------------------------------------------------------
    async def backfill_symbol(self, symbol: str):
        """Fill the retention window (gap-fill from last stored bar) + the 1s ring."""
        now = int(self.now())
        window_start = now - self.cfg["retention_hours"] * 3600
        sid = self.symbol_ids[symbol]
        for tf in self.cfg["stored_timeframes"]:
            last = await self.db.last_open_time(sid, tf)
            first = await self.db.first_open_time(sid, tf)
            # head: the window grew (e.g. 5h -> 24h), so fetch the older bars that were never stored
            if first and first > window_start + TF_SECONDS[tf]:
                head = await self.rest.backfill(symbol, tf, window_start * 1000, end_ms=first * 1000 - 1)
                for b in head:
                    self.buffer.add(b)
            # tail: gap-fill forward from the last stored bar
            start = max(window_start, last + TF_SECONDS[tf]) if last else window_start
            bars = await self.rest.backfill(symbol, tf, start * 1000)
            for b in bars:
                self.buffer.add(b)
        ring = self.cfg["ring_1s_size"]
        bars = await self.rest.backfill(symbol, "1s", (now - ring) * 1000)
        await self.store.seed_1s(symbol, bars, ring)
        await self.flush_once()

    # ---- control --------------------------------------------------------
    async def handle_control(self, raw: str):
        cmd = json.loads(raw)
        symbol = cmd.get("symbol")
        if cmd.get("cmd") in ("ACTIVATE", "DEACTIVATE"):
            self.symbol_ids = await self.db.load_symbols()
            self.on_symbols_changed()
            if cmd["cmd"] == "ACTIVATE" and symbol in self.symbol_ids:
                await self.backfill_symbol(symbol)
        elif cmd.get("cmd") == "BACKFILL" and symbol in self.symbol_ids:
            await self.backfill_symbol(symbol)

    async def control_loop(self):
        sub = self.redis.pubsub()
        await sub.subscribe("ingestor:control")
        async for m in sub.listen():
            if m["type"] == "message":
                try:
                    await self.handle_control(m["data"])
                except Exception:
                    log.exception("control message failed")

    # ---- live websocket --------------------------------------------------
    async def ws_loop(self):
        import websockets

        backoff = 1
        while True:
            names = self.stream_names()
            if not names:
                await asyncio.sleep(2)
                continue
            url = f"{self.settings.binance_ws_url}/stream?streams={'/'.join(names)}"
            changed = asyncio.Event()
            self.on_symbols_changed = changed.set
            try:
                async with websockets.connect(url, ping_interval=20, max_queue=4096) as ws:
                    log.info("ws connected: %d streams", len(names))
                    backoff = 1
                    for s in list(self.symbol_ids):  # gap-fill after (re)connect
                        await self.backfill_symbol(s)
                    opened = time.monotonic()
                    while not changed.is_set() and time.monotonic() - opened < 23 * 3600:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1)
                        except asyncio.TimeoutError:
                            continue
                        await self.handle_message(raw)
            except Exception:
                log.exception("ws dropped, reconnect in %ss", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    # ---- orchestration -----------------------------------------------------
    async def run(self):
        leader = Leader(self.redis, self.settings.node_id, ttl=15)
        while not await leader.try_acquire():
            log.info("standby: another ingestor is leader")
            await asyncio.sleep(5)
        log.info("became leader")
        self.symbol_ids = await self.db.load_symbols()

        async def renew():
            while True:
                await asyncio.sleep(5)
                if not await leader.renew():
                    raise SystemExit("lost leadership")

        tasks = [asyncio.create_task(t) for t in (
            renew(), self.flush_loop(), self.control_loop(), self.ws_loop())]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await self.flush_once()


async def main():
    import aiohttp
    import redis.asyncio as aioredis

    from poller.adapters.binance import BinanceRest
    from poller.db import Database
    from poller.limiter import WeightLimiter

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    s = config.Settings()

    class Http:
        def __init__(self, session):
            self.session = session

        async def get(self, url, params):
            async with self.session.get(url, params=params) as r:
                body = await r.json(content_type=None) if r.status == 200 else {}
                return r.status, dict(r.headers), body

    async with aiohttp.ClientSession() as session:
        redis = aioredis.from_url(s.redis_url, decode_responses=True)
        db = await Database.connect(s.database_url)
        rest = BinanceRest(s.binance_rest_url, Http(session), WeightLimiter(max_weight=1200))
        await Ingestor(redis, db, rest, settings=s).run()


if __name__ == "__main__":
    asyncio.run(main())
