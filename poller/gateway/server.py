"""WebSocket server: python -m poller.gateway"""
import asyncio
import json
import logging
import os
import signal
import time
import uuid
from urllib.parse import parse_qs, urlparse

from poller.gateway import auth
from poller.gateway.hub import Hub
from poller.gateway.session import Session

log = logging.getLogger("gateway")

PING_INTERVAL = 20
PONG_TIMEOUT = 60
FLUSH_INTERVAL = 0.25  # ~4 pushes/s per stream per client
CONNECTION_CAP = 3


def make_handler(hub: Hub, redis, allowed_origins: list[str]):
    async def handler(ws):
        req = ws.request
        parsed = urlparse(req.path)
        if parsed.path.rstrip("/") != "/ws/market":
            return await ws.close(4004, "not found")
        if not auth.origin_allowed(req.headers.get("Origin"), allowed_origins):
            return await ws.close(4003, "origin not allowed")
        ticket = await auth.consume_ticket(redis, (parse_qs(parsed.query).get("ticket") or [None])[0])
        if ticket is None:
            return await ws.close(4001, "invalid ticket")
        conn_id = uuid.uuid4().hex
        try:
            await auth.register_connection(redis, ticket["user_id"], conn_id, CONNECTION_CAP)
        except auth.ConnectionCapExceeded:
            return await ws.close(4008, "too many connections")

        async def send(msg):
            await ws.send(json.dumps(msg))

        session = Session(hub, redis, ticket, conn_id, send, ws.close)
        hub.register(session)

        async def pump():
            ticks = 0
            while True:
                await asyncio.sleep(FLUSH_INTERVAL)
                await session.flush()
                ticks += 1
                if ticks % int(1 / FLUSH_INTERVAL) == 0:
                    await session.flush_quotes()

        async def pinger():
            while True:
                await asyncio.sleep(PING_INTERVAL)
                if time.monotonic() - session.last_pong > PONG_TIMEOUT:
                    return await ws.close(1001, "pong timeout")
                await send({"type": "PING", "t": int(time.time() * 1000)})

        tasks = [asyncio.create_task(pump()), asyncio.create_task(pinger())]
        try:
            async for raw in ws:
                await session.handle(raw)
        except Exception:
            log.debug("connection ended", exc_info=True)
        finally:
            for t in tasks:
                t.cancel()
            hub.unregister(session)
            await session.cleanup()

    return handler


async def main():
    import redis.asyncio as aioredis
    from websockets.asyncio.server import serve

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    redis = aioredis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)
    origins = [o.strip() for o in os.getenv("ALLOWED_ORIGINS", "http://localhost:4200").split(",") if o.strip()]
    hub = Hub(redis)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))

    host, port = os.getenv("GATEWAY_HOST", "0.0.0.0"), int(os.getenv("GATEWAY_PORT", "8400"))
    async with serve(make_handler(hub, redis, origins), host, port, max_size=MAX_FRAME):
        log.info("gateway listening on %s:%s", host, port)
        reader = asyncio.create_task(hub.run())
        await stop.wait()
        log.info("shutting down: notifying clients")
        await hub.shutdown()
        reader.cancel()


MAX_FRAME = 8192

if __name__ == "__main__":
    asyncio.run(main())
