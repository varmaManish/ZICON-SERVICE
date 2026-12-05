import asyncio
import json
import logging
import os
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import redis.asyncio as aioredis
import websockets
from dotenv import load_dotenv
from websockets.exceptions import ConnectionClosed
from websockets.server import ServerConnection

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("ws-gateway")

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
WS_HOST = os.getenv("WS_GATEWAY_HOST", "127.0.0.1")
WS_PORT = int(os.getenv("WS_GATEWAY_PORT", "8001"))
CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "../trading-view-alternative-Api/contracts")).resolve()


def load_allowed_timeframes() -> set[str]:
    with (CONTRACTS_DIR / "retention.json").open("r", encoding="utf-8") as f:
        retention = json.load(f)
    return {"1s", *retention.get("stored_timeframes", ["1m", "5m", "15m", "1h"])}


@dataclass(eq=False)
class ClientSession:
    ws: ServerConnection
    symbols: set[str] = field(default_factory=set)
    timeframes: set[str] = field(default_factory=set)


class MarketWebSocketGateway:
    def __init__(self) -> None:
        self.allowed_timeframes = load_allowed_timeframes()
        self.redis: aioredis.Redis | None = None
        self.clients: set[ClientSession] = set()

    async def connect_redis(self) -> None:
        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        await self.redis.ping()
        logger.info("Connected to Memurai at %s", REDIS_URL)

    async def _get_active_symbols(self) -> set[str]:
        assert self.redis is not None
        raw_map = await self.redis.hgetall("symbols:active")
        active: set[str] = set()
        for ticker, meta_json in raw_map.items():
            try:
                meta = json.loads(meta_json)
                if meta.get("is_active") and not meta.get("delisted"):
                    active.add(ticker.upper())
            except json.JSONDecodeError:
                continue
        return active

    async def _send_json(self, ws: ServerConnection, payload: dict) -> None:
        try:
            await ws.send(json.dumps(payload))
        except ConnectionClosed:
            pass

    async def _send_initial_snapshots(
        self, session: ClientSession, symbols: list[str], timeframes: set[str]
    ) -> None:
        assert self.redis is not None
        if not symbols:
            return

        # 1. Send latest cached quotes for subscribed symbols
        quotes = await self.redis.hmget("quotes:latest", symbols)
        for raw_quote in quotes:
            if raw_quote:
                await self._send_json(
                    session.ws,
                    {"type": "quote", "data": json.loads(raw_quote)},
                )

        # 2. Send active unclosed candle snapshots for requested timeframes
        for ticker in symbols:
            for tf in timeframes:
                if tf == "1s":
                    latest_1s = await self.redis.zrange(f"candles:1s:{ticker}", -1, -1)
                    if latest_1s:
                        await self._send_json(
                            session.ws,
                            {"type": "tick", "data": json.loads(latest_1s[0])},
                        )
                else:
                    live_bar = await self.redis.get(f"candles:live:{ticker}:{tf}")
                    if live_bar:
                        await self._send_json(
                            session.ws,
                            {"type": "tick", "data": json.loads(live_bar)},
                        )

    async def handle_client(self, ws: ServerConnection) -> None:
        path = getattr(getattr(ws, "request", None), "path", "/ws/market")
        if path not in ("/ws/market", "/ws/market/", "/"):
            await ws.close(code=1008, reason="Invalid WebSocket path. Use /ws/market")
            return

        session = ClientSession(ws=ws)
        self.clients.add(session)
        logger.info("Client connected (%s). Active clients: %d", ws.remote_address, len(self.clients))

        await self._send_json(
            ws,
            {
                "type": "welcome",
                "message": "Connected to market WebSocket gateway",
                "allowed_timeframes": sorted(self.allowed_timeframes),
            },
        )

        try:
            async for raw_msg in ws:
                try:
                    msg = json.loads(raw_msg)
                except json.JSONDecodeError:
                    await self._send_json(ws, {"type": "error", "detail": "Invalid JSON payload"})
                    continue

                action = (msg.get("action") or "").lower()

                if action == "ping":
                    await self._send_json(ws, {"type": "pong", "ts": int(time.time() * 1000)})

                elif action == "subscribe":
                    req_symbols = [str(s).strip().upper() for s in msg.get("symbols", []) if str(s).strip()]
                    req_tfs = [str(tf).strip() for tf in msg.get("timeframes", []) if str(tf).strip()]

                    active_symbols = await self._get_active_symbols()
                    valid_symbols = [s for s in req_symbols if s in active_symbols]
                    invalid_symbols = [s for s in req_symbols if s not in active_symbols]

                    if req_tfs:
                        valid_tfs = {tf for tf in req_tfs if tf in self.allowed_timeframes}
                    else:
                        valid_tfs = set(self.allowed_timeframes)

                    session.symbols.update(valid_symbols)
                    session.timeframes.update(valid_tfs)

                    await self._send_json(
                        ws,
                        {
                            "type": "subscribed",
                            "symbols": sorted(session.symbols),
                            "timeframes": sorted(session.timeframes),
                            "ignored_symbols": invalid_symbols,
                        },
                    )
                    await self._send_initial_snapshots(session, valid_symbols, valid_tfs)

                elif action == "unsubscribe":
                    rem_symbols = {str(s).strip().upper() for s in msg.get("symbols", []) if str(s).strip()}
                    session.symbols.difference_update(rem_symbols)
                    await self._send_json(
                        ws,
                        {
                            "type": "unsubscribed",
                            "symbols": sorted(session.symbols),
                        },
                    )

                else:
                    await self._send_json(
                        ws,
                        {
                            "type": "error",
                            "detail": "Unsupported action. Use 'subscribe', 'unsubscribe', or 'ping'.",
                        },
                    )
        except ConnectionClosed:
            pass
        finally:
            self.clients.discard(session)
            logger.info("Client disconnected (%s). Active clients: %d", ws.remote_address, len(self.clients))

    async def redis_fanout_loop(self) -> None:
        assert self.redis is not None
        backoff = 1

        while True:
            pubsub = self.redis.pubsub()
            try:
                await pubsub.psubscribe("market:ticks:*")
                logger.info("Subscribed to Memurai Pub/Sub pattern 'market:ticks:*'")
                backoff = 1

                async for message in pubsub.listen():
                    if message.get("type") != "pmessage":
                        continue
                    if not self.clients:
                        continue

                    raw_data = message.get("data")
                    if not raw_data:
                        continue

                    tick = json.loads(raw_data)
                    ticker = tick.get("symbol")
                    tf = tick.get("timeframe")
                    envelope = json.dumps({"type": "tick", "data": tick})

                    dead_clients: list[ClientSession] = []
                    for client in list(self.clients):
                        if ticker in client.symbols and (not client.timeframes or tf in client.timeframes):
                            try:
                                await client.ws.send(envelope)
                            except ConnectionClosed:
                                dead_clients.append(client)

                    for dead in dead_clients:
                        self.clients.discard(dead)

            except Exception as exc:
                logger.warning("Pub/Sub fanout error (%s). Reconnecting in %ds...", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 15)
            finally:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass

    async def serve_forever(self) -> None:
        await self.connect_redis()
        fanout_task = asyncio.create_task(self.redis_fanout_loop())
        try:
            async with websockets.serve(self.handle_client, WS_HOST, WS_PORT, ping_interval=20, ping_timeout=20):
                logger.info("WebSocket Gateway listening on ws://%s:%d/ws/market", WS_HOST, WS_PORT)
                await asyncio.Future()
        finally:
            fanout_task.cancel()


async def main() -> None:
    gateway = MarketWebSocketGateway()
    await gateway.serve_forever()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())