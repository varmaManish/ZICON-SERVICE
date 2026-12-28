"""One WebSocket connection: validation, quotas, conflated outbox."""
import asyncio
import json
import re
import time
from collections import deque

from poller.gateway import auth
from poller.gateway.quota import subs_key, try_subscribe

MAX_MESSAGE_BYTES = 4096
MAX_STREAMS_PER_REQUEST = 50
STREAM_RE = re.compile(r"^([A-Z0-9]{2,20})@(1s|1m|3m|5m|15m|30m|1h|2h|4h|ticker)$")
SUBS_TTL = 90
LIVE_FIELDS = ("open", "high", "low", "close", "volume")


class Session:
    def __init__(self, hub, redis, ticket: dict, conn_id: str, send, close):
        self.hub, self.redis = hub, redis
        self.ticket, self.conn_id = ticket, conn_id
        self.user_id = ticket["user_id"]
        self.limits = ticket["limits"]
        self._send, self._close = send, close
        self.streams: set[str] = set()
        self.last_pong = time.monotonic()
        self._outbox: deque[dict] = deque()  # entries: {"stream", "data"}
        self._open_entry: dict[str, dict] = {}
        self._quotes: dict[str, dict] = {}
        self._closing = False

    # ---- transport wrappers -----------------------------------------------------
    async def send(self, msg: dict):
        await self._send(msg)

    async def close(self, code: int, reason: str = ""):
        if self._closing:
            return
        self._closing = True
        await self._close(code, reason)

    async def error(self, code: str, message: str):
        await self.send({"type": "ERROR", "code": code, "message": message})

    # ---- inbound ----------------------------------------------------------------
    async def handle(self, raw):
        if isinstance(raw, bytes) or len(raw) > MAX_MESSAGE_BYTES:
            return await self.error("BAD_MESSAGE", "Message too large or not text.")
        try:
            msg = json.loads(raw)
        except ValueError:
            return await self.error("BAD_MESSAGE", "Invalid JSON.")
        if not isinstance(msg, dict):
            return await self.error("BAD_MESSAGE", "Expected a JSON object.")
        action = msg.get("action")
        if action == "PONG":
            return await self.pong()
        if action not in ("SUBSCRIBE", "UNSUBSCRIBE"):
            return await self.error("BAD_MESSAGE", "Unknown action.")
        streams = msg.get("streams")
        if (not isinstance(streams, list) or not streams or len(streams) > MAX_STREAMS_PER_REQUEST
                or not all(isinstance(s, str) for s in streams)):
            return await self.error("BAD_MESSAGE", "streams must be a non-empty list of strings.")
        streams = list(dict.fromkeys(streams))
        if action == "SUBSCRIBE":
            await self.subscribe(streams)
        else:
            await self.unsubscribe(streams)

    async def pong(self):
        self.last_pong = time.monotonic()
        await auth.touch_connection(self.redis, self.user_id, self.conn_id)
        for kind in ("kline", "quote"):  # a crashed tab stops ponging, so its quota expires
            await self.redis.expire(subs_key(kind, self.user_id, self.conn_id), SUBS_TTL)

    # ---- subscribe ----------------------------------------------------------------
    async def _validate(self, stream: str) -> tuple[str, str] | None:
        """Returns (kind, error_code) problems via error(); or None when valid."""
        m = STREAM_RE.match(stream)
        if not m:
            await self.error("UNKNOWN_STREAM", f"Unknown stream {stream}.")
            return None
        sym, kind = m.groups()
        raw = await self.redis.hget("symbols:active", sym)
        if raw is None:
            await self.error("UNKNOWN_STREAM", f"Unknown symbol {sym}.")
            return None
        state = json.loads(raw)
        if state.get("delisted"):
            await self.error("SYMBOL_DELISTED", f"{sym} is delisted.")
            return None
        if not state.get("is_active"):
            await self.error("SYMBOL_INACTIVE", f"{sym} is not active.")
            return None
        if kind != "ticker" and kind not in self.limits["timeframes"]:
            await self.error("TIMEFRAME_NOT_ALLOWED", f"Timeframe {kind} is not available on your plan.")
            return None
        return ("quote" if kind == "ticker" else "kline", "")

    async def subscribe(self, streams: list[str]):
        groups: dict[str, list[str]] = {"kline": [], "quote": []}
        for s in streams:
            v = await self._validate(s)
            if v is None:
                return
            groups[v[0]].append(s)

        others = await auth.live_connections(self.redis, self.user_id, self.conn_id)
        limit_for = {"kline": self.limits["max_streams"], "quote": self.limits["max_quote_streams"]}
        accepted: list[str] = []
        for kind, items in groups.items():
            if not items:
                continue
            ok = await try_subscribe(
                self.redis, kind, self.user_id, self.conn_id, others, items, limit_for[kind], SUBS_TTL)
            if not ok:
                noun = "live streams" if kind == "kline" else "watchlist quote streams"
                for s in accepted:  # roll back the other kind from this request
                    await self._drop(s)
                return await self.error(
                    "TIER_LIMIT_EXCEEDED",
                    f"{self.ticket.get('tier', 'Your')} tier allows max {limit_for[kind]} {noun}.")
            accepted += items

        for s in accepted:
            if s not in self.streams:
                self.streams.add(s)
                await self.hub.add_stream(self, s)
        await self.send({"type": "SUBSCRIBED", "streams": streams})
        for s in accepted:
            await self._snapshot(s)

    async def unsubscribe(self, streams: list[str]):
        for s in streams:
            await self._drop(s)
        await self.send({"type": "UNSUBSCRIBED", "streams": streams})

    async def _drop(self, stream: str):
        m = STREAM_RE.match(stream)
        if not m:
            return
        kind = "quote" if m.group(2) == "ticker" else "kline"
        await self.redis.srem(subs_key(kind, self.user_id, self.conn_id), stream)
        if stream in self.streams:
            self.streams.discard(stream)
            await self.hub.remove_stream(self, stream)
        self._open_entry.pop(stream, None)

    async def _snapshot(self, stream: str):
        sym, kind = stream.split("@")
        if kind == "ticker":
            q = await self.redis.hgetall(f"quote:{sym}")
            if q:
                await self.send({"type": "QUOTE_UPDATE", "data": [_quote(sym, q)]})
            return
        h = await self.redis.hgetall(f"candle:live:{sym}:{kind}")
        if h and "open_time" in h:
            await self.send({"type": "CANDLE_UPDATE", "data": {
                "symbol": sym, "exchange": "BINANCE", "timeframe": kind,
                "open_time": int(h["open_time"]), **{f: h[f] for f in LIVE_FIELDS},
                "is_closed": h.get("is_closed") == "1",
                "event_time_ms": int(h.get("event_time_ms", 0))}})

    # ---- outbound (conflated) ------------------------------------------------------
    def on_tick(self, stream: str, tick: dict):
        entry = self._open_entry.get(stream)
        if entry is not None and entry["data"]["open_time"] == tick["open_time"]:
            entry["data"] = tick  # conflate: newest tick of the same bar replaces the pending one
            if tick["is_closed"]:
                del self._open_entry[stream]  # a closed bar is final and stays queued
            return
        entry = {"stream": stream, "data": tick}
        self._outbox.append(entry)
        if tick["is_closed"]:
            self._open_entry.pop(stream, None)
        else:
            self._open_entry[stream] = entry
        if len(self._outbox) > self.hub.max_outbox:  # slow client: bounded queue, then drop it
            asyncio.get_running_loop().create_task(self.close(1008, "slow consumer"))

    def on_quote(self, quote: dict):
        self._quotes[quote["symbol"]] = quote

    async def flush(self):
        """Send everything queued (call ~4x/s)."""
        while self._outbox:
            entry = self._outbox.popleft()
            if self._open_entry.get(entry["stream"]) is entry:
                del self._open_entry[entry["stream"]]
            await self.send({"type": "CANDLE_UPDATE", "data": entry["data"]})

    async def flush_quotes(self):
        """One batched QUOTE_UPDATE per call (call 1x/s)."""
        if not self._quotes:
            return
        batch, self._quotes = list(self._quotes.values()), {}
        await self.send({"type": "QUOTE_UPDATE", "data": [_quote(q["symbol"], q) for q in batch]})

    # ---- teardown ---------------------------------------------------------------------
    async def cleanup(self):
        for s in list(self.streams):
            await self.hub.remove_stream(self, s)
        self.streams.clear()
        await self.redis.delete(subs_key("kline", self.user_id, self.conn_id),
                                subs_key("quote", self.user_id, self.conn_id))
        await self.redis.zrem(f"ws:conns:{self.user_id}", self.conn_id)


def _quote(symbol: str, q: dict) -> dict:
    return {"symbol": symbol, "last": q.get("last"), "change_pct": q.get("change_pct"),
            "high24": q.get("high24"), "low24": q.get("low24"),
            "volume24": q.get("volume24"), "ts": int(q["ts"]) if q.get("ts") else None}
