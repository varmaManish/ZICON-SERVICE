"""Process-wide fan-out: one Redis subscriber, ref-counted per channel, stream -> sessions."""
import asyncio
import json
import logging
from collections import defaultdict

log = logging.getLogger("gateway.hub")

KICK_CLOSE = 4010  # tier changed: client must fetch a new ticket


class Hub:
    def __init__(self, redis, max_outbox: int = 2000):
        self.redis = redis
        self.max_outbox = max_outbox
        self.subscribers: dict[str, set] = defaultdict(set)
        self.by_user: dict[str, set] = defaultdict(set)
        self._refs: dict[str, int] = defaultdict(int)
        self._pubsub = None
        self._running = False

    # ---- registry ---------------------------------------------------------
    def register(self, session):
        self.by_user[session.user_id].add(session)

    def unregister(self, session):
        self.by_user[session.user_id].discard(session)
        if not self.by_user[session.user_id]:
            del self.by_user[session.user_id]

    @staticmethod
    def channel_for(stream: str) -> str:
        sym, kind = stream.split("@")
        return "market:quotes" if kind == "ticker" else f"market:ticks:{sym}:{kind}"

    async def _ps(self):
        if self._pubsub is None:
            self._pubsub = self.redis.pubsub()
            await self._pubsub.subscribe("gateway:control")
        return self._pubsub

    async def add_stream(self, session, stream: str):
        self.subscribers[stream].add(session)
        ch = self.channel_for(stream)
        self._refs[ch] += 1
        if self._refs[ch] == 1:
            await (await self._ps()).subscribe(ch)

    async def remove_stream(self, session, stream: str):
        subs = self.subscribers.get(stream)
        if not subs or session not in subs:
            return
        subs.discard(session)
        if not subs:
            del self.subscribers[stream]
        ch = self.channel_for(stream)
        self._refs[ch] -= 1
        if self._refs[ch] <= 0:
            del self._refs[ch]
            await (await self._ps()).unsubscribe(ch)

    # ---- dispatch -------------------------------------------------------------
    def on_tick(self, symbol: str, tf: str, tick: dict):
        for s in list(self.subscribers.get(f"{symbol}@{tf}", ())):
            s.on_tick(f"{symbol}@{tf}", tick)

    def on_quote(self, quote: dict):
        for s in list(self.subscribers.get(f"{quote['symbol']}@ticker", ())):
            s.on_quote(quote)

    async def handle_control(self, raw):
        try:
            cmd = json.loads(raw)
        except ValueError:
            return
        if cmd.get("cmd") == "KICK":
            for s in list(self.by_user.get(cmd.get("user_id"), ())):
                await s.close(KICK_CLOSE, cmd.get("reason", "KICKED"))

    async def shutdown(self):
        """SIGTERM: tell every client to reconnect (with jitter), then close 1012."""
        self._running = False
        sessions = [s for group in self.by_user.values() for s in group]
        for s in sessions:
            try:
                await s.send({"type": "SERVER_RESTART", "retry_after_ms": 2000})
                await s.close(1012, "service restart")
            except Exception:
                log.debug("shutdown notify failed", exc_info=True)

    # ---- reader loop ------------------------------------------------------------
    async def run(self):
        ps = await self._ps()
        self._running = True
        while self._running:
            msg = await ps.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if not msg:
                continue
            try:
                ch, data = msg["channel"], msg["data"]
                if ch == "gateway:control":
                    await self.handle_control(data)
                elif ch == "market:quotes":
                    self.on_quote(json.loads(data))
                elif ch.startswith("market:ticks:"):
                    _, _, sym, tf = ch.split(":")
                    self.on_tick(sym, tf, json.loads(data))
            except Exception:
                log.exception("dispatch failed")
