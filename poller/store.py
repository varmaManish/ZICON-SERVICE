"""Redis writes per docs/00-contract.md. Open bars live only in Redis."""
import json

CLOSED_TTL = 30
QUOTE_TTL = 120
BAR_FIELDS = ("open_time", "open", "high", "low", "close", "volume")


class RedisStore:
    def __init__(self, redis):
        self.redis = redis
        self._last_event: dict[tuple, int] = {}

    async def apply_tick(self, tick: dict) -> bool:
        """Write live bar + publish. Returns False if the tick is older than the last seen."""
        sym, tf, ot = tick["symbol"], tick["timeframe"], tick["open_time"]
        key = (sym, tf, ot)
        if tick["event_time_ms"] < self._last_event.get(key, 0):
            return False
        self._last_event[key] = tick["event_time_ms"]
        if len(self._last_event) > 5000:  # bound memory: drop oldest bars
            for k in sorted(self._last_event, key=lambda k: k[2])[:2500]:
                del self._last_event[k]

        mapping = {f: str(tick[f]) for f in BAR_FIELDS}
        mapping["event_time_ms"] = str(tick["event_time_ms"])
        mapping["is_closed"] = "1" if tick["is_closed"] else "0"
        pipe = self.redis.pipeline()
        if tick["is_closed"]:
            # closed handoff BEFORE the DB flush; live hash is never deleted
            pipe.hset(f"candle:closed:{sym}:{tf}", mapping=mapping)
            pipe.expire(f"candle:closed:{sym}:{tf}", CLOSED_TTL)
        pipe.hset(f"candle:live:{sym}:{tf}", mapping=mapping)
        pipe.publish(f"market:ticks:{sym}:{tf}", json.dumps(tick))
        await pipe.execute()
        return True

    async def push_1s(self, symbol: str, bar: dict, cap: int = 3600):
        key = f"candle:1s:{symbol}"
        items = [json.loads(x) for x in await self.redis.lrange(key, 0, -1)]
        if any(i["open_time"] == bar["open_time"] for i in items):
            return
        pipe = self.redis.pipeline()
        pipe.lpush(key, json.dumps(bar))
        pipe.ltrim(key, 0, cap - 1)
        await pipe.execute()

    async def seed_1s(self, symbol: str, bars: list[dict], cap: int = 3600):
        """Replace the ring with backfilled bars (newest first), keeping at most `cap`."""
        key = f"candle:1s:{symbol}"
        newest = sorted({b["open_time"]: b for b in bars}.values(),
                        key=lambda b: b["open_time"], reverse=True)[:cap]
        pipe = self.redis.pipeline()
        pipe.delete(key)
        if newest:
            pipe.rpush(key, *[json.dumps(b) for b in newest])
        await pipe.execute()

    async def set_quote(self, symbol: str, quote: dict):
        pipe = self.redis.pipeline()
        pipe.hset(f"quote:{symbol}", mapping={k: str(v) for k, v in quote.items()})
        pipe.expire(f"quote:{symbol}", QUOTE_TTL)
        pipe.publish("market:quotes", json.dumps({"symbol": symbol, **quote}))  # gateway fan-out
        await pipe.execute()

    async def heartbeat(self, symbol: str, tf: str, ms: int):
        await self.redis.set(f"ingestor:heartbeat:{symbol}:{tf}", ms, ex=60)
