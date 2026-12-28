"""Leader lock `ingestor:leader` (SET NX EX, renewed only by the holder)."""

KEY = "ingestor:leader"

_RENEW = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('expire', KEYS[1], ARGV[2])
end
return 0
"""


class Leader:
    def __init__(self, redis, node_id: str, ttl: int = 15):
        self.redis, self.node_id, self.ttl = redis, node_id, ttl

    async def try_acquire(self) -> bool:
        return bool(await self.redis.set(KEY, self.node_id, nx=True, ex=self.ttl))

    async def renew(self) -> bool:
        return bool(await self.redis.eval(_RENEW, 1, KEY, self.node_id, self.ttl))
