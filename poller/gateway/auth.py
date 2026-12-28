"""Ticket consumption, origin check and the per-user connection cap."""
import json
import re
import time

CONN_TTL = 90
_TICKET_RE = re.compile(r"^[A-Za-z0-9-]{8,64}$")


class ConnectionCapExceeded(Exception):
    pass


async def consume_ticket(redis, ticket: str | None) -> dict | None:
    """Atomic single-use read (GETDEL). Returns the ticket payload or None."""
    if not ticket or not _TICKET_RE.match(ticket):
        return None
    raw = await redis.getdel(f"ws_ticket:{ticket}")
    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(payload, dict) or "user_id" not in payload or "limits" not in payload:
        return None
    return payload


def origin_allowed(origin: str | None, allowed: list[str]) -> bool:
    if "*" in allowed:
        return True
    return origin is not None and origin in allowed


# prune stale entries, enforce the cap and add — in one atomic step (two gateway processes safe)
_REGISTER = """
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[1] - ARGV[3])
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[4]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3] * 2)
return 1
"""


async def register_connection(redis, user_id: str, conn_id: str, cap: int = 3):
    ok = await redis.eval(_REGISTER, 1, f"ws:conns:{user_id}", time.time(), conn_id, CONN_TTL, cap)
    if not ok:
        raise ConnectionCapExceeded(user_id)


async def touch_connection(redis, user_id: str, conn_id: str):
    await redis.zadd(f"ws:conns:{user_id}", {conn_id: time.time()})


async def live_connections(redis, user_id: str, exclude: str) -> list[str]:
    cutoff = time.time() - CONN_TTL
    ids = await redis.zrangebyscore(f"ws:conns:{user_id}", cutoff, "+inf")
    return [c for c in ids if c != exclude]
