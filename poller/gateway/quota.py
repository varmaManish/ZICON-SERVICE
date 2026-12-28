"""Atomic per-user stream quota.

Quota = number of DISTINCT streams across the user's live connections. The check and the SADD
run inside one Lua script so two tabs (or two gateway processes) can never both pass the check.
"""

SUBSCRIBE_LUA = """
local limit = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local seen, mine = {}, {}
local count = 0
for i = 1, #KEYS do
  local members = redis.call('SMEMBERS', KEYS[i])
  for _, m in ipairs(members) do
    if i == 1 then mine[m] = true end
    if not seen[m] then seen[m] = true; count = count + 1 end
  end
end
local toadd = {}
for i = 3, #ARGV do
  local s = ARGV[i]
  if not seen[s] then seen[s] = true; count = count + 1 end
  if not mine[s] then mine[s] = true; toadd[#toadd + 1] = s end
end
if count > limit then return 0 end
for _, s in ipairs(toadd) do redis.call('SADD', KEYS[1], s) end
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('EXPIRE', KEYS[1], ttl) end
return 1
"""


def subs_key(kind: str, user_id: str, conn_id: str) -> str:
    return f"ws:{kind}_subs:{user_id}:{conn_id}"


async def try_subscribe(redis, kind, user_id, conn_id, other_conn_ids, streams, limit, ttl=90) -> bool:
    keys = [subs_key(kind, user_id, conn_id)] + [subs_key(kind, user_id, c) for c in other_conn_ids]
    return bool(await redis.eval(SUBSCRIBE_LUA, len(keys), *keys, limit, ttl, *streams))
