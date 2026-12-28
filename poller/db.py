"""Postgres access: role poller_rw (SELECT symbol; INSERT/UPDATE/SELECT candle; no DELETE)."""
from datetime import datetime, timezone
from decimal import Decimal

UPSERT_SQL = """
INSERT INTO candle (symbol_id, timeframe, open_time, open, high, low, close, volume)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (symbol_id, timeframe, open_time) DO UPDATE SET
  open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
  close = EXCLUDED.close, volume = EXCLUDED.volume
"""


def to_rows(bars: list[dict], symbol_ids: dict[str, int]) -> list[tuple]:
    rows = []
    for b in bars:
        sid = symbol_ids.get(b["symbol"])
        if sid is None:
            continue
        rows.append((
            sid, b["timeframe"], datetime.fromtimestamp(b["open_time"], timezone.utc),
            Decimal(b["open"]), Decimal(b["high"]), Decimal(b["low"]),
            Decimal(b["close"]), Decimal(b["volume"]),
        ))
    return rows


class Database:
    def __init__(self, pool):
        self.pool = pool

    @classmethod
    async def connect(cls, dsn: str):
        import asyncpg
        return cls(await asyncpg.create_pool(dsn, min_size=1, max_size=3))

    async def load_symbols(self) -> dict[str, int]:
        """Active, non-delisted tickers -> id."""
        async with self.pool.acquire() as c:
            rows = await c.fetch(
                "SELECT id, ticker FROM symbol WHERE is_active AND delisted_at IS NULL")
        return {r["ticker"]: r["id"] for r in rows}

    async def upsert_candles(self, bars: list[dict], symbol_ids: dict[str, int]) -> int:
        rows = to_rows(bars, symbol_ids)
        if rows:
            async with self.pool.acquire() as c:
                await c.executemany(UPSERT_SQL, rows)
        return len(rows)

    async def first_open_time(self, symbol_id: int, timeframe: str) -> int | None:
        async with self.pool.acquire() as c:
            v = await c.fetchval(
                "SELECT min(open_time) FROM candle WHERE symbol_id=$1 AND timeframe=$2",
                symbol_id, timeframe)
        return int(v.timestamp()) if v else None

    async def last_open_time(self, symbol_id: int, timeframe: str) -> int | None:
        async with self.pool.acquire() as c:
            v = await c.fetchval(
                "SELECT max(open_time) FROM candle WHERE symbol_id=$1 AND timeframe=$2",
                symbol_id, timeframe)
        return int(v.timestamp()) if v else None
