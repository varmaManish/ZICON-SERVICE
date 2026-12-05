import asyncio
import json
import logging
import sys
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import jsonschema
import psycopg
import redis.asyncio as aioredis
import websockets
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("market-poller")

CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "../trading-view-alternative-Api/contracts")).resolve()
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
BINANCE_REST_URL = os.getenv("BINANCE_REST_URL", "https://api.binance.com")
BINANCE_WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream")

PG_DSN = (
    f"dbname={os.environ['POSTGRES_DB']} "
    f"user={os.environ['POSTGRES_USER']} "
    f"password={os.environ['POSTGRES_PASSWORD']} "
    f"host={os.environ['POSTGRES_HOST']} "
    f"port={os.environ['POSTGRES_PORT']}"
)

TIMEFRAME_MS = {
    "1s": 1_000,
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
}


def load_contracts() -> tuple[dict, dict]:
    with (CONTRACTS_DIR / "retention.json").open("r", encoding="utf-8") as f:
        retention = json.load(f)
    with (CONTRACTS_DIR / "tick.schema.json").open("r", encoding="utf-8") as f:
        tick_schema = json.load(f)
    return retention, tick_schema


def fmt_dec(val: str | Decimal) -> str:
    d = val if isinstance(val, Decimal) else Decimal(str(val))
    normalized = d.normalize()
    text = f"{normalized:f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text if text else "0"


class MarketPoller:
    def __init__(self) -> None:
        self.retention, self.tick_schema = load_contracts()
        self.validator = jsonschema.Draft202012Validator(self.tick_schema)
        self.stored_timeframes: list[str] = self.retention["stored_timeframes"]
        self.retention_hours: int = int(self.retention["retention_hours"])
        self.ring_1s_max_bars: int = int(self.retention["ring_1s_max_bars"])

        self.redis: aioredis.Redis | None = None
        self.pg_conn: psycopg.AsyncConnection | None = None
        self.symbol_id_map: dict[str, int] = {}
        self.upsert_sql: str = ""
        self.has_is_closed_col: bool = False
        self.active_1s_bars: dict[str, dict] = {}

    async def connect(self) -> None:
        self.redis = aioredis.from_url(REDIS_URL, decode_responses=True)
        await self.redis.ping()
        self.pg_conn = await psycopg.AsyncConnection.connect(PG_DSN, autocommit=True)
        await self._introspect_db()

    async def _introspect_db(self) -> None:
        assert self.pg_conn is not None
        async with self.pg_conn.cursor() as cur:
            await cur.execute(
                "SELECT id, ticker FROM market_symbol WHERE is_active = TRUE AND delisted_at IS NULL;"
            )
            rows = await cur.fetchall()
            self.symbol_id_map = {ticker: sym_id for sym_id, ticker in rows}

            await cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'market_candle';
                """
            )
            cols = {row[0] for row in await cur.fetchall()}

        self.has_is_closed_col = "is_closed" in cols
        insert_cols = ["symbol_id", "timeframe", "open_time", "open", "high", "low", "close", "volume"]
        update_sets = [
            "open = EXCLUDED.open",
            "high = EXCLUDED.high",
            "low = EXCLUDED.low",
            "close = EXCLUDED.close",
            "volume = EXCLUDED.volume",
        ]

        if self.has_is_closed_col:
            insert_cols.append("is_closed")
            update_sets.append("is_closed = EXCLUDED.is_closed")
        if "created_at" in cols:
            insert_cols.append("created_at")
        if "updated_at" in cols:
            insert_cols.append("updated_at")
            update_sets.append("updated_at = NOW()")

        placeholders = []
        for col in insert_cols:
            if col in ("created_at", "updated_at"):
                placeholders.append("NOW()")
            else:
                placeholders.append("%s")

        self.upsert_sql = f"""
            INSERT INTO market_candle ({", ".join(insert_cols)})
            VALUES ({", ".join(placeholders)})
            ON CONFLICT (symbol_id, timeframe, open_time)
            DO UPDATE SET {", ".join(update_sets)};
        """
        logger.info("Loaded %d active symbols from PostgreSQL: %s", len(self.symbol_id_map), list(self.symbol_id_map))

    def validate_tick(self, tick: dict) -> None:
        self.validator.validate(tick)

    async def upsert_candle_db(self, tick: dict) -> None:
        assert self.pg_conn is not None
        symbol_id = self.symbol_id_map.get(tick["symbol"])
        if symbol_id is None:
            return

        open_time_dt = datetime.fromtimestamp(tick["open_time"] / 1000, tz=timezone.utc)

        params: list = [
            symbol_id,
            tick["timeframe"],
            open_time_dt,
            Decimal(tick["open"]),
            Decimal(tick["high"]),
            Decimal(tick["low"]),
            Decimal(tick["close"]),
            Decimal(tick["volume"]),
        ]
        if self.has_is_closed_col:
            params.append(tick["is_closed"])

        async with self.pg_conn.cursor() as cur:
            await cur.execute(self.upsert_sql, params)

    async def backfill_history(self) -> None:
        retention_ms = self.retention_hours * 3_600_000
        now_ms = int(time.time() * 1000)

        async with httpx.AsyncClient(base_url=BINANCE_REST_URL, timeout=15.0) as client:
            for ticker in self.symbol_id_map:
                for tf in self.stored_timeframes:
                    tf_ms = TIMEFRAME_MS[tf]
                    limit = min(1000, max(5, (retention_ms // tf_ms) + 2))
                    resp = await client.get(
                        "/api/v3/klines",
                        params={"symbol": ticker, "interval": tf, "limit": limit},
                    )
                    resp.raise_for_status()
                    klines = resp.json()

                    written = 0
                    for k in klines:
                        open_time = int(k[0])
                        close_time = int(k[6])
                        is_closed = close_time < now_ms
                        tick = {
                            "symbol": ticker,
                            "exchange": "BINANCE",
                            "timeframe": tf,
                            "open_time": open_time,
                            "open": fmt_dec(k[1]),
                            "high": fmt_dec(k[2]),
                            "low": fmt_dec(k[3]),
                            "close": fmt_dec(k[4]),
                            "volume": fmt_dec(k[5]),
                            "is_closed": is_closed,
                            "event_time_ms": now_ms,
                        }
                        self.validate_tick(tick)
                        if is_closed:
                            await self.upsert_candle_db(tick)
                            written += 1
                        else:
                            assert self.redis is not None
                            await self.redis.set(
                                f"candles:live:{ticker}:{tf}",
                                json.dumps(tick),
                                ex=max(120, (tf_ms // 1000) * 2),
                            )

                    logger.info("Backfilled %d closed %s bars for %s", written, tf, ticker)

    async def handle_kline_event(self, data: dict) -> None:
        assert self.redis is not None
        k = data["k"]
        ticker = k["s"]
        tf = k["i"]
        if tf not in self.stored_timeframes:
            return

        tick = {
            "symbol": ticker,
            "exchange": "BINANCE",
            "timeframe": tf,
            "open_time": int(k["t"]),
            "open": fmt_dec(k["o"]),
            "high": fmt_dec(k["h"]),
            "low": fmt_dec(k["l"]),
            "close": fmt_dec(k["c"]),
            "volume": fmt_dec(k["v"]),
            "is_closed": bool(k["x"]),
            "event_time_ms": int(data["E"]),
        }
        self.validate_tick(tick)
        payload = json.dumps(tick)

        if tick["is_closed"]:
            recent_key = f"candles:recent:{ticker}:{tf}"
            pipe = self.redis.pipeline()
            pipe.zadd(recent_key, {payload: tick["open_time"]})
            pipe.zremrangebyrank(recent_key, 0, -21)
            pipe.delete(f"candles:live:{ticker}:{tf}")
            pipe.publish(f"market:ticks:{ticker}", payload)
            await pipe.execute()
            await self.upsert_candle_db(tick)
        else:
            ttl = max(120, (TIMEFRAME_MS[tf] // 1000) * 2)
            pipe = self.redis.pipeline()
            pipe.set(f"candles:live:{ticker}:{tf}", payload, ex=ttl)
            pipe.publish(f"market:ticks:{ticker}", payload)
            await pipe.execute()

    async def handle_trade_event(self, data: dict) -> None:
        assert self.redis is not None
        ticker = data["s"]
        price_dec = Decimal(data["p"])
        qty_dec = Decimal(data["q"])
        price_str = fmt_dec(price_dec)
        trade_time_ms = int(data["T"])
        event_time_ms = int(data["E"])
        sec_open_ms = (trade_time_ms // 1000) * 1000

        # Update latest quote hash
        quote_payload = json.dumps(
            {
                "symbol": ticker,
                "exchange": "BINANCE",
                "price": price_str,
                "open_time": sec_open_ms,
                "volume": fmt_dec(qty_dec),
                "event_time_ms": event_time_ms,
                "source": "redis_live",
            }
        )
        await self.redis.hset("quotes:latest", ticker, quote_payload)

        # Synthesize 1s bars into Memurai ring buffer
        current = self.active_1s_bars.get(ticker)
        if current and current["open_time"] < sec_open_ms:
            closed_bar = {
                "symbol": ticker,
                "exchange": "BINANCE",
                "timeframe": "1s",
                "open_time": current["open_time"],
                "open": fmt_dec(current["open"]),
                "high": fmt_dec(current["high"]),
                "low": fmt_dec(current["low"]),
                "close": fmt_dec(current["close"]),
                "volume": fmt_dec(current["volume"]),
                "is_closed": True,
                "event_time_ms": event_time_ms,
            }
            self.validate_tick(closed_bar)
            ring_key = f"candles:1s:{ticker}"
            closed_json = json.dumps(closed_bar)
            pipe = self.redis.pipeline()
            pipe.zadd(ring_key, {closed_json: closed_bar["open_time"]})
            pipe.zremrangebyrank(ring_key, 0, -(self.ring_1s_max_bars + 1))
            pipe.publish(f"market:ticks:{ticker}", closed_json)
            await pipe.execute()
            current = None

        if current is None or current["open_time"] != sec_open_ms:
            current = {
                "open_time": sec_open_ms,
                "open": price_dec,
                "high": price_dec,
                "low": price_dec,
                "close": price_dec,
                "volume": qty_dec,
            }
            self.active_1s_bars[ticker] = current
        else:
            if price_dec > current["high"]:
                current["high"] = price_dec
            if price_dec < current["low"]:
                current["low"] = price_dec
            current["close"] = price_dec
            current["volume"] += qty_dec

        live_1s = {
            "symbol": ticker,
            "exchange": "BINANCE",
            "timeframe": "1s",
            "open_time": current["open_time"],
            "open": fmt_dec(current["open"]),
            "high": fmt_dec(current["high"]),
            "low": fmt_dec(current["low"]),
            "close": fmt_dec(current["close"]),
            "volume": fmt_dec(current["volume"]),
            "is_closed": False,
            "event_time_ms": event_time_ms,
        }
        self.validate_tick(live_1s)
        await self.redis.publish(f"market:ticks:{ticker}", json.dumps(live_1s))

    async def stream_forever(self) -> None:
        streams: list[str] = []
        for ticker in self.symbol_id_map:
            lower = ticker.lower()
            streams.append(f"{lower}@trade")
            for tf in self.stored_timeframes:
                streams.append(f"{lower}@kline_{tf}")

        ws_url = f"{BINANCE_WS_URL}?streams={'/'.join(streams)}"
        backoff = 1

        while True:
            try:
                logger.info("Connecting to Binance WebSocket (%d streams)...", len(streams))
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                    logger.info("Connected to Binance live stream.")
                    backoff = 1
                    async for raw_msg in ws:
                        envelope = json.loads(raw_msg)
                        data = envelope.get("data", envelope)
                        event_type = data.get("e")
                        if event_type == "trade":
                            await self.handle_trade_event(data)
                        elif event_type == "kline":
                            await self.handle_kline_event(data)
            except Exception as exc:
                logger.warning("WebSocket disconnected (%s). Reconnecting in %ds...", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)


async def main() -> None:
    poller = MarketPoller()
    await poller.connect()
    await poller.backfill_history()
    await poller.stream_forever()


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())