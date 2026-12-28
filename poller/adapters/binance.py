"""Binance adapter: REST backfill + payload normalisation (contracts/tick.schema.json)."""
import time

KLINES_PATH = "/api/v3/klines"


class RestBanned(Exception):
    """HTTP 418/429 from Binance; limiter has been told to back off."""


class BinanceRest:
    def __init__(self, base_url: str, http, limiter):
        self.base_url, self.http, self.limiter = base_url.rstrip("/"), http, limiter

    async def _klines(self, symbol, interval, start_ms, end_ms, limit):
        params = {"symbol": symbol, "interval": interval, "limit": limit, "startTime": start_ms}
        if end_ms:
            params["endTime"] = end_ms
        await self.limiter.acquire(2)  # klines request weight is 2
        status, headers, body = await self.http.get(self.base_url + KLINES_PATH, params)
        used = headers.get("X-MBX-USED-WEIGHT-1M") or headers.get("X-MBX-USED-WEIGHT")
        if used:
            self.limiter.observe_used_weight(int(used))
        if status in (418, 429):
            self.limiter.ban_for(float(headers.get("Retry-After", 60)))
            raise RestBanned(f"HTTP {status}")
        if status != 200:
            raise RuntimeError(f"Binance klines HTTP {status}")
        return body

    async def backfill(self, symbol, interval, start_ms, end_ms=None, page=1000, now_ms=None):
        """Idempotent paginated fetch of CLOSED bars as canonical ticks."""
        now_ms = now_ms or int(time.time() * 1000)
        out, cursor = [], start_ms
        while True:
            rows = await self._klines(symbol, interval, cursor, end_ms, page)
            out.extend(normalize_rest_kline(symbol, interval, r) for r in rows if r[6] <= now_ms)
            if len(rows) < page:
                break
            cursor = rows[-1][0] + 1
        return out


def normalize_mini_ticker(msg: dict) -> dict:
    """<symbol>@miniTicker -> quote hash fields (change_pct from the 24h open)."""
    last, open24 = float(msg["c"]), float(msg["o"])
    pct = ((last - open24) / open24 * 100) if open24 else 0.0
    return {
        "last": msg["c"], "change_pct": f"{pct:.2f}", "high24": msg["h"], "low24": msg["l"],
        "volume24": msg["v"], "ts": msg["E"],
    }


def normalize_ws_kline(msg: dict) -> dict:
    k = msg["k"]
    return {
        "symbol": k["s"], "exchange": "BINANCE", "timeframe": k["i"],
        "open_time": k["t"] // 1000,
        "open": k["o"], "high": k["h"], "low": k["l"], "close": k["c"],
        "volume": k["v"], "is_closed": bool(k["x"]), "event_time_ms": msg["E"],
    }


def normalize_rest_kline(symbol: str, timeframe: str, row: list) -> dict:
    return {
        "symbol": symbol, "exchange": "BINANCE", "timeframe": timeframe,
        "open_time": row[0] // 1000,
        "open": row[1], "high": row[2], "low": row[3], "close": row[4],
        "volume": row[5], "is_closed": True, "event_time_ms": row[6],
    }
