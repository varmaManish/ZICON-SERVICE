"""Sliding-window REST weight limiter (Binance: 6000 weight/min, 418 bans, Retry-After)."""
import asyncio
import time
from collections import deque


class WeightLimiter:
    def __init__(self, max_weight=1200, window=60.0, now=time.monotonic, sleep=asyncio.sleep):
        self.max_weight = max_weight
        self.window = window
        self._now = now
        self._sleep = sleep
        self._events: deque[tuple[float, int]] = deque()
        self._banned_until = 0.0
        self._lock = asyncio.Lock()

    def _prune(self):
        cutoff = self._now() - self.window
        while self._events and self._events[0][0] <= cutoff:
            self._events.popleft()

    def _used(self) -> int:
        return sum(w for _, w in self._events)

    def ban_for(self, seconds: float):
        self._banned_until = max(self._banned_until, self._now() + seconds)

    def observe_used_weight(self, used: int):
        """Sync with X-MBX-USED-WEIGHT: record the gap between server and local view."""
        self._prune()
        gap = used - self._used()
        if gap > 0:
            self._events.append((self._now(), gap))

    async def acquire(self, weight: int = 1):
        async with self._lock:
            while True:
                wait = self._banned_until - self._now()
                if wait > 0:
                    await self._sleep(wait)
                    continue
                self._prune()
                if self._used() + weight <= self.max_weight or not self._events:
                    self._events.append((self._now(), weight))
                    return
                await self._sleep(max(self._events[0][0] + self.window - self._now(), 0.01))
