"""Closed-bar buffer: dedupes by (symbol, timeframe, open_time), flushed in batches."""


class ClosedBarBuffer:
    def __init__(self):
        self._bars: dict[tuple, dict] = {}

    def __len__(self):
        return len(self._bars)

    def add(self, bar: dict):
        if bar["timeframe"] == "1s":  # 1s is Redis-only, never persisted
            return
        key = (bar["symbol"], bar["timeframe"], bar["open_time"])
        cur = self._bars.get(key)
        if cur is None or bar["event_time_ms"] >= cur["event_time_ms"]:
            self._bars[key] = bar

    def drain(self) -> list[dict]:
        rows = list(self._bars.values())
        self._bars.clear()
        return rows

    def requeue(self, rows: list[dict]):
        for r in rows:
            self.add(r)
