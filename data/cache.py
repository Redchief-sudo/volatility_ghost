from __future__ import annotations

from collections import defaultdict, deque

from core.models import MarketSnapshot


class MarketDataCache:
    """Bounded in-memory storage for normalized bars."""

    def __init__(self, capacity: int = 2_000):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._bars: dict[str, deque[MarketSnapshot]] = defaultdict(
            lambda: deque(maxlen=capacity)
        )

    def append(self, bar: MarketSnapshot) -> bool:
        series = self._bars[bar.symbol]
        if series and bar.timestamp <= series[-1].timestamp:
            return False
        series.append(bar)
        return True

    def bars(self, symbol: str, limit: int | None = None) -> tuple[MarketSnapshot, ...]:
        series = self._bars.get(symbol.upper())
        if not series:
            return ()
        if limit is None:
            return tuple(series)
        if limit <= 0:
            return ()
        return tuple(list(series)[-limit:])
