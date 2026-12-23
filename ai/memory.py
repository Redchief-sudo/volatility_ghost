from __future__ import annotations

from collections import deque
from typing import Any


class DecisionMemory:
    """Bounded decision history; no persistence or learning is implied."""

    def __init__(self, capacity: int = 1_000):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._records: deque[dict[str, Any]] = deque(maxlen=capacity)

    def append(self, record: dict[str, Any]) -> None:
        self._records.append(dict(record))

    def snapshot(self) -> tuple[dict[str, Any], ...]:
        return tuple(dict(record) for record in self._records)
