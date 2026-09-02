from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from core.clock import utc_now


@dataclass(frozen=True, slots=True)
class Event:
    name: str
    payload: dict[str, Any]
    occurred_at: datetime

    @classmethod
    def create(cls, name: str, payload: dict[str, Any]) -> "Event":
        if not name.strip():
            raise ValueError("event name is required")
        return cls(name=name, payload=dict(payload), occurred_at=utc_now())
