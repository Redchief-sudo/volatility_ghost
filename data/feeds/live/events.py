from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from core.models import MarketSnapshot
from data.tick_normalization import OrderBookSnapshot, Tick


@dataclass(frozen=True, slots=True)
class TradeEvent:
    tick: Tick

    @property
    def symbol(self) -> str:
        return self.tick.symbol

    @property
    def timestamp(self) -> datetime:
        return self.tick.timestamp


@dataclass(frozen=True, slots=True)
class BookEvent:
    book: OrderBookSnapshot

    @property
    def symbol(self) -> str:
        return self.book.symbol

    @property
    def timestamp(self) -> datetime:
        return self.book.timestamp


@dataclass(frozen=True, slots=True)
class BarEvent:
    """A *closed* bar. ``bar.timestamp`` is the bar open time (ISO UTC)."""

    bar: MarketSnapshot
    close_time: datetime

    @property
    def symbol(self) -> str:
        return self.bar.symbol

    @property
    def timestamp(self) -> datetime:
        return self.close_time


@dataclass(frozen=True, slots=True)
class FeedStatusEvent:
    venue: str
    symbol: str | None
    status: str  # connected | disconnected | resync | book_synced
    detail: str
    timestamp: datetime


MarketEvent = TradeEvent | BookEvent | BarEvent | FeedStatusEvent
