from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from core.models import MarketSnapshot
from data.feeds.live.adapters import interval_seconds
from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, MarketEvent, TradeEvent
from data.tick_normalization import OrderBookSnapshot, Tick

logger = logging.getLogger(__name__)

BarBackfill = Callable[[str, int], Awaitable[list[MarketSnapshot]]]


def _parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


@dataclass(slots=True)
class _BookSlot:
    event: BookEvent
    consumed: bool = False


@dataclass(slots=True)
class SymbolFeedState:
    symbol: str
    bars: deque[MarketSnapshot]
    book: OrderBookSnapshot | None = None
    book_synced: bool = False
    last_trade: Tick | None = None
    last_book_at: datetime | None = None
    last_trade_at: datetime | None = None
    last_bar_at: datetime | None = None
    gaps_backfilled: int = 0
    resyncs: int = 0
    trades_seen: int = 0
    books_seen: int = 0
    extra: dict[str, object] = field(default_factory=dict)


class MarketDataService:
    """Single source of market state for the runtime (live or replay).

    * Keeps the latest book snapshot, last trade and a bounded closed-bar
      history per symbol.
    * Detects bar gaps (missed closes during reconnects) and backfills them
      from REST before the bar is released downstream, so strategies never
      see a hole.
    * Exposes feed staleness for the pre-trade risk gate.
    * Producer/consumer split: adapters ``on_event`` (enqueue only); the
      runtime ``take``s events, which applies them to state first. Book
      events are coalesced; trades and bars apply backpressure.
    """

    def __init__(
        self,
        symbols: Sequence[str],
        interval: str,
        *,
        history: int = 1_000,
        backfill: BarBackfill | None = None,
        clock: Callable[[], datetime] | None = None,
        queue_size: int = 10_000,
    ):
        self.interval = interval
        self.interval_s = interval_seconds(interval)
        self.backfill = backfill
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.state = {s.upper(): SymbolFeedState(s.upper(), deque(maxlen=history)) for s in symbols}
        self.queue: asyncio.Queue[MarketEvent] = asyncio.Queue(maxsize=queue_size)
        self._tail: _BookSlot | None = None
        self.coalesced_books = 0
        self.dropped_events = 0

    # ---------------------------------------------------------------- input
    async def warmup(self, bars_needed: int) -> None:
        if self.backfill is None:
            return
        for symbol, st in self.state.items():
            bars = await self.backfill(symbol, bars_needed + 1)
            closed = self._closed_only(bars)
            for bar in closed[-bars_needed:]:
                self._append_bar(st, bar)
            logger.info("bars_warmed", extra={"symbol": symbol, "count": len(st.bars), "interval": self.interval})

    def _closed_only(self, bars: list[MarketSnapshot]) -> list[MarketSnapshot]:
        now = self.clock()
        return [b for b in bars if _parse_ts(b.timestamp) + timedelta(seconds=self.interval_s) <= now]

    # ------------------------------------------------------------- producer
    async def on_event(self, event: MarketEvent) -> None:
        """Producer side (venue adapter / replay). Only enqueues.

        State is applied when the consumer takes the event, so everything the
        runtime reads (book, bars, marks) reflects exactly the events it has
        processed: no look-ahead, in live or replay.

        Coalescing is causal: a new book replaces a queued, not-yet-consumed
        book of the same symbol only if no other event was enqueued after it.
        A slow consumer therefore skips intermediate books, never reorders
        books relative to trades or bars.
        """
        if isinstance(event, BookEvent):
            if event.symbol not in self.state:
                return
            tail = self._tail
            if isinstance(tail, _BookSlot) and not tail.consumed and tail.event.symbol == event.symbol:
                tail.event = event
                self.coalesced_books += 1
                return
            slot = _BookSlot(event)
            try:
                self.queue.put_nowait(slot)  # type: ignore[arg-type]
            except asyncio.QueueFull:
                self.dropped_events += 1
                return
            self._tail = slot
            return
        self._tail = None
        await self.queue.put(event)

    # ------------------------------------------------------------- consumer
    async def take(self, timeout: float | None = None) -> list[MarketEvent]:
        """Dequeue one event, apply it to market state, and return the events
        the runtime must process (a bar after a gap is preceded by the
        backfilled bars). Returns [] on timeout."""
        try:
            event = self.queue.get_nowait()
        except asyncio.QueueEmpty:
            if timeout is not None and timeout <= 0:
                return []
            try:
                event = await asyncio.wait_for(self.queue.get(), timeout) if timeout is not None else await self.queue.get()
            except asyncio.TimeoutError:
                return []
        return await self.apply(event)

    async def apply(self, event: MarketEvent | "_BookSlot") -> list[MarketEvent]:
        if isinstance(event, _BookSlot):
            event.consumed = True
            event = event.event
        if isinstance(event, FeedStatusEvent):
            self._on_status(event)
            return [event]
        st = self.state.get(event.symbol)
        if st is None:
            return []
        if isinstance(event, BookEvent):
            st.book = event.book
            st.book_synced = True
            st.last_book_at = event.timestamp
            st.books_seen += 1
            return [event]
        if isinstance(event, TradeEvent):
            st.last_trade = event.tick
            st.last_trade_at = event.timestamp
            st.trades_seen += 1
            return [event]
        if isinstance(event, BarEvent):
            return list(await self._accept_bar(st, event))
        return []

    def _on_status(self, event: FeedStatusEvent) -> None:
        targets = [self.state[event.symbol]] if event.symbol in self.state else list(self.state.values())
        if event.status in {"disconnected", "resync"}:
            for st in targets:
                st.book_synced = False
                if event.status == "resync":
                    st.resyncs += 1

    async def _accept_bar(self, st: SymbolFeedState, event: BarEvent) -> list[BarEvent]:
        bar_ts = _parse_ts(event.bar.timestamp)
        if st.bars:
            last_ts = _parse_ts(st.bars[-1].timestamp)
            if bar_ts <= last_ts:
                return []  # duplicate / late
            expected = last_ts + timedelta(seconds=self.interval_s)
            if bar_ts > expected:
                missing = int((bar_ts - expected).total_seconds() // self.interval_s)
                filled = await self._backfill_gap(st, expected, bar_ts, missing)
                released = [BarEvent(b, _parse_ts(b.timestamp) + timedelta(seconds=self.interval_s)) for b in filled]
                self._append_bar(st, event.bar)
                st.last_bar_at = event.close_time
                return released + [event]
        self._append_bar(st, event.bar)
        st.last_bar_at = event.close_time
        return [event]

    async def _backfill_gap(self, st: SymbolFeedState, start: datetime, end: datetime, missing: int) -> list[MarketSnapshot]:
        logger.warning("bar_gap_detected", extra={"symbol": st.symbol, "missing_bars": missing, "from": start.isoformat()})
        if self.backfill is None:
            return []
        try:
            bars = await self.backfill(st.symbol, min(1000, missing + 5))
        except Exception:
            logger.exception("bar_backfill_failed", extra={"symbol": st.symbol})
            return []
        filled = [b for b in bars if start <= _parse_ts(b.timestamp) < end]
        for bar in filled:
            self._append_bar(st, bar)
        st.gaps_backfilled += 1
        if len(filled) < missing:
            logger.error("bar_gap_unfilled", extra={"symbol": st.symbol, "missing": missing - len(filled)})
        return filled

    @staticmethod
    def _append_bar(st: SymbolFeedState, bar: MarketSnapshot) -> None:
        if st.bars and _parse_ts(bar.timestamp) <= _parse_ts(st.bars[-1].timestamp):
            return
        st.bars.append(bar)

    def seed_bar(self, bar: MarketSnapshot) -> None:
        """Insert history directly (warmup), bypassing the event queue."""
        st = self.state.get(bar.symbol)
        if st is not None:
            self._append_bar(st, bar)

    # --------------------------------------------------------------- queries
    def book(self, symbol: str) -> OrderBookSnapshot | None:
        st = self.state.get(symbol)
        return st.book if st and st.book_synced else None

    def closes(self, symbol: str) -> list[float]:
        return [b.close for b in self.state[symbol].bars]

    def volumes(self, symbol: str) -> list[float]:
        return [b.volume for b in self.state[symbol].bars]

    def bars(self, symbol: str) -> list[MarketSnapshot]:
        return list(self.state[symbol].bars)

    def mid(self, symbol: str) -> Decimal | None:
        book = self.book(symbol)
        return book.mid_price() if book else None

    def mark(self, symbol: str) -> Decimal | None:
        """Mid if the book is live, else last trade, else last close."""
        mid = self.mid(symbol)
        if mid is not None:
            return mid
        st = self.state[symbol]
        if st.last_trade is not None:
            return st.last_trade.price
        if st.bars:
            return Decimal(repr(st.bars[-1].close))
        return None

    def staleness(self, symbol: str, now: datetime | None = None) -> float | None:
        """Seconds since the last book update, or None if never received."""
        st = self.state[symbol]
        if st.last_book_at is None:
            return None
        return ((now or self.clock()) - st.last_book_at).total_seconds()

    def is_stale(self, symbol: str, max_age_seconds: float, now: datetime | None = None) -> bool:
        st = self.state[symbol]
        if not st.book_synced:
            return True
        age = self.staleness(symbol, now)
        return age is None or age > max_age_seconds

    def snapshot(self) -> dict[str, dict[str, object]]:
        now = self.clock()
        return {
            s: {
                "book_synced": st.book_synced,
                "book_age_s": round(self.staleness(s, now) or -1, 3),
                "bars": len(st.bars),
                "last_bar": st.bars[-1].timestamp if st.bars else None,
                "trades_seen": st.trades_seen,
                "books_seen": st.books_seen,
                "resyncs": st.resyncs,
                "gaps_backfilled": st.gaps_backfilled,
            }
            for s, st in self.state.items()
        }
