from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime
from decimal import Decimal

from data.tick_normalization import OrderBookLevel, OrderBookSnapshot


class BookIntegrityError(Exception):
    """The local book can no longer be trusted and must be resynced."""


class LocalOrderBook:
    """Mutable L2 book maintained from venue snapshot + incremental updates.

    Quantities are absolute (venue semantics): size 0 deletes a level.
    """

    def __init__(self, symbol: str, source: str):
        self.symbol = symbol
        self.source = source
        self.bids: dict[Decimal, Decimal] = {}
        self.asks: dict[Decimal, Decimal] = {}
        self.last_update_id: int | None = None
        self.timestamp: datetime | None = None
        self.synced = False

    def reset(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.last_update_id = None
        self.timestamp = None
        self.synced = False

    def load_snapshot(
        self, bids: Iterable[Sequence[str]], asks: Iterable[Sequence[str]], update_id: int, timestamp: datetime
    ) -> None:
        self.bids = {Decimal(p): Decimal(q) for p, q, *_ in bids if Decimal(q) > 0}
        self.asks = {Decimal(p): Decimal(q) for p, q, *_ in asks if Decimal(q) > 0}
        self.last_update_id = update_id
        self.timestamp = timestamp
        self.synced = True
        self.check_integrity()

    def apply(self, bids: Iterable[Sequence[str]], asks: Iterable[Sequence[str]], update_id: int, timestamp: datetime) -> None:
        for side, updates in ((self.bids, bids), (self.asks, asks)):
            for price_text, qty_text, *_ in updates:
                price = Decimal(price_text)
                qty = Decimal(qty_text)
                if qty == 0:
                    side.pop(price, None)
                elif qty > 0 and price > 0:
                    side[price] = qty
                else:
                    raise BookIntegrityError(f"invalid level {price_text}@{qty_text}")
        self.last_update_id = update_id
        self.timestamp = timestamp
        self.check_integrity()

    def check_integrity(self) -> None:
        if self.bids and self.asks and max(self.bids) >= min(self.asks):
            raise BookIntegrityError(f"crossed book: bid {max(self.bids)} >= ask {min(self.asks)}")

    def best_bid(self) -> Decimal | None:
        return max(self.bids) if self.bids else None

    def best_ask(self) -> Decimal | None:
        return min(self.asks) if self.asks else None

    def snapshot(self, depth: int = 50) -> OrderBookSnapshot:
        if self.timestamp is None:
            raise BookIntegrityError("book has no data")
        bids = tuple(OrderBookLevel(p, self.bids[p]) for p in sorted(self.bids, reverse=True)[:depth])
        asks = tuple(OrderBookLevel(p, self.asks[p]) for p in sorted(self.asks)[:depth])
        return OrderBookSnapshot(
            symbol=self.symbol,
            timestamp=self.timestamp,
            bids=bids,
            asks=asks,
            source=self.source,
            last_update_id=self.last_update_id,
        )
