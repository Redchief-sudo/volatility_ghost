from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal

from data.tick_normalization import OrderBookSnapshot


def book_imbalance(
    book: OrderBookSnapshot,
    depth: int = 10,
) -> float:
    if depth <= 0:
        raise ValueError("depth must be positive")
    bid_volume = sum(level.size for level in book.bids[:depth])
    ask_volume = sum(level.size for level in book.asks[:depth])
    total = bid_volume + ask_volume
    if total <= 0:
        return 0.0
    return float((bid_volume - ask_volume) / total)


def weighted_average_price(
    book: OrderBookSnapshot,
    depth: int = 10,
) -> Decimal | None:
    if depth <= 0:
        raise ValueError("depth must be positive")
    total_notional = Decimal("0")
    total_size = Decimal("0")
    for level in list(book.bids[:depth]) + list(book.asks[:depth]):
        total_notional += level.price * level.size
        total_size += level.size
    if total_size <= 0:
        return None
    return total_notional / total_size


def order_flow_imbalance(
    ticks: Sequence[object],
    lookback: int = 100,
) -> float:
    """Signed trade-size imbalance from recent ticks."""
    if lookback <= 0:
        raise ValueError("lookback must be positive")
    sample = ticks[-lookback:]
    bid_volume = Decimal("0")
    ask_volume = Decimal("0")
    for tick in sample:
        side = getattr(tick, "side", None)
        size = getattr(tick, "size", None)
        if size is None:
            continue
        if side == "buy":
            bid_volume += Decimal(str(size))
        elif side == "sell":
            ask_volume += Decimal(str(size))
    total = bid_volume + ask_volume
    if total <= 0:
        return 0.0
    return float((bid_volume - ask_volume) / total)


def trade_sign(size: Decimal, is_buyer_maker: bool | None) -> str:
    if is_buyer_maker is None:
        return "unknown"
    return "sell" if is_buyer_maker else "buy"
