from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Mapping

from core.exceptions import MarketDataError


@dataclass(frozen=True, slots=True)
class Tick:
    symbol: str
    timestamp: datetime
    price: Decimal
    size: Decimal
    side: str
    source: str
    is_buyer_maker: bool | None = None
    trade_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "timestamp": self.timestamp.isoformat().replace("+00:00", "Z"),
            "price": float(self.price),
            "size": float(self.size),
            "side": self.side,
            "source": self.source,
            "is_buyer_maker": self.is_buyer_maker,
            "trade_id": self.trade_id,
        }


@dataclass(frozen=True, slots=True)
class OrderBookLevel:
    price: Decimal
    size: Decimal


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    symbol: str
    timestamp: datetime
    bids: tuple[OrderBookLevel, ...]
    asks: tuple[OrderBookLevel, ...]
    source: str
    last_update_id: int | None = None

    def best_bid(self) -> Decimal | None:
        return self.bids[0].price if self.bids else None

    def best_ask(self) -> Decimal | None:
        return self.asks[0].price if self.asks else None

    def mid_price(self) -> Decimal | None:
        best_bid = self.best_bid()
        best_ask = self.best_ask()
        if best_bid is None or best_ask is None:
            return None
        return (best_bid + best_ask) / Decimal("2")

    def spread_bps(self) -> float | None:
        best_bid = self.best_bid()
        best_ask = self.best_ask()
        if best_bid is None or best_ask is None or best_bid <= 0:
            return None
        return float((best_ask - best_bid) / best_bid * Decimal("10000"))


def normalize_tick(payload: Mapping[str, Any], *, symbol: str, source: str) -> Tick:
    try:
        price = Decimal(str(payload["price"]))
        size = Decimal(str(payload["size"]))
        timestamp = _timestamp_value(payload["timestamp"])
    except KeyError as exc:
        raise MarketDataError(f"tick is missing field: {exc.args[0]}") from exc
    except Exception as exc:
        raise MarketDataError("tick contains invalid numeric value") from exc

    if price <= 0 or size <= 0:
        raise MarketDataError("tick price and size must be positive")

    side = str(payload.get("side", "")).lower()
    if side not in {"buy", "sell"}:
        side = "unknown"

    is_buyer_maker = payload.get("is_buyer_maker")
    if is_buyer_maker is not None:
        is_buyer_maker = bool(is_buyer_maker)

    return Tick(
        symbol=symbol.strip().upper(),
        timestamp=timestamp,
        price=price,
        size=size,
        side=side,
        source=source,
        is_buyer_maker=is_buyer_maker,
        trade_id=str(payload["trade_id"]) if payload.get("trade_id") is not None else None,
    )


def normalize_order_book(
    payload: Mapping[str, Any], *, symbol: str, source: str
) -> OrderBookSnapshot:
    timestamp = _timestamp_value(payload.get("timestamp", 0))
    bids = _parse_levels(payload.get("bids", []), descending=True)
    asks = _parse_levels(payload.get("asks", []), descending=False)
    if not bids or not asks:
        raise MarketDataError("order book must contain bids and asks")
    if bids[0].price >= asks[0].price:
        raise MarketDataError("order book best bid must be below best ask")

    last_update_id = payload.get("last_update_id")
    if last_update_id is not None:
        try:
            last_update_id = int(last_update_id)
        except (TypeError, ValueError):
            last_update_id = None

    return OrderBookSnapshot(
        symbol=symbol.strip().upper(),
        timestamp=timestamp,
        bids=bids,
        asks=asks,
        source=source,
        last_update_id=last_update_id,
    )


def _parse_levels(raw: Any, *, descending: bool) -> tuple[OrderBookLevel, ...]:
    """Parse [price, size] levels; bids sort descending, asks ascending.
    Zero-size levels are dropped (they denote deletions)."""
    if not isinstance(raw, (list, tuple)):
        raise MarketDataError("order book levels must be a sequence")
    levels: list[OrderBookLevel] = []
    for item in raw:
        if not isinstance(item, (list, tuple)) or len(item) < 2:
            raise MarketDataError("order book level must be [price, size]")
        try:
            price = Decimal(str(item[0]))
            size = Decimal(str(item[1]))
        except Exception as exc:
            raise MarketDataError("order book level is not numeric") from exc
        if price <= 0 or size < 0:
            raise MarketDataError("order book level price must be positive and size nonnegative")
        if size == 0:
            continue
        levels.append(OrderBookLevel(price=price, size=size))
    return tuple(sorted(levels, key=lambda level: level.price, reverse=descending))


def _timestamp_value(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise MarketDataError("timestamp must be timezone-aware")
        return value.astimezone(timezone.utc)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value)
        if seconds > 10_000_000_000:
            seconds /= 1000
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OSError, OverflowError, ValueError) as exc:
            raise MarketDataError("timestamp is outside the supported range") from exc
    if isinstance(value, str):
        text = value.strip()
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise MarketDataError("timestamp must be valid ISO-8601") from exc
        if parsed.tzinfo is None:
            raise MarketDataError("timestamp must include a timezone")
        return parsed.astimezone(timezone.utc)
    raise MarketDataError("timestamp must be an ISO-8601 string or Unix timestamp")
