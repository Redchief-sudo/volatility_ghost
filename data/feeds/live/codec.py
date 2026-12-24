from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from core.models import MarketSnapshot
from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, MarketEvent, TradeEvent
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick


def _iso(value: datetime) -> str:
    return value.isoformat(timespec="microseconds")


def encode(event: MarketEvent) -> dict[str, Any]:
    """Lossless JSON-safe encoding (decimals as strings)."""
    if isinstance(event, TradeEvent):
        t = event.tick
        return {
            "k": "trade", "s": t.symbol, "ts": _iso(t.timestamp), "p": str(t.price), "q": str(t.size),
            "side": t.side, "src": t.source, "m": t.is_buyer_maker, "id": t.trade_id,
        }
    if isinstance(event, BookEvent):
        b = event.book
        return {
            "k": "book", "s": b.symbol, "ts": _iso(b.timestamp), "src": b.source, "u": b.last_update_id,
            "b": [[str(l.price), str(l.size)] for l in b.bids], "a": [[str(l.price), str(l.size)] for l in b.asks],
        }
    if isinstance(event, BarEvent):
        r = event.bar
        return {
            "k": "bar", "s": r.symbol, "ts": r.timestamp, "close_ts": _iso(event.close_time), "src": r.source,
            "o": repr(r.open), "h": repr(r.high), "l": repr(r.low), "c": repr(r.close), "v": repr(r.volume),
        }
    if isinstance(event, FeedStatusEvent):
        return {"k": "status", "venue": event.venue, "s": event.symbol, "status": event.status, "detail": event.detail, "ts": _iso(event.timestamp)}
    raise TypeError(f"cannot encode {type(event).__name__}")


def decode(data: dict[str, Any]) -> MarketEvent:
    kind = data["k"]
    if kind == "trade":
        return TradeEvent(
            Tick(
                symbol=data["s"], timestamp=datetime.fromisoformat(data["ts"]), price=Decimal(data["p"]), size=Decimal(data["q"]),
                side=data["side"], source=data["src"], is_buyer_maker=data.get("m"), trade_id=data.get("id"),
            )
        )
    if kind == "book":
        return BookEvent(
            OrderBookSnapshot(
                symbol=data["s"], timestamp=datetime.fromisoformat(data["ts"]),
                bids=tuple(OrderBookLevel(Decimal(p), Decimal(q)) for p, q in data["b"]),
                asks=tuple(OrderBookLevel(Decimal(p), Decimal(q)) for p, q in data["a"]),
                source=data["src"], last_update_id=data.get("u"),
            )
        )
    if kind == "bar":
        return BarEvent(
            MarketSnapshot(
                symbol=data["s"], timestamp=data["ts"], open=float(data["o"]), high=float(data["h"]), low=float(data["l"]),
                close=float(data["c"]), volume=float(data["v"]), source=data["src"],
            ),
            datetime.fromisoformat(data["close_ts"]),
        )
    if kind == "status":
        return FeedStatusEvent(data["venue"], data.get("s"), data["status"], data["detail"], datetime.fromisoformat(data["ts"]))
    raise ValueError(f"unknown event kind {kind!r}")
