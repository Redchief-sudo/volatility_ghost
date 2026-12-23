from __future__ import annotations

from enum import StrEnum


class RuntimeMode(StrEnum):
    PAPER = "paper"
    LIVE = "live"
    BACKTEST = "backtest"


class OrderSide(StrEnum):
    BUY = "buy"
    SELL = "sell"


class OrderStatus(StrEnum):
    """Normalized order lifecycle states shared by live and simulated venues.

    ``UNKNOWN`` means the venue's state could not be established (timeout,
    5xx, "execution status unknown"). It is never terminal: the order must be
    reconciled before capital is considered free.
    """

    PENDING = "pending"
    ACCEPTED = "accepted"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELED = "canceled"
    REJECTED = "rejected"
    EXPIRED = "expired"
    UNKNOWN = "unknown"
    # Terminal, for an order whose acceptance could not be established but
    # whose *absence of effect* was proven: no fills and no working
    # reservation at the venue (exact balance reconciliation). It makes no
    # claim that the venue never received the order.
    VOID = "void"

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_STATUSES

    @property
    def is_open(self) -> bool:
        return self in {
            OrderStatus.PENDING,
            OrderStatus.ACCEPTED,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.UNKNOWN,
        }


TERMINAL_STATUSES = frozenset(
    {
        OrderStatus.FILLED,
        OrderStatus.CANCELED,
        OrderStatus.REJECTED,
        OrderStatus.EXPIRED,
        OrderStatus.VOID,
    }
)


class OrderType(StrEnum):
    MARKET = "market"
    LIMIT = "limit"
    STOP_LIMIT = "stop_limit"    # venue-held: on trigger becomes a limit order
    STOP_MARKET = "stop_market"  # venue-held: on trigger becomes a market order


class TimeInForce(StrEnum):
    GTC = "GTC"
    IOC = "IOC"
    FOK = "FOK"
