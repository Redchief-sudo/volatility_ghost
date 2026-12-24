from __future__ import annotations

from collections.abc import Iterable
from decimal import Decimal

from core.constants import OrderSide, OrderType
from execution.order_state import Fill, ManagedOrder
from portfolio.accounting import Instrument

_ZERO = Decimal("0")


def expected_reservation(
    order: ManagedOrder, fills: Iterable[Fill], instrument: Instrument, quote_fee_factor: Decimal = Decimal("1")
) -> tuple[str, Decimal]:
    """Amount a spot venue holds locked for a *working* order, from its terms
    and booked fills: sells lock the remaining base; buy limits lock
    ``quantity * limit * fee_factor`` minus what fills already spent.
    Market orders never rest, so reserve nothing once acknowledged."""
    if order.side is OrderSide.SELL:
        return instrument.base, order.quantity - order.filled_quantity
    if order.order_type not in (OrderType.LIMIT, OrderType.STOP_LIMIT) or order.limit_price is None:
        return instrument.quote, _ZERO
    spent = sum(
        (f.notional + (f.fee if f.fee_asset == instrument.quote else _ZERO) for f in fills),
        _ZERO,
    )
    return instrument.quote, order.quantity * order.limit_price * quote_fee_factor - spent
