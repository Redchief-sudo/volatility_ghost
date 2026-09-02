from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Any

from core.constants import OrderSide, OrderStatus


def _decimal(value: float | str | Decimal) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


@dataclass(frozen=True, slots=True)
class ExchangeRules:
    quantity_step: Decimal = Decimal("0.00000001")
    minimum_quantity: Decimal = Decimal("0.00000001")
    minimum_notional: Decimal = Decimal("0")

    def __post_init__(self) -> None:
        if self.quantity_step <= 0 or self.minimum_quantity <= 0:
            raise ValueError("quantity constraints must be positive")
        if self.minimum_notional < 0:
            raise ValueError("minimum_notional cannot be negative")

    @classmethod
    def from_values(
        cls,
        quantity_step: float,
        minimum_quantity: float,
        minimum_notional: float,
    ) -> "ExchangeRules":
        return cls(
            quantity_step=_decimal(quantity_step),
            minimum_quantity=_decimal(minimum_quantity),
            minimum_notional=_decimal(minimum_notional),
        )

    def round_quantity(self, quantity: Decimal) -> Decimal:
        steps = (quantity / self.quantity_step).to_integral_value(rounding=ROUND_DOWN)
        return steps * self.quantity_step


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    status: OrderStatus
    symbol: str
    side: OrderSide
    requested_size: Decimal
    filled_size: Decimal
    fill_price: Decimal | None
    fee: Decimal
    reason: str | None
    cash: Decimal
    position: Decimal
    realized_pnl: Decimal

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "symbol": self.symbol,
            "side": self.side.value,
            "requested_size": float(self.requested_size),
            "size": float(self.filled_size),
            "fill_price": float(self.fill_price) if self.fill_price is not None else None,
            "fee": float(self.fee),
            "reason": self.reason,
            "cash": float(self.cash),
            "position": float(self.position),
            "realized_pnl": float(self.realized_pnl),
        }
