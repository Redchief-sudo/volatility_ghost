from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal


@dataclass(slots=True)
class Position:
    symbol: str
    quantity: Decimal = Decimal("0")
    average_price: Decimal = Decimal("0")
    realized_pnl: Decimal = Decimal("0")

    def apply_fill(
        self, side: str, quantity: Decimal, price: Decimal, fee: Decimal
    ) -> None:
        if quantity <= 0 or price <= 0 or not fee.is_finite():
            raise ValueError("fill quantity/price must be positive and fee finite (a negative fee is a rebate)")
        if side == "buy":
            prior_cost = self.quantity * self.average_price
            self.quantity += quantity
            self.average_price = (prior_cost + quantity * price + fee) / self.quantity
            return
        if side != "sell":
            raise ValueError("side must be buy or sell")
        if quantity > self.quantity:
            raise ValueError("sell fill exceeds position")
        self.realized_pnl += (price - self.average_price) * quantity - fee
        self.quantity -= quantity
        if self.quantity == 0:
            self.average_price = Decimal("0")

    def unrealized_pnl(self, mark_price: Decimal) -> Decimal:
        if mark_price <= 0:
            raise ValueError("mark_price must be positive")
        return (mark_price - self.average_price) * self.quantity
