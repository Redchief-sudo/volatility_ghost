from __future__ import annotations

from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus
from core.models import ExecutionPlan
from execution.orders import ExchangeRules, ExecutionResult


class PaperExecutionEngine:
    """Long-only paper engine with deterministic exchange constraints."""

    def __init__(
        self,
        starting_cash: float = 100_000.0,
        *,
        fee_bps: float = 0.0,
        slippage_bps: float = 0.0,
        max_position_fraction: float = 1.0,
        rules: ExchangeRules | None = None,
    ):
        if starting_cash <= 0:
            raise ValueError("starting_cash must be positive")
        if fee_bps < 0 or slippage_bps < 0:
            raise ValueError("fee_bps and slippage_bps cannot be negative")
        if not 0 < max_position_fraction <= 1:
            raise ValueError("max_position_fraction must be between 0 and 1")

        self.starting_cash = Decimal(str(starting_cash))
        self.cash = self.starting_cash
        self.position = Decimal("0")
        self.entry_price = Decimal("0")
        self.realized_pnl = Decimal("0")
        self.fee_rate = Decimal(str(fee_bps)) / Decimal("10000")
        self.slippage_rate = Decimal(str(slippage_bps)) / Decimal("10000")
        self.max_position_fraction = Decimal(str(max_position_fraction))
        self.rules = rules or ExchangeRules()
        self.trades: list[dict[str, Any]] = []

    def execute_plan(
        self, plan: ExecutionPlan | dict[str, Any], mark_price: float
    ) -> dict[str, Any]:
        if isinstance(plan, dict):
            try:
                plan = ExecutionPlan(**plan)
            except (TypeError, ValueError) as exc:
                return self._rejected(
                    symbol=str(plan.get("symbol", "")),
                    side=plan.get("side", "buy"),
                    requested_size=plan.get("size", 0),
                    reason=f"invalid execution plan: {exc}",
                )

        try:
            side = OrderSide(plan.side)
        except ValueError:
            return self._rejected(plan.symbol, "buy", plan.size, "side must be buy or sell")

        price = Decimal(str(mark_price))
        requested_size = Decimal(str(plan.size))
        if price <= 0 or requested_size <= 0:
            return self._rejected(
                plan.symbol, side, requested_size, "price and size must be positive"
            )

        size = self.rules.round_quantity(requested_size)
        if size < self.rules.minimum_quantity:
            return self._rejected(
                plan.symbol, side, requested_size, "quantity is below exchange minimum"
            )

        slippage = self.slippage_rate if side is OrderSide.BUY else -self.slippage_rate
        fill_price = price * (Decimal("1") + slippage)
        notional = size * fill_price
        if notional < self.rules.minimum_notional:
            return self._rejected(
                plan.symbol, side, requested_size, "notional is below exchange minimum"
            )

        fee = notional * self.fee_rate
        if side is OrderSide.BUY:
            equity = self.cash + self.position * price
            position_limit = equity * self.max_position_fraction
            current_position_notional = self.position * price
            if current_position_notional + notional > position_limit:
                return self._rejected(
                    plan.symbol, side, requested_size, "order exceeds position limit"
                )
            if notional + fee > self.cash:
                return self._rejected(
                    plan.symbol, side, requested_size, "insufficient cash"
                )
            previous_cost = self.position * self.entry_price
            self.cash -= notional + fee
            self.position += size
            self.entry_price = (previous_cost + notional) / self.position
        else:
            if size > self.position:
                return self._rejected(
                    plan.symbol, side, requested_size, "insufficient position"
                )
            self.cash += notional - fee
            self.realized_pnl += (fill_price - self.entry_price) * size - fee
            self.position -= size
            if self.position == 0:
                self.entry_price = Decimal("0")

        result = ExecutionResult(
            status=OrderStatus.FILLED,
            symbol=plan.symbol,
            side=side,
            requested_size=requested_size,
            filled_size=size,
            fill_price=fill_price,
            fee=fee,
            reason=None,
            cash=self.cash,
            position=self.position,
            realized_pnl=self.realized_pnl,
        ).to_dict()
        result["entry"] = plan.entry
        self.trades.append(result)
        return result

    def equity(self, mark_price: float) -> float:
        return float(self.cash + self.position * Decimal(str(mark_price)))

    def allowable_buy_size(self, requested_size: float, mark_price: float) -> float:
        """Cap and round a buy quantity before an order is constructed."""

        price = Decimal(str(mark_price))
        requested = Decimal(str(requested_size))
        if price <= 0 or requested <= 0:
            return 0.0
        fill_price = price * (Decimal("1") + self.slippage_rate)
        equity = self.cash + self.position * price
        position_capacity = max(
            Decimal("0"),
            equity * self.max_position_fraction - self.position * price,
        )
        cash_capacity = self.cash / (Decimal("1") + self.fee_rate)
        notional_capacity = min(position_capacity, cash_capacity)
        allowed = self.rules.round_quantity(
            min(requested, notional_capacity / fill_price)
        )
        if (
            allowed < self.rules.minimum_quantity
            or allowed * fill_price < self.rules.minimum_notional
        ):
            return 0.0
        return float(allowed)

    def _rejected(
        self,
        symbol: str,
        side: OrderSide | str,
        requested_size: float | Decimal,
        reason: str,
    ) -> dict[str, Any]:
        try:
            normalized_side = side if isinstance(side, OrderSide) else OrderSide(side)
        except ValueError:
            normalized_side = OrderSide.BUY
        try:
            normalized_size = Decimal(str(requested_size))
        except Exception:
            normalized_size = Decimal("0")
        return ExecutionResult(
            status=OrderStatus.REJECTED,
            symbol=symbol,
            side=normalized_side,
            requested_size=normalized_size,
            filled_size=Decimal("0"),
            fill_price=None,
            fee=Decimal("0"),
            reason=reason,
            cash=self.cash,
            position=self.position,
            realized_pnl=self.realized_pnl,
        ).to_dict()
