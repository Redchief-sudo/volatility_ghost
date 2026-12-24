from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus
from core.models import ExecutionPlan
from execution.orders import ExchangeRules, ExecutionResult


class PaperExecutionEngine:
    """Long-only bar-level fill model used by the backtester and one-shot CLI.

    Positions are tracked per symbol against a single quote-currency cash
    balance. The live paper runtime uses ``execution.simulator`` instead,
    which fills against the real order book.
    """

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
        self.positions: dict[str, Decimal] = {}
        self.entry_prices: dict[str, Decimal] = {}
        self.last_marks: dict[str, Decimal] = {}
        self.realized_pnl = Decimal("0")
        self.fee_rate = Decimal(str(fee_bps)) / Decimal("10000")
        self.slippage_rate = Decimal(str(slippage_bps)) / Decimal("10000")
        self.max_position_fraction = Decimal(str(max_position_fraction))
        self.rules = rules or ExchangeRules()
        self.trades: list[dict[str, Any]] = []

    # -------------------------------------------------------------- accessors
    def position_of(self, symbol: str) -> Decimal:
        return self.positions.get(symbol.upper(), Decimal("0"))

    def entry_price_of(self, symbol: str) -> Decimal:
        return self.entry_prices.get(symbol.upper(), Decimal("0"))

    def equity(self, mark_price: float | Mapping[str, float] | None = None, symbol: str | None = None) -> float:
        """Cash plus marked positions.

        ``mark_price`` may be a per-symbol mapping, or a single price applied
        to ``symbol`` (or to the only open symbol). Symbols without a supplied
        mark use their last execution price.
        """
        marks = dict(self.last_marks)
        if isinstance(mark_price, Mapping):
            marks.update({k.upper(): Decimal(str(v)) for k, v in mark_price.items()})
        elif mark_price is not None:
            target = symbol.upper() if symbol else self._single_symbol()
            if target is not None:
                marks[target] = Decimal(str(mark_price))
        value = self.cash
        for sym, qty in self.positions.items():
            if qty != 0:
                value += qty * marks.get(sym, self.entry_prices.get(sym, Decimal("0")))
        return float(value)

    def _single_symbol(self) -> str | None:
        open_symbols = [s for s, q in self.positions.items() if q != 0]
        if len(open_symbols) > 1:
            raise ValueError("a per-symbol mark mapping is required with multiple open positions")
        return open_symbols[0] if open_symbols else None

    # ------------------------------------------------------------- execution
    def execute_plan(self, plan: ExecutionPlan | dict[str, Any], mark_price: float) -> dict[str, Any]:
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
        symbol = plan.symbol.strip().upper()
        if not symbol:
            return self._rejected(symbol, "buy", plan.size, "symbol is required")
        try:
            side = OrderSide(plan.side)
        except ValueError:
            return self._rejected(symbol, "buy", plan.size, "side must be buy or sell")

        price = Decimal(str(mark_price))
        requested_size = Decimal(str(plan.size))
        if price <= 0 or requested_size <= 0:
            return self._rejected(symbol, side, requested_size, "price and size must be positive")

        size = self.rules.round_quantity(requested_size)
        if size < self.rules.minimum_quantity:
            return self._rejected(symbol, side, requested_size, "quantity is below exchange minimum")

        slippage = self.slippage_rate if side is OrderSide.BUY else -self.slippage_rate
        fill_price = price * (Decimal("1") + slippage)
        notional = size * fill_price
        if notional < self.rules.minimum_notional:
            return self._rejected(symbol, side, requested_size, "notional is below exchange minimum")

        fee = notional * self.fee_rate
        position = self.position_of(symbol)
        entry_price = self.entry_price_of(symbol)
        self.last_marks[symbol] = price
        if side is OrderSide.BUY:
            equity = Decimal(str(self.equity({symbol: float(price)})))
            if position * price + notional > equity * self.max_position_fraction:
                return self._rejected(symbol, side, requested_size, "order exceeds position limit")
            if notional + fee > self.cash:
                return self._rejected(symbol, side, requested_size, "insufficient cash")
            self.cash -= notional + fee
            new_position = position + size
            self.entry_prices[symbol] = (position * entry_price + notional) / new_position
            self.positions[symbol] = new_position
        else:
            if size > position:
                return self._rejected(symbol, side, requested_size, "insufficient position")
            self.cash += notional - fee
            self.realized_pnl += (fill_price - entry_price) * size - fee
            self.positions[symbol] = position - size
            if self.positions[symbol] == 0:
                self.entry_prices[symbol] = Decimal("0")

        result = ExecutionResult(
            status=OrderStatus.FILLED,
            symbol=symbol,
            side=side,
            requested_size=requested_size,
            filled_size=size,
            fill_price=fill_price,
            fee=fee,
            reason=None,
            cash=self.cash,
            position=self.positions[symbol],
            realized_pnl=self.realized_pnl,
        ).to_dict()
        result["entry"] = plan.entry
        self.trades.append(result)
        return result

    def allowable_buy_size(self, requested_size: float, mark_price: float, symbol: str) -> float:
        """Cap and round a buy quantity before an order is constructed."""
        price = Decimal(str(mark_price))
        requested = Decimal(str(requested_size))
        if price <= 0 or requested <= 0:
            return 0.0
        fill_price = price * (Decimal("1") + self.slippage_rate)
        equity = Decimal(str(self.equity({symbol: float(price)})))
        position_capacity = max(Decimal("0"), equity * self.max_position_fraction - self.position_of(symbol) * price)
        cash_capacity = self.cash / (Decimal("1") + self.fee_rate)
        allowed = self.rules.round_quantity(min(requested, min(position_capacity, cash_capacity) / fill_price))
        if allowed < self.rules.minimum_quantity or allowed * fill_price < self.rules.minimum_notional:
            return 0.0
        return float(allowed)

    def _rejected(self, symbol: str, side: OrderSide | str, requested_size: float | Decimal, reason: str) -> dict[str, Any]:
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
            position=self.position_of(symbol) if symbol else Decimal("0"),
            realized_pnl=self.realized_pnl,
        ).to_dict()
