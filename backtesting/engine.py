from __future__ import annotations

from decimal import Decimal
from typing import Any, Iterable

from core.models import ExecutionPlan, MarketSnapshot, SignalDecision
from execution.executor import PaperExecutionEngine
from execution.orders import ExchangeRules


class BacktestEngine:
    """Event-driven long-only backtester using the paper execution model."""

    def __init__(
        self,
        strategy: Any,
        risk_manager: Any,
        starting_cash: float = 10_000.0,
        risk_fraction: float = 0.01,
        stop_loss_fraction: float = 0.02,
        *,
        fee_bps: float = 10.0,
        slippage_bps: float = 5.0,
        max_position_fraction: float = 1.0,
        rules: ExchangeRules | None = None,
    ):
        if starting_cash <= 0:
            raise ValueError("starting_cash must be positive")
        if not 0 < risk_fraction <= 1:
            raise ValueError("risk_fraction must be between 0 and 1")
        if not 0 < stop_loss_fraction < 1:
            raise ValueError("stop_loss_fraction must be between 0 and 1")

        self.strategy = strategy
        self.risk_manager = risk_manager
        self.starting_cash = starting_cash
        self.risk_fraction = risk_fraction
        self.stop_loss_fraction = stop_loss_fraction
        self.executor = PaperExecutionEngine(
            starting_cash=starting_cash,
            fee_bps=fee_bps,
            slippage_bps=slippage_bps,
            max_position_fraction=max_position_fraction,
            rules=rules,
        )

    def run(self, bars: Iterable[MarketSnapshot]) -> dict[str, Any]:
        history = list(bars)
        self._validate_history(history)
        symbol = history[0].symbol

        trades: list[dict[str, Any]] = []
        rejected_orders: list[dict[str, Any]] = []
        equity_curve = [self.starting_cash]
        active_stop: float | None = None
        closed_pnls: list[float] = []
        previous_realized_pnl = Decimal("0")

        for index in range(len(history) - 1):
            window = history[: index + 1]
            signal = self.strategy.generate_signal(
                [bar.close for bar in window], volumes=[bar.volume for bar in window]
            )
            signal_name = (
                signal.signal if isinstance(signal, SignalDecision) else str(signal)
            )
            execution_bar = history[index + 1]

            if self.executor.position_of(symbol) > 0 and active_stop is not None:
                stop_fill = self._stop_fill(execution_bar, active_stop)
                if stop_fill is not None:
                    result = self._close_position(execution_bar, stop_fill)
                    self._record(result, execution_bar.timestamp, trades, rejected_orders)
                    active_stop = None
                    previous_realized_pnl = self._capture_pnl(
                        result, previous_realized_pnl, closed_pnls
                    )

            if signal_name == "buy" and self.executor.position_of(symbol) == 0:
                entry = execution_bar.open
                stop_loss = entry * (1 - self.stop_loss_fraction)
                proposed_size = self.risk_manager.calculate_position_size(
                    balance=self.executor.equity(entry),
                    entry=entry,
                    stop_loss=stop_loss,
                    risk_fraction=self.risk_fraction,
                )
                size = self.executor.allowable_buy_size(proposed_size, entry, symbol)
                if size <= 0:
                    rejected_orders.append(
                        {
                            "timestamp": execution_bar.timestamp,
                            "status": "rejected",
                            "symbol": execution_bar.symbol,
                            "side": "buy",
                            "requested_size": proposed_size,
                            "size": 0.0,
                            "fill_price": None,
                            "fee": 0.0,
                            "reason": "no executable size after capital and exchange constraints",
                            "cash": float(self.executor.cash),
                            "position": float(self.executor.position_of(symbol)),
                            "realized_pnl": float(self.executor.realized_pnl),
                        }
                    )
                    equity_curve.append(self.executor.equity(execution_bar.close))
                    continue
                result = self.executor.execute_plan(
                    ExecutionPlan(
                        symbol=execution_bar.symbol,
                        side="buy",
                        size=size,
                        entry=entry,
                        stop_loss=stop_loss,
                        metadata={"signal_timestamp": history[index].timestamp},
                    ),
                    mark_price=entry,
                )
                self._record(result, execution_bar.timestamp, trades, rejected_orders)
                if result["status"] == "filled":
                    active_stop = stop_loss
                    stop_fill = self._stop_fill(execution_bar, stop_loss, after_open=True)
                    if stop_fill is not None:
                        result = self._close_position(execution_bar, stop_fill)
                        self._record(result, execution_bar.timestamp, trades, rejected_orders)
                        active_stop = None
                        previous_realized_pnl = self._capture_pnl(
                            result, previous_realized_pnl, closed_pnls
                        )
            elif signal_name == "sell" and self.executor.position_of(symbol) > 0:
                result = self._close_position(execution_bar, execution_bar.open)
                self._record(result, execution_bar.timestamp, trades, rejected_orders)
                active_stop = None
                previous_realized_pnl = self._capture_pnl(
                    result, previous_realized_pnl, closed_pnls
                )

            equity_curve.append(self.executor.equity(execution_bar.close))

        if self.executor.position_of(symbol) > 0:
            final_bar = history[-1]
            result = self._close_position(final_bar, final_bar.close)
            self._record(result, final_bar.timestamp, trades, rejected_orders)
            previous_realized_pnl = self._capture_pnl(
                result, previous_realized_pnl, closed_pnls
            )
            equity_curve.append(self.executor.equity(final_bar.close))

        final_equity = self.executor.equity(history[-1].close)
        peak = equity_curve[0]
        max_drawdown = 0.0
        for equity in equity_curve:
            peak = max(peak, equity)
            if peak > 0:
                max_drawdown = max(max_drawdown, (peak - equity) / peak)

        return {
            "starting_cash": self.starting_cash,
            "final_equity": final_equity,
            "total_return": final_equity / self.starting_cash - 1,
            "max_drawdown": max_drawdown,
            "fill_count": len(trades),
            "closed_trade_count": len(closed_pnls),
            "winning_trade_count": sum(pnl > 0 for pnl in closed_pnls),
            "rejected_order_count": len(rejected_orders),
            "trades": trades,
            "rejected_orders": rejected_orders,
        }

    @staticmethod
    def _validate_history(history: list[MarketSnapshot]) -> None:
        if len(history) < 2:
            raise ValueError("backtest requires at least two bars")
        symbol = history[0].symbol
        for previous, current in zip(history, history[1:]):
            if current.symbol != symbol:
                raise ValueError("backtest bars must contain exactly one symbol")
            if current.timestamp <= previous.timestamp:
                raise ValueError("backtest bars must be strictly chronological")

    @staticmethod
    def _stop_fill(
        bar: MarketSnapshot, stop: float, *, after_open: bool = False
    ) -> float | None:
        if not after_open and bar.open <= stop:
            return bar.open
        if bar.low <= stop:
            return stop
        return None

    def _close_position(self, bar: MarketSnapshot, price: float) -> dict[str, Any]:
        return self.executor.execute_plan(
            ExecutionPlan(
                symbol=bar.symbol,
                side="sell",
                size=float(self.executor.position_of(bar.symbol)),
                entry=float(self.executor.entry_price_of(bar.symbol)),
            ),
            mark_price=price,
        )

    @staticmethod
    def _record(
        result: dict[str, Any],
        timestamp: str,
        trades: list[dict[str, Any]],
        rejected_orders: list[dict[str, Any]],
    ) -> None:
        record = {"timestamp": timestamp, **result}
        if result["status"] == "filled":
            trades.append(record)
        else:
            rejected_orders.append(record)

    @staticmethod
    def _capture_pnl(
        result: dict[str, Any],
        previous: Decimal,
        closed_pnls: list[float],
    ) -> Decimal:
        if result["status"] != "filled":
            return previous
        current = Decimal(str(result["realized_pnl"]))
        closed_pnls.append(float(current - previous))
        return current
