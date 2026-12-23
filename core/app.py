from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Optional

from core.orchestrator import Orchestrator
from execution.executor import PaperExecutionEngine
from risk.sizing import RiskManager
from strategies.breakout_ignition import BreakoutIgnitionStrategy


class TradingApp:
    """High-level entrypoint for strategy execution and paper trading."""

    def __init__(
        self,
        strategy: Optional[Any] = None,
        risk_manager: Optional[Any] = None,
        executor: Optional[Any] = None,
        risk_guardian: Optional[Any] = None,
    ):
        self.strategy = strategy or BreakoutIgnitionStrategy()
        self.risk_manager = risk_manager or RiskManager(risk_fraction=0.01)
        self.orchestrator = Orchestrator(strategy=self.strategy, risk_manager=self.risk_manager)
        self.executor = executor or PaperExecutionEngine()
        self.risk_guardian = risk_guardian

    def run_once(
        self,
        balance: float,
        prices: Any,
        entry: float,
        stop_loss: float,
        symbol: str = "BTCUSDT",
        risk_fraction: float = 0.01,
        mark_price: Optional[float] = None,
        equity_history: Optional[Sequence[float]] = None,
    ) -> dict[str, Any]:
        if self.risk_guardian is not None:
            allowed, reason = self.risk_guardian.assess(balance, equity_history)
            if not allowed:
                return {
                    "signal": "neutral",
                    "size": None,
                    "plan": None,
                    "signal_payload": None,
                    "risk_rejection": reason,
                }

        decision = self.orchestrator.process(
            balance=balance,
            entry=entry,
            stop_loss=stop_loss,
            prices=prices,
            symbol=symbol,
            risk_fraction=risk_fraction,
        )

        if decision["plan"] is not None:
            mark = entry if mark_price is None else mark_price
            execution_result = self.executor.execute_plan(
                plan=decision["plan"],
                mark_price=mark,
            )
            decision["execution"] = execution_result

        return decision
