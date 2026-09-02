from __future__ import annotations

from typing import Any, Dict, Optional

from core.models import ExecutionPlan, SignalDecision


class Orchestrator:
    """Coordinates strategy signals, risk sizing, and trade planning."""

    def __init__(self, strategy: Optional[Any] = None, risk_manager: Optional[Any] = None):
        self.strategy = strategy
        self.risk_manager = risk_manager

    def process(
        self,
        balance: float,
        entry: float,
        stop_loss: float,
        prices: Any,
        symbol: str = "BTCUSDT",
        risk_fraction: float = 0.01,
    ) -> Dict[str, Any]:
        if balance <= 0:
            raise ValueError("balance must be positive")
        if entry <= 0 or stop_loss <= 0:
            raise ValueError("entry and stop_loss must be positive")
        if entry == stop_loss:
            raise ValueError("entry and stop_loss must differ")

        signal_name = "neutral"
        signal_payload = None

        if self.strategy is not None:
            signal_payload = self.strategy.generate_signal(prices)
            if isinstance(signal_payload, SignalDecision):
                signal_name = signal_payload.signal
            elif isinstance(signal_payload, str):
                signal_name = signal_payload
            else:
                signal_name = str(signal_payload)

        size: Optional[float] = None
        if self.risk_manager is not None:
            size = self.risk_manager.calculate_position_size(
                balance=balance,
                entry=entry,
                stop_loss=stop_loss,
                risk_fraction=risk_fraction,
            )

        plan = None
        if signal_name in {"buy", "sell"} and size is not None:
            plan = ExecutionPlan(
                symbol=symbol,
                side=signal_name,
                size=size,
                entry=entry,
                stop_loss=stop_loss,
                metadata={"risk_fraction": risk_fraction},
            )

        return {
            "signal": signal_name,
            "size": size,
            "plan": plan.to_dict() if plan is not None else None,
            "signal_payload": signal_payload.to_dict() if isinstance(signal_payload, SignalDecision) else signal_payload,
        }
