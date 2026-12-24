from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Dict, Optional

from core.models import ExecutionPlan, SignalDecision


class Orchestrator:
    """Turns a strategy signal plus risk sizing into an execution plan.

    Spot is long-only: a ``buy`` opens/adds to a long and requires
    ``stop_loss < entry``; a ``sell`` only closes an existing long
    (``current_position > 0``) and is sized to that position.
    """

    def __init__(self, strategy: Optional[Any] = None, risk_manager: Optional[Any] = None, *, long_only: bool = True):
        self.strategy = strategy
        self.risk_manager = risk_manager
        self.long_only = long_only

    def process(
        self,
        balance: float,
        entry: float,
        stop_loss: float,
        prices: Any,
        symbol: str = "BTCUSDT",
        risk_fraction: float = 0.01,
        *,
        volumes: Sequence[float] | None = None,
        current_position: float = 0.0,
    ) -> Dict[str, Any]:
        if balance <= 0:
            raise ValueError("balance must be positive")
        if entry <= 0 or stop_loss <= 0:
            raise ValueError("entry and stop_loss must be positive")
        if entry == stop_loss:
            raise ValueError("entry and stop_loss must differ")
        if current_position < 0:
            raise ValueError("current_position cannot be negative on a long-only venue")

        signal_name = "neutral"
        signal_payload: Any = None
        if self.strategy is not None:
            signal_payload = self.strategy.generate_signal(prices, volumes=volumes)
            signal_name = signal_payload.signal if isinstance(signal_payload, SignalDecision) else str(signal_payload)

        plan: ExecutionPlan | None = None
        size: Optional[float] = None
        rejection: str | None = None

        if signal_name == "buy":
            if stop_loss >= entry:
                rejection = "long entry requires stop_loss below entry"
            elif self.risk_manager is not None:
                size = self.risk_manager.calculate_position_size(
                    balance=balance, entry=entry, stop_loss=stop_loss, risk_fraction=risk_fraction
                )
                plan = ExecutionPlan(
                    symbol=symbol, side="buy", size=size, entry=entry, stop_loss=stop_loss,
                    metadata={"risk_fraction": risk_fraction, "intent": "open_long"},
                )
        elif signal_name == "sell":
            if current_position > 0:
                size = current_position
                plan = ExecutionPlan(symbol=symbol, side="sell", size=size, entry=entry, metadata={"intent": "close_long"})
            elif self.long_only:
                rejection = "sell signal ignored: no long position to close on a long-only venue"

        result: Dict[str, Any] = {
            "signal": signal_name,
            "size": size,
            "plan": plan.to_dict() if plan is not None else None,
            "signal_payload": signal_payload.to_dict() if isinstance(signal_payload, SignalDecision) else signal_payload,
        }
        if rejection is not None:
            result["plan_rejection"] = rejection
        return result
