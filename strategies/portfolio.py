from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from core.models import SignalDecision
from strategies.base import BaseStrategy


@dataclass
class StrategyAllocation:
    strategy: BaseStrategy
    weight: float
    symbol: str


@dataclass
class PortfolioSignal:
    signals: list[dict[str, Any]]
    aggregate: str
    timestamp: str | None = None


class MultiStrategyPortfolio:
    """Combines multiple strategies into a single portfolio-level decision.

    The aggregate signal is a strength-weighted vote across child strategies.
    It is a signal combiner only: position sizing and portfolio risk are
    enforced downstream by the runtime's sizer and pre-trade gate.
    """

    def __init__(self, allocations: Sequence[StrategyAllocation]):
        if not allocations:
            raise ValueError("allocations cannot be empty")
        total = sum(allocation.weight for allocation in allocations)
        if total <= 0:
            raise ValueError("total allocation weight must be positive")
        self.allocations = allocations

    def generate_signal(
        self,
        prices: Sequence[float],
        *,
        volumes: Sequence[float] | None = None,
        timestamp: str | None = None,
    ) -> PortfolioSignal:
        buy_score = 0.0
        sell_score = 0.0
        signals: list[dict[str, Any]] = []
        for allocation in self.allocations:
            decision = allocation.strategy.generate_signal(prices)
            strength = decision.strength * allocation.weight
            signals.append(
                {
                    "strategy": allocation.strategy.name,
                    "symbol": allocation.symbol,
                    "signal": decision.signal,
                    "strength": decision.strength,
                    "weighted_strength": strength,
                    "reason": decision.reason,
                }
            )
            if decision.signal == "buy":
                buy_score += strength
            elif decision.signal == "sell":
                sell_score += strength

        if buy_score > sell_score and buy_score > 0:
            aggregate = "buy"
        elif sell_score > buy_score and sell_score > 0:
            aggregate = "sell"
        else:
            aggregate = "neutral"

        return PortfolioSignal(
            signals=signals,
            aggregate=aggregate,
            timestamp=timestamp,
        )

    def allocations_dict(self) -> dict[str, float]:
        return {
            allocation.strategy.name: allocation.weight
            for allocation in self.allocations
        }
