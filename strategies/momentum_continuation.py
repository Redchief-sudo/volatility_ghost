from __future__ import annotations

from typing import Sequence

from core.models import SignalDecision
from strategies.base import BaseStrategy, StrategyError


class MomentumContinuationStrategy(BaseStrategy):
    """Momentum continuation strategy that follows recent trend strength."""

    name = "momentum_continuation"

    def __init__(self, lookback: int = 5, threshold: float = 0.005):
        self.lookback = lookback
        self.threshold = threshold

    def generate_signal(
        self, prices: Sequence[float] | None, volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        if prices is None:
            raise StrategyError("prices cannot be None")

        normalized = self._normalize_prices(prices)
        if len(normalized) < self.lookback + 1:
            return SignalDecision(signal="neutral", strength=0.0, reason="insufficient history")

        recent = normalized[-self.lookback - 1 :]
        if any(price <= 0 for price in recent):
            return SignalDecision(signal="neutral", strength=0.0, reason="non-positive price in window")
        returns = [recent[i + 1] / recent[i] - 1 for i in range(len(recent) - 1)]
        avg_return = sum(returns) / len(returns)

        if avg_return > self.threshold:
            signal = "buy"
            strength = min(1.0, avg_return / (self.threshold * 10))
        elif avg_return < -self.threshold:
            signal = "sell"
            strength = min(1.0, abs(avg_return) / (self.threshold * 10))
        else:
            signal = "neutral"
            strength = 0.0

        return SignalDecision(
            signal=signal,
            strength=strength,
            reason="momentum continuation based on recent returns",
            metadata={"avg_return": avg_return, "lookback": self.lookback},
        )
