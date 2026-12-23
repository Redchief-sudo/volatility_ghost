from __future__ import annotations

from typing import Sequence

from core.models import SignalDecision
from strategies.base import BaseStrategy, StrategyError


class VolatilityFadeStrategy(BaseStrategy):
    """Volatility fade strategy that trades mean reversion after a spike."""

    name = "volatility_fade"

    def __init__(self, lookback: int = 5, threshold: float = 0.02):
        self.lookback = lookback
        self.threshold = threshold

    def generate_signal(
        self, prices: Sequence[float] | None, volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        if prices is None:
            raise StrategyError("prices cannot be None")

        normalized = self._normalize_prices(prices)
        if len(normalized) < self.lookback + 2:
            return SignalDecision(signal="neutral", strength=0.0, reason="insufficient history")

        window = normalized[-self.lookback - 1 : -1]
        current = normalized[-1]
        mean = sum(window) / len(window)
        volatility = max(window) - min(window)

        if volatility <= 0:
            return SignalDecision(signal="neutral", strength=0.0, reason="flat volatility")

        deviation = (current - mean) / mean
        # Strength is 0 at the threshold and saturates at 3x the threshold.
        excess = (abs(deviation) - self.threshold) / (2 * self.threshold)
        if deviation > self.threshold:
            signal = "sell"
            strength = min(1.0, excess)
        elif deviation < -self.threshold:
            signal = "buy"
            strength = min(1.0, excess)
        else:
            signal = "neutral"
            strength = 0.0

        return SignalDecision(
            signal=signal,
            strength=strength,
            reason="volatility fade around mean",
            metadata={"mean": mean, "deviation": deviation, "volatility": volatility},
        )
