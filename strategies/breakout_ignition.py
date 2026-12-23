from __future__ import annotations

from typing import Sequence

from core.models import SignalDecision
from strategies.base import BaseStrategy, StrategyError


class BreakoutIgnitionStrategy(BaseStrategy):
    """Momentum breakout strategy that reacts to range expansion."""

    name = "breakout_ignition"

    def __init__(self, lookback: int = 3, threshold: float = 0.01):
        self.lookback = lookback
        self.threshold = threshold

    def generate_signal(
        self, prices: Sequence[float] | None, volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        if prices is None:
            raise StrategyError("prices cannot be None")

        normalized = self._normalize_prices(prices)
        signal_name = generate_breakout_signal(normalized, lookback=self.lookback, threshold=self.threshold)
        strength = self._signal_strength(normalized, signal_name)
        return SignalDecision(
            signal=signal_name,
            strength=strength,
            reason=f"breakout over {self.lookback}-bar range" if signal_name != "neutral" else "price stayed inside recent range",
        )

    def _signal_strength(self, prices: Sequence[float], signal_name: str) -> float:
        if not prices:
            return 0.0
        if signal_name == "neutral":
            return 0.0

        current = prices[-1]
        prior_prices = prices[:-1]
        if not prior_prices:
            return 0.0

        if signal_name == "buy":
            prior_high = max(prior_prices)
            return min(1.0, abs(current - prior_high) / max(abs(prior_high), 1.0))

        prior_low = min(prior_prices)
        return min(1.0, abs(prior_low - current) / max(abs(prior_low), 1.0))


def generate_breakout_signal(prices: Sequence[float], lookback: int = 3, threshold: float = 0.01) -> str:
    """Return buy, sell, or neutral based on a breakout of the recent range."""

    if not prices:
        return "neutral"

    normalized = [float(price) for price in prices]
    if len(normalized) < 2:
        return "neutral"

    if lookback is None or lookback <= 0:
        lookback = 1
    if threshold < 0:
        raise ValueError("threshold must be non-negative")

    if len(normalized) <= lookback:
        prior_prices = normalized[:-1]
    else:
        prior_prices = normalized[-lookback - 1 : -1]

    if not prior_prices:
        return "neutral"

    current_price = normalized[-1]
    prior_high = max(prior_prices)
    prior_low = min(prior_prices)

    if current_price > prior_high * (1 + threshold):
        return "buy"
    if current_price < prior_low * (1 - threshold):
        return "sell"

    return "neutral"
