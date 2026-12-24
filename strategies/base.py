from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Sequence

from core.models import SignalDecision


class StrategyError(ValueError):
    """Raised when a strategy cannot produce a valid signal."""


class BaseStrategy(ABC):
    """Base interface for all trading strategies."""

    name: str = "base"

    @abstractmethod
    def generate_signal(
        self, prices: Sequence[float] | Any, volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        """Return a signal from completed-bar closes (oldest first).

        ``volumes``, when given, is aligned 1:1 with ``prices``.
        """
        raise NotImplementedError

    def _normalize_prices(self, prices: Sequence[float] | Any) -> list[float]:
        if isinstance(prices, (list, tuple)):
            return [float(price) for price in prices]
        if isinstance(prices, dict):
            return [float(value) for value in prices.values()]
        raise StrategyError("prices must be a sequence of numeric values")
