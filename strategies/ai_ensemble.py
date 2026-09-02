from __future__ import annotations

from collections.abc import Sequence

from ai.controller import AIController
from core.models import SignalDecision
from strategies.base import BaseStrategy, StrategyError


class AIEnsembleStrategy(BaseStrategy):
    """Strategy adapter for the transparent momentum/regime model ensemble."""

    name = "ai_ensemble"

    def __init__(
        self,
        minimum_return: float = 0.005,
        maximum_volatility: float = 0.05,
        minimum_confidence: float = 0.5,
    ):
        from ai.models.momentum_model import MomentumModel
        from ai.models.regime_model import RegimeModel

        self.controller = AIController(
            momentum=MomentumModel(minimum_return=minimum_return),
            regime=RegimeModel(maximum_volatility=maximum_volatility),
            minimum_confidence=minimum_confidence,
        )

    def generate_signal(self, prices: Sequence[float] | None) -> SignalDecision:
        if prices is None:
            raise StrategyError("prices cannot be None")
        return self.controller.evaluate(self._normalize_prices(prices))
