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
        maximum_volume_spike: float = 5.0,
    ):
        from ai.models.momentum_model import MomentumModel
        from ai.models.regime_model import RegimeModel

        self.controller = AIController(
            momentum=MomentumModel(minimum_return=minimum_return),
            regime=RegimeModel(maximum_volatility=maximum_volatility, maximum_volume_spike=maximum_volume_spike),
            minimum_confidence=minimum_confidence,
        )

    def generate_signal(
        self, prices: Sequence[float] | None, volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        if prices is None:
            raise StrategyError("prices cannot be None")
        normalized = self._normalize_prices(prices)
        if volumes is not None and len(volumes) != len(normalized):
            raise StrategyError("volumes must align 1:1 with prices")
        return self.controller.evaluate(
            normalized, [float(v) for v in volumes] if volumes is not None else None
        )
