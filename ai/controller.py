from __future__ import annotations

from collections.abc import Sequence

from ai.confidence import conservative_confidence
from ai.feature_builder import build_features
from ai.models.base_model import ModelPrediction
from ai.models.momentum_model import MomentumModel
from ai.models.regime_model import RegimeModel
from core.models import SignalDecision


class AIController:
    """Explainable model coordinator that fails closed to a neutral signal."""

    def __init__(
        self,
        momentum: MomentumModel | None = None,
        regime: RegimeModel | None = None,
        minimum_confidence: float = 0.5,
    ):
        if not 0 <= minimum_confidence <= 1:
            raise ValueError("minimum_confidence must be between 0 and 1")
        self.momentum = momentum or MomentumModel()
        self.regime = regime or RegimeModel()
        self.minimum_confidence = minimum_confidence

    def evaluate(
        self, prices: Sequence[float], volumes: Sequence[float] | None = None
    ) -> SignalDecision:
        features = build_features(prices, volumes)
        if not features:
            return SignalDecision(
                signal="neutral",
                strength=0.0,
                reason="insufficient validated feature history",
            )

        momentum = self.momentum.predict(features)
        regime = self.regime.predict(features)
        confidence = conservative_confidence((momentum, regime))
        signal = momentum.signal
        if (
            signal == "neutral"
            or regime.evidence.get("return_volatility", float("inf"))
            > self.regime.maximum_volatility
            or confidence < self.minimum_confidence
        ):
            signal = "neutral"

        return SignalDecision(
            signal=signal,
            strength=confidence if signal != "neutral" else 0.0,
            reason=f"{momentum.reason}; {regime.reason}",
            metadata={
                "features": features,
                "model_predictions": [
                    _prediction_payload(momentum),
                    _prediction_payload(regime),
                ],
                "minimum_confidence": self.minimum_confidence,
            },
        )


def _prediction_payload(prediction: ModelPrediction) -> dict[str, object]:
    return {
        "signal": prediction.signal,
        "confidence": prediction.confidence,
        "reason": prediction.reason,
        "evidence": prediction.evidence,
    }
