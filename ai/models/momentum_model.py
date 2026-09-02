from __future__ import annotations

from collections.abc import Mapping

from ai.models.base_model import BaseModel, ModelPrediction


class MomentumModel(BaseModel):
    """Transparent feature model; it is not represented as a trained ML model."""

    name = "momentum"

    def __init__(self, minimum_return: float = 0.005):
        if minimum_return <= 0:
            raise ValueError("minimum_return must be positive")
        self.minimum_return = minimum_return

    def predict(self, features: Mapping[str, float]) -> ModelPrediction:
        required = {"short_return", "trend_spread"}
        if not required.issubset(features):
            return ModelPrediction("neutral", 0.0, "required momentum features are absent")

        short_return = float(features["short_return"])
        trend_spread = float(features["trend_spread"])
        aligned = short_return * trend_spread > 0
        magnitude = min(1.0, abs(short_return) / (self.minimum_return * 4))
        if not aligned or abs(short_return) < self.minimum_return:
            return ModelPrediction(
                "neutral",
                0.0,
                "momentum and trend are not sufficiently aligned",
                {"short_return": short_return, "trend_spread": trend_spread},
            )
        signal = "buy" if short_return > 0 else "sell"
        return ModelPrediction(
            signal,
            magnitude,
            "short return and moving-average trend are aligned",
            {"short_return": short_return, "trend_spread": trend_spread},
        )
