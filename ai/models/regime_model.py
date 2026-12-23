from __future__ import annotations

from collections.abc import Mapping, Sequence
from statistics import mean, stdev

from ai.models.base_model import BaseModel, ModelPrediction


class RegimeModel(BaseModel):
    """Detects market regime using volatility, trend strength, and volume."""

    name = "regime"

    def __init__(
        self,
        maximum_volatility: float = 0.05,
        minimum_trend: float = 0.0,
        maximum_volume_spike: float = 5.0,
    ):
        if maximum_volatility <= 0:
            raise ValueError("maximum_volatility must be positive")
        if minimum_trend < 0:
            raise ValueError("minimum_trend cannot be negative")
        if maximum_volume_spike <= 0:
            raise ValueError("maximum_volume_spike must be positive")
        self.maximum_volatility = maximum_volatility
        self.minimum_trend = minimum_trend
        self.maximum_volume_spike = maximum_volume_spike

    def predict(self, features: Mapping[str, float]) -> ModelPrediction:
        volatility = float(features.get("return_volatility", 0.0))
        trend = float(features.get("trend_spread", 0.0))
        volume_spike = float(features.get("relative_volume", 1.0))

        if volatility < 0 or volume_spike < 0:
            return ModelPrediction("neutral", 0.0, "regime features are invalid")

        regime = "normal"
        if volatility > self.maximum_volatility:
            regime = "volatile"
        elif abs(trend) < self.minimum_trend:
            regime = "chop"
        elif volume_spike > self.maximum_volume_spike:
            regime = "volume_spike"

        confidence = max(0.0, min(1.0, 1 - volatility / self.maximum_volatility))
        return ModelPrediction(
            "neutral",
            confidence,
            f"detected regime: {regime}",
            {
                "return_volatility": volatility,
                "trend_spread": trend,
                "relative_volume": volume_spike,
                "regime": regime,
            },
        )


class TrendFollowingModel(BaseModel):
    """Simple transparent trend model based on moving-average spread."""

    name = "trend_following"

    def __init__(self, minimum_trend: float = 0.005):
        if minimum_trend < 0:
            raise ValueError("minimum_trend cannot be negative")
        self.minimum_trend = minimum_trend

    def predict(self, features: Mapping[str, float]) -> ModelPrediction:
        trend = float(features.get("trend_spread", 0.0))
        if abs(trend) < self.minimum_trend:
            return ModelPrediction(
                "neutral",
                0.0,
                "trend spread below threshold",
                {"trend_spread": trend},
            )
        signal = "buy" if trend > 0 else "sell"
        confidence = min(1.0, abs(trend) / (self.minimum_trend * 4))
        return ModelPrediction(
            signal,
            confidence,
            "moving-average trend is directional",
            {"trend_spread": trend},
        )


class MeanReversionModel(BaseModel):
    """Transparent mean-reversion model based on RSI and recent return."""

    name = "mean_reversion"

    def __init__(
        self,
        oversold_threshold: float = 30.0,
        overbought_threshold: float = 70.0,
    ):
        if not 0 <= oversold_threshold < overbought_threshold <= 100:
            raise ValueError("invalid RSI thresholds")
        self.oversold_threshold = oversold_threshold
        self.overbought_threshold = overbought_threshold

    def predict(self, features: Mapping[str, float]) -> ModelPrediction:
        rsi = float(features.get("rsi", 50.0))
        short_return = float(features.get("short_return", 0.0))
        if rsi <= self.oversold_threshold and short_return < 0:
            return ModelPrediction(
                "buy",
                min(1.0, (self.oversold_threshold - rsi) / self.oversold_threshold),
                "RSI indicates oversold conditions",
                {"rsi": rsi, "short_return": short_return},
            )
        if rsi >= self.overbought_threshold and short_return > 0:
            return ModelPrediction(
                "sell",
                min(1.0, (rsi - self.overbought_threshold) / (100 - self.overbought_threshold)),
                "RSI indicates overbought conditions",
                {"rsi": rsi, "short_return": short_return},
            )
        return ModelPrediction(
            "neutral",
            0.0,
            "no mean-reversion signal",
            {"rsi": rsi, "short_return": short_return},
        )
