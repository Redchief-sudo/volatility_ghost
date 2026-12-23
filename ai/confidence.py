from __future__ import annotations

from collections.abc import Iterable

from ai.models.base_model import ModelPrediction


def conservative_confidence(predictions: Iterable[ModelPrediction]) -> float:
    values = [prediction.confidence for prediction in predictions]
    return min(values) if values else 0.0
