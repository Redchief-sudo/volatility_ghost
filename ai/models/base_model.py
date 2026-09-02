from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True, slots=True)
class ModelPrediction:
    signal: str
    confidence: float
    reason: str
    evidence: dict[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.signal not in {"buy", "sell", "neutral"}:
            raise ValueError("signal must be buy, sell, or neutral")
        if not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")


class BaseModel(ABC):
    name: str = "base"

    @abstractmethod
    def predict(self, features: Mapping[str, float]) -> ModelPrediction:
        raise NotImplementedError
