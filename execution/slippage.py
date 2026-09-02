from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from statistics import mean
from typing import Sequence


@dataclass
class FillObservation:
    side: str
    expected_price: Decimal
    filled_price: Decimal
    quantity: Decimal
    timestamp: float


@dataclass
class SlippageEstimate:
    bps: float
    sample_count: int
    confidence: str


class SlippageEstimator:
    """Tracks realized execution slippage against a reference price.

    Slippage is signed by side: buys report positive when filled above the
    reference; sells report positive when filled below the reference. The
    estimator returns an estimate only when enough samples are available.
    """

    def __init__(self, min_samples: int = 10, max_history: int = 1_000):
        if min_samples <= 0:
            raise ValueError("min_samples must be positive")
        if max_history < min_samples:
            raise ValueError("max_history must be at least min_samples")
        self.min_samples = min_samples
        self.max_history = max_history
        self.observations: list[FillObservation] = []

    def record(
        self,
        side: str,
        expected_price: Decimal,
        filled_price: Decimal,
        quantity: Decimal,
        timestamp: float,
    ) -> None:
        if expected_price <= 0 or filled_price <= 0 or quantity <= 0:
            return
        self.observations.append(
            FillObservation(
                side=side,
                expected_price=expected_price,
                filled_price=filled_price,
                quantity=quantity,
                timestamp=timestamp,
            )
        )
        if len(self.observations) > self.max_history:
            self.observations = self.observations[-self.max_history :]

    def estimate(self, side: str | None = None) -> SlippageEstimate | None:
        samples = self.observations
        if side is not None:
            samples = [o for o in samples if o.side == side]
        if len(samples) < self.min_samples:
            return None
        values_bps: list[float] = []
        for obs in samples:
            diff = obs.filled_price - obs.expected_price
            if obs.side == "sell":
                diff = -diff
            bps = float(diff / obs.expected_price * Decimal("10000"))
            values_bps.append(bps)
        avg = mean(values_bps)
        confidence = "low" if len(samples) < 30 else "medium" if len(samples) < 100 else "high"
        return SlippageEstimate(bps=avg, sample_count=len(samples), confidence=confidence)

    def estimate_from_result(
        self,
        side: str,
        expected_price: Decimal,
        result: dict[str, object],
        timestamp: float | None = None,
    ) -> SlippageEstimate | None:
        fill_price = result.get("fill_price")
        size = result.get("size") or result.get("filled_size")
        if fill_price is None or size is None:
            return self.estimate(side)
        self.record(
            side=side,
            expected_price=expected_price,
            filled_price=Decimal(str(fill_price)),
            quantity=Decimal(str(size)),
            timestamp=timestamp or 0.0,
        )
        return self.estimate(side)

    def reset(self) -> None:
        self.observations.clear()
