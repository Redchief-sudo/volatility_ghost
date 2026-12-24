from __future__ import annotations

from abc import ABC, abstractmethod
import logging
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN


logger = logging.getLogger(__name__)


def _decimal(value: float | str | Decimal) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


@dataclass(frozen=True)
class Slice:
    quantity: Decimal
    deadline: float


class ExecutionAlgorithm(ABC):
    """Base class for scheduling order slices."""

    @abstractmethod
    def schedule(
        self,
        total_quantity: Decimal,
        duration_seconds: float,
        num_slices: int,
    ) -> list[Slice]:
        raise NotImplementedError


class TWAPAlgorithm(ExecutionAlgorithm):
    """Time-weighted average price: equal quantity slices at equal intervals."""

    def schedule(
        self,
        total_quantity: Decimal,
        duration_seconds: float,
        num_slices: int,
    ) -> list[Slice]:
        if num_slices <= 0:
            raise ValueError("num_slices must be positive")
        if duration_seconds <= 0:
            raise ValueError("duration_seconds must be positive")
        if total_quantity <= 0:
            raise ValueError("total_quantity must be positive")
        interval = duration_seconds / num_slices
        base = total_quantity / Decimal(num_slices)
        slices: list[Slice] = []
        now = time.monotonic()
        cumulative = Decimal("0")
        for i in range(1, num_slices + 1):
            target = (total_quantity * Decimal(i)) / Decimal(num_slices)
            slice_qty = target - cumulative
            slices.append(Slice(quantity=slice_qty, deadline=now + i * interval))
            cumulative = target
        return slices


class VWAPAlgorithm(ExecutionAlgorithm):
    """Volume-weighted schedule following an intraday-style volume profile.

    ``volume_profile`` (relative weights, any length) is resampled to
    ``num_slices`` buckets by piecewise-linear interpolation. Without a
    supplied profile a symmetric bell-shaped default is used. Slice
    quantities always sum exactly to ``total_quantity``; the final slice
    absorbs rounding residue.
    """

    _DEFAULT_PROFILE = (
        Decimal("0.06"), Decimal("0.10"), Decimal("0.16"), Decimal("0.20"),
        Decimal("0.20"), Decimal("0.16"), Decimal("0.10"), Decimal("0.02"),
    )

    def __init__(self, volume_profile: list[Decimal] | tuple[Decimal, ...] | None = None, quantum: Decimal = Decimal("0.00000001")):
        profile = tuple(_decimal(w) for w in (volume_profile or self._DEFAULT_PROFILE))
        if not profile or any(w < 0 for w in profile) or sum(profile) <= 0:
            raise ValueError("volume_profile must contain nonnegative weights with a positive sum")
        if quantum <= 0:
            raise ValueError("quantum must be positive")
        self.profile = profile
        self.quantum = quantum

    def _weights(self, n: int) -> list[Decimal]:
        src = self.profile
        if n == len(src):
            return list(src)
        if len(src) == 1:
            return [Decimal("1")] * n
        weights: list[Decimal] = []
        for i in range(n):
            pos = Decimal(i) * Decimal(len(src) - 1) / Decimal(max(n - 1, 1))
            lo = int(pos)
            hi = min(lo + 1, len(src) - 1)
            frac = pos - Decimal(lo)
            weights.append(src[lo] * (1 - frac) + src[hi] * frac)
        if sum(weights) <= 0:
            return [Decimal("1")] * n
        return weights

    def schedule(self, total_quantity: Decimal, duration_seconds: float, num_slices: int) -> list[Slice]:
        if num_slices <= 0:
            raise ValueError("num_slices must be positive")
        if duration_seconds <= 0:
            raise ValueError("duration_seconds must be positive")
        if total_quantity <= 0:
            raise ValueError("total_quantity must be positive")
        weights = self._weights(num_slices)
        total_weight = sum(weights, Decimal("0"))
        interval = duration_seconds / num_slices
        now = time.monotonic()
        slices: list[Slice] = []
        allocated = Decimal("0")
        for i, weight in enumerate(weights, start=1):
            if i == num_slices:
                qty = total_quantity - allocated
            else:
                qty = (total_quantity * weight / total_weight).quantize(self.quantum, rounding=ROUND_DOWN)
            slices.append(Slice(quantity=qty, deadline=now + i * interval))
            allocated += qty
        return slices


# AlgorithmExecutor (which sent slices straight to an ExchangeClient) was
# removed in Phase I-A remediation: it bypassed the single dispatch path
# (OrderManager: fencing, write-ahead journal, request deadlines) and was not
# used anywhere. Slices scheduled here must be submitted through OrderManager.
