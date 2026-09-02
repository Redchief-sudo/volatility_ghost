from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Any

from execution.exchange.base import ExchangeClient, LiveOrderResult

logger = logging.getLogger(__name__)


def _decimal(value: float | str | Decimal) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


@dataclass(frozen=True)
class Slice:
    quantity: Decimal
    deadline: float


class ExecutionAlgorithm:
    """Base class for scheduling order slices."""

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
    """Volume-weighted average price proxy: slice sizes follow a rough volume
    profile. Without real-time volume forecasts the profile is deterministic,
    normally distributed around the midpoint of the execution window.
    """

    _PROFILE = [
        Decimal("0.06"),
        Decimal("0.10"),
        Decimal("0.16"),
        Decimal("0.20"),
        Decimal("0.20"),
        Decimal("0.16"),
        Decimal("0.10"),
        Decimal("0.02"),
    ]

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
        profile = self._PROFILE[:num_slices]
        if len(profile) < num_slices:
            extra = [Decimal("1")] * (num_slices - len(profile))
            profile = profile + extra
        total_weight = sum(profile, Decimal("0"))
        interval = duration_seconds / num_slices
        slices: list[Slice] = []
        now = time.monotonic()
        cumulative = Decimal("0")
        for i, weight in enumerate(profile, start=1):
            target = (total_quantity * weight) / total_weight + cumulative
            target = (target / total_quantity).quantize(Decimal("1.00000000")) * total_quantity
            slice_qty = max(target - cumulative, Decimal("0"))
            slices.append(Slice(quantity=slice_qty, deadline=now + i * interval))
            cumulative += slice_qty
        return slices


class AlgorithmExecutor:
    """Executes a sliced algorithm against an exchange client."""

    def __init__(
        self,
        exchange: ExchangeClient,
        symbol: str,
        side: str,
        algorithm: ExecutionAlgorithm,
        *,
        num_slices: int = 4,
        duration_seconds: float = 60.0,
        price_tolerance_bps: float = 50.0,
    ):
        if num_slices <= 0:
            raise ValueError("num_slices must be positive")
        if duration_seconds <= 0:
            raise ValueError("duration_seconds must be positive")
        self.exchange = exchange
        self.symbol = symbol
        self.side = side
        self.algorithm = algorithm
        self.num_slices = num_slices
        self.duration_seconds = duration_seconds
        self.price_tolerance_bps = Decimal(str(price_tolerance_bps))

    async def execute(
        self,
        total_quantity: Decimal,
        reference_price: Decimal,
        client_order_id_prefix: str,
    ) -> list[LiveOrderResult]:
        slices = self.algorithm.schedule(total_quantity, self.duration_seconds, self.num_slices)
        results: list[LiveOrderResult] = []
        for index, slice_ in enumerate(slices):
            slice_id = f"{client_order_id_prefix}-{index}"
            if slice_.quantity <= 0:
                continue
            now = time.monotonic()
            delay = max(0.0, slice_.deadline - now)
            if delay > 0:
                await asyncio.sleep(delay)
            result = await self._submit_slice(slice_id, slice_.quantity, reference_price)
            results.append(result)
            if result.status.value == "rejected":
                logger.warning(
                    "algo_slice_rejected",
                    extra={
                        "slice_id": slice_id,
                        "reason": result.reason,
                    },
                )
        return results

    async def _submit_slice(
        self,
        slice_id: str,
        quantity: Decimal,
        reference_price: Decimal,
    ) -> LiveOrderResult:
        quantity_str = f"{quantity:.8f}".rstrip("0").rstrip(".")
        if reference_price <= 0:
            return await self.exchange.place_market_order(
                self.symbol, self.side, quantity_str, slice_id
            )
        adjustment = Decimal("1") + (self.price_tolerance_bps / Decimal("10000"))
        limit_price = (
            reference_price * adjustment
            if self.side == "buy"
            else reference_price / adjustment
        )
        limit_price_str = f"{limit_price:.8f}".rstrip("0").rstrip(".")
        result = await self.exchange.place_limit_order(
            self.symbol,
            self.side,
            quantity_str,
            limit_price_str,
            slice_id,
            time_in_force="IOC",
        )
        return result


def schedule_slices(
    algorithm_name: str,
    total_quantity: Decimal,
    duration_seconds: float,
    num_slices: int,
) -> list[Slice]:
    algorithm: ExecutionAlgorithm
    if algorithm_name.lower() == "vwap":
        algorithm = VWAPAlgorithm()
    elif algorithm_name.lower() == "twap":
        algorithm = TWAPAlgorithm()
    else:
        raise ValueError(f"unknown algorithm: {algorithm_name}")
    return algorithm.schedule(total_quantity, duration_seconds, num_slices)


def round_quantity(quantity: Decimal, step: Decimal) -> Decimal:
    steps = (quantity / step).to_integral_value(rounding=ROUND_DOWN)
    return steps * step
