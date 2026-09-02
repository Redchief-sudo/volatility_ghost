from __future__ import annotations

from typing import Optional


class RiskManager:
    """Position sizing engine with hard validation."""

    def __init__(
        self, risk_fraction: float = 0.01, max_position_fraction: float = 1.0
    ):
        if not 0 < max_position_fraction <= 1:
            raise ValueError("max_position_fraction must be between 0 and 1")
        self.risk_fraction = risk_fraction
        self.max_position_fraction = max_position_fraction

    def calculate_position_size(
        self,
        balance: float,
        entry: float,
        stop_loss: float,
        risk_fraction: Optional[float] = None,
    ) -> float:
        fraction = self.risk_fraction if risk_fraction is None else risk_fraction
        risk_size = calculate_position_size(
            balance, entry, stop_loss, risk_fraction=fraction
        )
        capital_size = balance * self.max_position_fraction / entry
        return min(risk_size, capital_size)


def calculate_position_size(balance: float, entry: float, stop_loss: float, risk_fraction: float = 0.01) -> float:
    """Compute position size from account balance and risk distance."""

    if balance <= 0:
        raise ValueError("balance must be positive")
    if entry <= 0 or stop_loss <= 0:
        raise ValueError("entry and stop_loss must be positive")
    if entry == stop_loss:
        raise ValueError("entry and stop_loss must differ")
    if risk_fraction <= 0:
        raise ValueError("risk_fraction must be positive")
    if risk_fraction > 1:
        raise ValueError("risk_fraction must be <= 1")

    risk_distance = abs(entry - stop_loss)
    if risk_distance == 0:
        raise ValueError("risk distance must be positive")

    return balance * risk_fraction / risk_distance
