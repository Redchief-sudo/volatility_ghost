from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class RiskLimits:
    starting_equity: float
    max_daily_loss_fraction: float
    max_drawdown_fraction: float
    peak_equity: float | None = None

    def __post_init__(self) -> None:
        if self.starting_equity <= 0:
            raise ValueError("starting_equity must be positive")
        if not 0 < self.max_daily_loss_fraction <= 1:
            raise ValueError("max_daily_loss_fraction must be between 0 and 1")
        if not 0 < self.max_drawdown_fraction <= 1:
            raise ValueError("max_drawdown_fraction must be between 0 and 1")
        self.peak_equity = self.starting_equity

    def trading_allowed(self, equity: float) -> tuple[bool, str | None]:
        if equity <= 0:
            return False, "equity is depleted"
        self.peak_equity = max(self.peak_equity or equity, equity)
        daily_loss = (self.starting_equity - equity) / self.starting_equity
        drawdown = ((self.peak_equity or equity) - equity) / (self.peak_equity or equity)
        if daily_loss >= self.max_daily_loss_fraction:
            return False, "daily loss limit reached"
        if drawdown >= self.max_drawdown_fraction:
            return False, "maximum drawdown reached"
        return True, None
