from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Protocol


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(slots=True)
class RiskLimitState:
    """Persistable state behind drawdown and daily-loss limits."""

    peak_equity: Decimal
    day: date
    day_start_equity: Decimal


class RiskStateStore(Protocol):
    def load_risk_state(self) -> RiskLimitState | None: ...

    def save_risk_state(self, state: RiskLimitState) -> None: ...


@dataclass(slots=True)
class RiskLimits:
    """Daily-loss and peak-to-trough drawdown limits.

    The daily baseline resets at each UTC midnight to the first equity
    observed on the new day. Peak equity and the daily baseline survive
    restarts when a ``store`` is supplied.
    """

    starting_equity: float | Decimal
    max_daily_loss_fraction: float
    max_drawdown_fraction: float
    clock: Callable[[], datetime] = field(default=_utc_now)
    store: RiskStateStore | None = None
    state: RiskLimitState = field(init=False)

    def __post_init__(self) -> None:
        starting = Decimal(str(self.starting_equity))
        if starting <= 0:
            raise ValueError("starting_equity must be positive")
        if not 0 < self.max_daily_loss_fraction <= 1:
            raise ValueError("max_daily_loss_fraction must be between 0 and 1")
        if not 0 < self.max_drawdown_fraction <= 1:
            raise ValueError("max_drawdown_fraction must be between 0 and 1")
        restored = self.store.load_risk_state() if self.store is not None else None
        self.state = restored or RiskLimitState(
            peak_equity=starting, day=self.clock().date(), day_start_equity=starting
        )

    @property
    def peak_equity(self) -> Decimal:
        return self.state.peak_equity

    def trading_allowed(self, equity: float | Decimal) -> tuple[bool, str | None]:
        value = Decimal(str(equity))
        today = self.clock().astimezone(timezone.utc).date()
        changed = False
        if today != self.state.day:
            self.state.day = today
            self.state.day_start_equity = value
            changed = True
        if value > self.state.peak_equity:
            self.state.peak_equity = value
            changed = True
        if changed and self.store is not None:
            self.store.save_risk_state(self.state)

        if value <= 0:
            return False, "equity is depleted"
        daily_loss = (self.state.day_start_equity - value) / self.state.day_start_equity
        drawdown = (self.state.peak_equity - value) / self.state.peak_equity
        if daily_loss >= Decimal(str(self.max_daily_loss_fraction)):
            return False, "daily loss limit reached"
        if drawdown >= Decimal(str(self.max_drawdown_fraction)):
            return False, "maximum drawdown reached"
        return True, None
