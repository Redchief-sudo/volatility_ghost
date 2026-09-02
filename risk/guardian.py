from __future__ import annotations

from collections.abc import Sequence

from risk.anomaly import is_anomalous
from risk.kill_switch import KillSwitch
from risk.limits import RiskLimits


class RiskGuardian:
    def __init__(
        self,
        limits: RiskLimits,
        kill_switch: KillSwitch | None = None,
        *,
        anomaly_threshold: float = 6.0,
    ):
        self.limits = limits
        self.kill_switch = kill_switch or KillSwitch()
        self.anomaly_threshold = anomaly_threshold

    def assess(
        self,
        equity: float,
        equity_history: Sequence[float] | None = None,
    ) -> tuple[bool, str | None]:
        if not self.kill_switch.permits_trading():
            return False, self.kill_switch.reason or "kill switch engaged"
        allowed, reason = self.limits.trading_allowed(equity)
        if not allowed and reason is not None:
            self.kill_switch.engage(reason)
            return allowed, reason
        if equity_history is not None and is_anomalous(
            equity, equity_history, threshold=self.anomaly_threshold
        ):
            reason = "anomalous equity movement detected"
            self.kill_switch.engage(reason)
            return False, reason
        return allowed, reason
