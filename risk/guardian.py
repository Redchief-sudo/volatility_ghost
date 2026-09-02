from __future__ import annotations

from risk.kill_switch import KillSwitch
from risk.limits import RiskLimits


class RiskGuardian:
    def __init__(self, limits: RiskLimits, kill_switch: KillSwitch | None = None):
        self.limits = limits
        self.kill_switch = kill_switch or KillSwitch()

    def assess(self, equity: float) -> tuple[bool, str | None]:
        if not self.kill_switch.permits_trading():
            return False, self.kill_switch.reason or "kill switch engaged"
        allowed, reason = self.limits.trading_allowed(equity)
        if not allowed and reason is not None:
            self.kill_switch.engage(reason)
        return allowed, reason
