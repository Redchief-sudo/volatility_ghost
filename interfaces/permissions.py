from __future__ import annotations

from dataclasses import dataclass

from core.constants import RuntimeMode


@dataclass(frozen=True, slots=True)
class TradingPermissions:
    mode: RuntimeMode
    allow_order_submission: bool

    def validate(self) -> None:
        if self.mode is not RuntimeMode.LIVE and self.allow_order_submission:
            raise ValueError("external order submission is only valid in live mode")
