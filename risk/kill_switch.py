from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


class KillSwitchStore(Protocol):
    def load_kill_switch(self) -> tuple[bool, str | None]: ...

    def save_kill_switch(self, engaged: bool, reason: str | None) -> None: ...


@dataclass(slots=True)
class KillSwitch:
    """Latching trading halt. With a store, an engaged switch survives
    process restarts and can only be cleared by an explicit ``reset``."""

    engaged: bool = False
    reason: str | None = None
    store: KillSwitchStore | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if self.store is not None:
            stored_engaged, stored_reason = self.store.load_kill_switch()
            if stored_engaged:
                self.engaged = True
                self.reason = stored_reason

    def engage(self, reason: str) -> None:
        if not reason.strip():
            raise ValueError("kill-switch reason is required")
        self.engaged = True
        self.reason = reason
        if self.store is not None:
            self.store.save_kill_switch(True, reason)

    def reset(self, note: str | None = None) -> None:
        """Clear the halt. ``note`` (who reset it and why) is kept as the
        disengaged record's reason, so the reset is attributable."""
        self.engaged = False
        self.reason = None
        if self.store is not None:
            self.store.save_kill_switch(False, note)

    def permits_trading(self) -> bool:
        return not self.engaged
