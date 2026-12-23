"""Single-writer ownership and fenced dispatch (VG-10).

A lease alone does not stop split brain: a process suspended past its lease
can wake up and act after another process took over. Safety here rests on
three mechanisms that do not depend on the stale process noticing anything:

1. **Fencing token at the ledger.** Ownership carries a strictly increasing
   token. Every ledger write transaction re-checks it under the write lock
   (``Ledger.transaction``), so a stale owner cannot commit anything, and a
   request is journaled (``Ledger.begin_dispatch``) only by the current owner.
2. **Venue-enforced request deadline.** Every order request carries
   ``expires_at``, enforced by the venue itself, and ``authorize`` only issues
   a deadline that falls inside the current lease. A request the stale owner
   journaled before losing ownership is therefore dead at the venue by the
   time its lease has expired.
3. **Takeover waits, then reconciles.** A new owner may dispatch only after
   ``ready_at`` (previous lease expiry + clock skew, i.e. once every request
   the previous owner could have sent is expired at the venue) and after it
   has reconciled every journaled request that never concluded.

Every component that can submit orders (runtime, recovery tools, a future
watchdog) must obtain authorization from the same ``OwnershipManager``.
"""
from __future__ import annotations

import logging
import os
import socket
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from execution.exchange.base import VenueCapabilities
from persistence.ledger import DispatchRefused, Fenced, Ledger, OwnershipError

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class DispatchAuthorization:
    token: int
    expires_at: datetime
    issued_monotonic: float  # a request not sent within the deadline budget is abandoned


@dataclass(frozen=True, slots=True)
class OwnershipSettings:
    lease_seconds: float = 30.0
    request_deadline_seconds: float = 10.0
    renew_margin_seconds: float = 10.0

    def __post_init__(self) -> None:
        if self.request_deadline_seconds <= 0 or self.lease_seconds <= 0:
            raise ValueError("lease and request deadline must be positive")
        # A deadline must always fit inside a freshly renewed lease, with
        # room left to renew before it expires.
        if self.request_deadline_seconds + self.renew_margin_seconds > self.lease_seconds:
            raise ValueError("lease_seconds must exceed request_deadline_seconds + renew_margin_seconds")


def new_owner_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


class OwnershipManager:
    def __init__(
        self,
        ledger: Ledger,
        capabilities: VenueCapabilities,
        *,
        settings: OwnershipSettings | None = None,
        clock: Callable[[], datetime],
        owner_id: str | None = None,
    ):
        self.ledger = ledger
        self.capabilities = capabilities
        self.settings = settings or OwnershipSettings()
        self.clock = clock
        self.owner_id = owner_id or new_owner_id()
        self.token: int | None = None
        self.lease_expires_at: datetime | None = None
        self.ready_at: datetime | None = None
        self.reconciled = False
        self.fenced_reason: str | None = None
        if not capabilities.enforces_request_deadline:
            raise OwnershipError(
                f"venue {capabilities.venue!r} does not enforce request deadlines: a stale owner's in-flight request could not be bounded"
            )
        maximum = capabilities.max_request_deadline_seconds
        if maximum is not None and self.settings.request_deadline_seconds > maximum:
            raise OwnershipError(f"request deadline {self.settings.request_deadline_seconds}s exceeds venue maximum {maximum}s")

    # -------------------------------------------------------------- lease
    def acquire(self, *, min_token: int = 0) -> dict[str, Any]:
        grant = self.ledger.acquire_ownership(
            self.owner_id, self.settings.lease_seconds, skew_seconds=self.capabilities.max_clock_skew_seconds, min_token=min_token
        )
        self.token = grant["token"]
        self.lease_expires_at = grant["lease_expires_at"]
        self.ready_at = grant["ready_at"]
        self.reconciled = False
        logger.info("ownership_acquired", extra={"owner_id": self.owner_id, "token": self.token, "ready_at": self.ready_at.isoformat(), "clean_handover": grant["clean_handover"]})
        return grant

    def mark_reconciled(self) -> None:
        """Called once every journaled-but-unconcluded request has been
        resolved against the venue. Dispatch is refused until then."""
        self.reconciled = True

    def renew_if_due(self, *, through: datetime | None = None) -> None:
        """Renew well before expiry. ``through``: a replay process covers a
        time jump it is about to make (renewal still happens while the lease
        is live; an expired lease is never renewed)."""
        if self.token is None or self.lease_expires_at is None:
            raise Fenced("ownership not held")
        horizon = max(self.clock(), through) if through is not None else self.clock()
        if self.lease_expires_at - horizon <= timedelta(seconds=self.settings.renew_margin_seconds + self.settings.request_deadline_seconds):
            try:
                self.lease_expires_at = self.ledger.renew_ownership(self.settings.lease_seconds, through=through)
            except Fenced as exc:
                self.fenced_reason = str(exc)
                raise

    def release(self) -> None:
        if self.token is not None and self.fenced_reason is None:
            self.ledger.release_ownership()
        self.token = None

    # ------------------------------------------------------------ dispatch
    def authorize(self) -> DispatchAuthorization:
        """Authorize one venue request, or raise ``Fenced``.

        The returned deadline lies inside the current lease, so if this
        process stalls after this call its request expires at the venue no
        later than its lease does.
        """
        if self.fenced_reason is not None:
            raise Fenced(self.fenced_reason)
        if self.token is None or self.lease_expires_at is None or self.ready_at is None:
            raise Fenced("ownership not held")
        now = self.clock()
        if now < self.ready_at:
            raise DispatchRefused(f"takeover not ready until {self.ready_at.isoformat()} (previous owner's requests may still be live)")
        if not self.reconciled:
            raise DispatchRefused("in-flight requests of the previous owner are not reconciled")
        expires_at = now + timedelta(seconds=self.settings.request_deadline_seconds)
        if expires_at > self.lease_expires_at:
            self.renew_if_due()
            if expires_at > self.lease_expires_at:
                raise DispatchRefused("lease too short for a request deadline")
        return DispatchAuthorization(self.token, expires_at, time.monotonic())
