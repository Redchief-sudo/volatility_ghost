"""Test helper: hold ledger ownership for components that dispatch orders."""
from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from execution.exchange.base import ExchangeClient
from execution.fencing import OwnershipManager
from persistence.ledger import Ledger


def owned(ledger: Ledger, venue: ExchangeClient, clock: Callable[[], datetime]) -> OwnershipManager:
    """Acquire ownership of a fresh ledger (nothing in flight to reconcile)."""
    manager = OwnershipManager(ledger, venue.capabilities(), clock=clock)
    manager.acquire()
    manager.mark_reconciled()
    return manager


class EvidenceFreeVenueMixin:
    """For test doubles of ``ExchangeClient``: the double accepts request
    deadlines (it answers synchronously, so a request can never arrive late)
    but has no audited history, so ambiguous orders can never be voided."""

    def capabilities(self):
        from execution.exchange.base import VenueCapabilities

        return VenueCapabilities(
            venue="test-double",
            enforces_request_deadline=True,
            max_request_deadline_seconds=60.0,
            activity_audit=False,
            history_visibility_seconds=0.0,
            history_retention_seconds=None,
            max_clock_skew_seconds=0.0,
        )

    async def account_activity(self, start, end):
        from execution.exchange.base import CapabilityUnavailable

        raise CapabilityUnavailable("test double has no account history")
