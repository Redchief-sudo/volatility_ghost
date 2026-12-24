"""N2: restore claims the venue store before checking it belongs to this
ledger; a misconfigured second ledger fences the rightful owner's venue."""
from __future__ import annotations


import pytest

from persistence.ledger import LedgerIntegrityError
from tests.integration.test_venue_stops import Harness


async def test_foreign_ledger_claim_fences_rightful_venue(tmp_path):
    a_dir, b_dir = tmp_path / "a", tmp_path / "b"
    a_dir.mkdir(); b_dir.mkdir()
    a = Harness(a_dir)
    await a.open_long()
    b = Harness(b_dir)
    # misconfiguration: B points at A's venue store
    b.rt.venue_store.close()
    from execution.paper_venue_store import PaperVenueStore
    b.rt.venue_store = PaperVenueStore(a.rt.cfg.venue_store_path, now=b.clock.now)
    b.rt.venue.store = b.rt.venue_store
    # give B a higher token than A (independent counters)
    for _ in range(3):
        b.rt.ledger.acquire_ownership("x", 0.001, skew_seconds=0); b.rt.ledger.release_ownership()
    with pytest.raises(LedgerIntegrityError):
        await b.rt.restore()
    print("writer_token now:", PaperVenueStore(a.rt.cfg.venue_store_path).get_meta("writer_token"), "A token:", a.rt.ownership.token)
    # A, the rightful owner, keeps trading
    err = None
    try:
        await a.book("97.80"); await a.trade("97.60")
    except Exception as exc:
        err = exc
    assert err is None and not a.rt.venue.fenced, f"rightful owner's venue fenced by a refused foreign restore: {err!r}"
