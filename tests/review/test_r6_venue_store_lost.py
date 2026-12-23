"""REVIEW R6: a v4 ledger whose venue store is missing is silently treated
as a pre-v4 migration: the 'independent' venue is rebuilt from the ledger."""
from __future__ import annotations

from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness


async def test_missing_venue_store_is_rebuilt_from_ledger(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    store = h.rt.cfg.venue_store_path
    h.rt.venue_store.close()
    for s in ("", "-wal", "-shm"):
        p = store.with_name(store.name + s)
        p.unlink(missing_ok=True)
    # Adjusted after the fix: the original asserted the venue was not rebuilt
    # from the ledger after a "successful" restart. The required behaviour is
    # stronger: the restart is refused, because venue evidence cannot be recreated.
    import pytest

    from persistence.ledger import LedgerIntegrityError

    with pytest.raises(LedgerIntegrityError, match="missing or replaced"):
        await _restart(h, tmp_path)
    from execution.paper_venue_store import PaperVenueStore

    assert PaperVenueStore(store).get_meta("origin") is None, "venue evidence fabricated from the ledger for a v4 ledger"
