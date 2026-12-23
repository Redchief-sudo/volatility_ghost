"""REVIEW R1: a stale (fenced) owner's in-process paper venue keeps matching
and commits to the shared venue store; the next restart books it."""
from __future__ import annotations

from decimal import Decimal

import pytest

from execution.paper_venue_store import PaperVenueStore
from persistence.ledger import Fenced
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness

D = Decimal


async def test_stale_owner_simulator_writes_venue_store(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()  # position + venue-held stop at 98.00 / 97.51
    store_path = h.rt.cfg.venue_store_path
    before = len(PaperVenueStore(store_path).load_trades())
    h2 = await _restart(h, tmp_path)  # h is now stale; h2 owns the ledger
    chain_before = h2.rt.ledger.chain_head()
    # The stale process wakes with market data queued: its simulator matches its own copy of the stop.
    h.t = h2.t
    try:
        await h.book("97.80")
        await h.trade("97.60")
    except Fenced:
        pass
    after = PaperVenueStore(store_path).load_trades()
    print("trades before", before, "after", len(after))
    assert h2.rt.ledger.chain_head() == chain_before  # ledger is protected
    # but the venue store, the 'independent evidence', was written by the stale process:
    assert len(after) == before, f"stale owner's simulator committed {len(after)-before} trade(s) to the venue store: {[t.trade_id for t in after[before:]]}"


async def test_stale_simulated_fill_becomes_ledger_fact_on_next_restart(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    h2 = await _restart(h, tmp_path)
    h.t = h2.t
    try:
        await h.book("97.80")
        await h.trade("97.60")
    except Fenced:
        pass
    stale_ids = {t.trade_id for t in PaperVenueStore(h.rt.cfg.venue_store_path).load_trades()} - {t.trade_id for t in h2.rt.venue.trades}
    stale_ids |= {t.trade_id for t in h.rt.venue.trades} - {t.trade_id for t in h2.rt.venue.trades}  # the stale engine's own (unpersisted) matches
    # Adjusted after the fix (was `assert stale_ids`, which demonstrated the
    # defect): the stale engine is refused at its first venue write, so no
    # stale trade reaches the store. Whatever it may still hold only in memory
    # must never be booked.
    # The current owner's market never went near the stop; its venue copy still has the stop resting.
    print("h2 stop at venue:", [ (o.client_order_id, o.status.value) for o in h2.rt.venue.orders.values() if o.active])
    h3 = await _restart(h2, tmp_path)
    booked = {f.fill_id for f in h3.rt.ledger.load_fills()}
    print("booked stale trade ids:", stale_ids & booked, "reconcile:", (await h3.rt.reconcile(engage_on_mismatch=False))["status"])
    assert not (stale_ids & booked), "a fill simulated by a fenced process was booked into the ledger on restart"


async def test_stale_write_then_owner_commit_corrupts_venue_store(tmp_path):
    from core.constants import OrderSide, OrderType, TimeInForce
    h = Harness(tmp_path)
    await h.open_long()
    h2 = await _restart(h, tmp_path)
    h.t = h2.t
    try:
        await h.book("97.80")
        await h.trade("97.60")
    except Fenced:
        pass
    # current owner does something that makes its venue commit its own balance snapshot
    await h2.book("100.00")
    await h2.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("0.1"), order_type=OrderType.LIMIT,
                              limit_price=D("90.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    try:
        h3 = await _restart(h2, tmp_path)
    except Exception as exc:
        pytest.fail(f"restart after split-brain venue writes fails: {type(exc).__name__}: {exc}")
    r = await h3.rt.reconcile(engage_on_mismatch=False)
    assert r["status"] == "matched", r
