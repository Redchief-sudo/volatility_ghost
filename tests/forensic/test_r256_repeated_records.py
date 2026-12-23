"""R256-01/02: a venue history that holds several records under one id.

One id is one event. No path may select one of the copies: not to conclude a
fill conflict (R256-01), not to book a fill the ledger lacks (R256-02), not to
dispose of an order. The copies are contained durably, and the conflict is
concluded once the venue's history holds the record exactly once.

Injected at ``account_activity``, the boundary every consumer reads through.
Evidence class: SIMULATED."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

import pytest

from core.constants import OrderStatus
from execution.exchange.base import LiveOrderResult
from execution.exchange.kraken import KrakenSpotClient
from execution.simulator import SimulatedExchange
from tests.forensic.test_r255_atomic_outcomes import LIVE, RECOVER, _args, _run, _run_phase, venue  # noqa: F401
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness
from tests.review3.test_ext03_04_08_fills_and_lease import _entry
from tests.review4.test_ext11_12_disposition_authority import _accepted_then_cancelled_with_lost_response, _past_deadline, _verdict

KINDS = ["wrong_first", "wrong_last", "identical", "wrong_order"]


def _copies(trade, kind):
    if kind == "identical":
        return (trade, trade)
    if kind == "wrong_order":  # the other copy is attributable to no order: the caller's own filter drops it
        return (trade, replace(trade, client_order_id=None))
    wrong = replace(trade, price=trade.price + D("7"), cost=None if trade.cost is None else trade.cost + D("1"))
    return (wrong, trade) if kind == "wrong_first" else (trade, wrong)


def _repeat(monkeypatch, cls, kind, picks=lambda trade: True):
    real = cls.account_activity

    async def repeating(self, start, end):
        activity = await real(self, start, end)
        return replace(activity, trades=tuple(c for t in activity.trades for c in (_copies(t, kind) if picks(t) else (t,))))

    monkeypatch.setattr(cls, "account_activity", repeating)
    return lambda: monkeypatch.setattr(cls, "account_activity", real)


async def _unbooked_entry(tmp_path, monkeypatch):
    """The entry executed at the venue; its booking failed, so only process memory holds it."""
    h = Harness(tmp_path)
    real = h.rt.ledger.record_fill

    def fails(order, fill):
        raise OSError("injected: disk failure")

    monkeypatch.setattr(h.rt.ledger, "record_fill", fails)
    await h.open_long()
    monkeypatch.setattr(h.rt.ledger, "record_fill", real)
    [fill] = h.rt.orders.pending_fills.values()
    return h, fill


# ----------------------------------------------------------------- R256-01
@pytest.mark.parametrize("booked", [True, False])
@pytest.mark.parametrize("kind", KINDS)
async def test_runtime_never_concludes_a_conflict_on_a_repeated_trade(tmp_path, monkeypatch, booked, kind):
    """The auditor's required verification, through ``conclude_fill_conflicts``; then the clean history settles it."""
    h, fill = await (_entry(tmp_path) if booked else _unbooked_entry(tmp_path, monkeypatch))
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("5")))
    before = h.rt.ledger.get_fill(fill.fill_id)
    clean = _repeat(monkeypatch, SimulatedExchange, kind, lambda t: t.trade_id == fill.fill_id)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills and fill.fill_id in h.rt.ledger.fill_conflicts()
    assert h.rt.ledger.get_fill(fill.fill_id) == before
    clean()
    assert await h.rt.conclude_fill_conflicts() == 1
    assert h.rt.ledger.get_fill(fill.fill_id).terms() == fill.terms()


# ----------------------------------------------------------------- R256-02
@pytest.mark.parametrize("kind", KINDS)
async def test_restart_books_no_copy_of_a_repeated_trade(tmp_path, monkeypatch, kind):
    h, fill = await _unbooked_entry(tmp_path, monkeypatch)
    clean = _repeat(monkeypatch, SimulatedExchange, kind, lambda t: t.trade_id == fill.fill_id)
    h2 = await _restart(h, tmp_path)
    assert h2.rt.ledger.get_fill(fill.fill_id) is None, "one of several venue records was booked"
    assert fill.fill_id in h2.rt.ledger.fill_conflicts() and h2.rt.kill_switch.engaged
    h3 = await _restart(h2, tmp_path)  # still repeated: still contained, evidence not duplicated
    assert h3.rt.ledger.get_fill(fill.fill_id) is None
    assert h3.rt.ledger.fill_conflicts() == h2.rt.ledger.fill_conflicts()
    clean()
    h4 = await _restart(h3, tmp_path)
    assert h4.rt.ledger.get_fill(fill.fill_id).terms() == fill.terms() and not h4.rt.ledger.fill_conflicts()
    assert h4.rt.kill_switch.engaged  # resuming is an operator decision


@pytest.mark.parametrize("kind", KINDS)
async def test_booking_from_history_books_no_copy_of_a_repeated_trade(tmp_path, monkeypatch, kind):
    """``book_from_venue_history``: the venue reports more filled than was delivered."""
    h, fill = await _unbooked_entry(tmp_path, monkeypatch)
    h.rt.orders.pending_fills.clear()  # the delivery was lost altogether
    _repeat(monkeypatch, SimulatedExchange, kind, lambda t: t.trade_id == fill.fill_id)
    order = h.rt.orders.orders[fill.client_order_id]
    assert await h.rt.orders.book_from_venue_history(order) == 0
    assert h.rt.ledger.get_fill(fill.fill_id) is None and order.filled_quantity == 0
    assert fill.fill_id in h.rt.ledger.fill_conflicts()


@pytest.mark.parametrize("kind", KINDS)
async def test_disposition_books_no_copy_of_a_repeated_trade(tmp_path, monkeypatch, kind):
    """The resolver's delayed fills: an ambiguous order that did execute."""
    h, fill = await _unbooked_entry(tmp_path, monkeypatch)
    h.rt.orders.pending_fills.clear()
    order = h.rt.orders.orders[fill.client_order_id]
    ambiguous = replace(order, status=OrderStatus.UNKNOWN, exchange_order_id=None)
    h.rt.orders.orders[order.client_order_id] = ambiguous
    _past_deadline(h, ambiguous)

    async def not_found(symbol, cid):
        return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")

    async def verdict(order, dispatch, view):  # acknowledged in the ledger by this harness: judge the evidence alone
        return await real(order, dispatch, replace(view, acknowledged=frozenset()))

    real = h.rt.orders.resolver.evaluate
    monkeypatch.setattr(h.rt.venue, "get_order", not_found)
    monkeypatch.setattr(h.rt.orders.resolver, "evaluate", verdict)
    _repeat(monkeypatch, SimulatedExchange, kind, lambda t: t.trade_id == fill.fill_id)
    await h.rt.orders.reconcile_open_orders()
    assert h.rt.ledger.get_fill(fill.fill_id) is None and fill.fill_id in h.rt.ledger.fill_conflicts()


async def test_a_booked_fill_is_compared_with_every_copy(tmp_path, monkeypatch):
    """Nothing is selected here: the ledger's copy stands, a contradicting record is contained, an identical one is not news."""
    h, fill = await _entry(tmp_path)
    clean = _repeat(monkeypatch, SimulatedExchange, "identical", lambda t: t.trade_id == fill.fill_id)
    assert await h.rt.recover_venue_fills() == 0 and not h.rt.orders.conflicting_fills
    clean()
    _repeat(monkeypatch, SimulatedExchange, "wrong_first", lambda t: t.trade_id == fill.fill_id)
    assert await h.rt.recover_venue_fills() == 0 and fill.fill_id in h.rt.orders.conflicting_fills
    assert h.rt.ledger.get_fill(fill.fill_id).terms() == fill.terms()


@pytest.mark.parametrize("kind", ["wrong_first", "wrong_last", "identical"])
async def test_conformance_books_no_copy_and_sends_no_further_risk(venue, monkeypatch, kind):  # noqa: F811
    clean = _repeat(monkeypatch, KrakenSpotClient, kind)
    report = await _run(_args(venue, *LIVE))
    state = _run_phase(venue)
    assert not report.ok and state["phase"] == "needs-recovery" and len(venue.orders) == 1, "an order followed a repeated record"
    clean()
    await _run(_args(venue, *RECOVER))
    state = _run_phase(venue)
    # The gate compares the ledger's fill with the venue's trade on every term: only the operator's choice is left.
    assert len(state["unresolved"]) == 1 and "residual run inventory" in state["unresolved"][0], state["unresolved"]


# ------------------------------------------------ order records, same class
@pytest.mark.parametrize("first", [True, False])
async def test_one_of_two_order_records_is_never_the_disposition(tmp_path, monkeypatch, first):
    h = Harness(tmp_path)
    order = await _accepted_then_cancelled_with_lost_response(h, monkeypatch)
    real = SimulatedExchange.account_activity

    async def two_records(self, start, end):
        activity = await real(self, start, end)
        out = []
        for o in activity.order_history:
            other = replace(o, status=OrderStatus.REJECTED)
            out += ([other, o] if first else [o, other]) if o.client_order_id == order.client_order_id else [o]
        return replace(activity, order_history=tuple(out))

    monkeypatch.setattr(SimulatedExchange, "account_activity", two_records)
    verdict = await _verdict(h, order)
    assert not verdict.void and verdict.venue_record is None and any("2 records for the order" in r for r in verdict.reasons)
    assert (await h.rt.orders._venue_record(order))[0] is None
    await h.rt.orders.reconcile_open_orders()
    assert order.status is OrderStatus.UNKNOWN and order.client_order_id in h.rt.orders.unresolved
    monkeypatch.setattr(SimulatedExchange, "account_activity", real)
    await h.rt.orders.reconcile_open_orders()
    assert order.status is OrderStatus.CANCELED
