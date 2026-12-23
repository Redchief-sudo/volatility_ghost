"""IA-EXT-03: a fill id delivered again with different terms is contradictory
venue evidence - contained (halt, held for investigation), never discarded as a
duplicate and never booked over - on every path (stream, retry, history
recovery).

IA-EXT-04: an expired lease cannot write the ledger or renew; it must restart.

IA-EXT-08: the send boundary revalidates the fencing token, not only the
monotonic send window."""
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderType, TimeInForce
from persistence.ledger import Fenced, LeaseExpired
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _entry(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    entry = [o for o in h.rt.orders.orders.values() if o.intent == "open_long"][0]
    fill = h.rt.ledger.get_fill(sorted(entry.fill_ids)[0])
    assert fill is not None
    return h, fill


# ---------------------------------------------------------------- EXT-03
async def test_exact_redelivery_is_idempotent(tmp_path):
    h, fill = await _entry(tmp_path)
    balances = h.rt.portfolio.nonzero_balances()
    assert await h.rt.orders.on_fill(replace(fill, timestamp=fill.timestamp + timedelta(seconds=3))) is False
    assert not h.rt.orders.conflicting_fills and not h.rt.kill_switch.engaged
    assert h.rt.portfolio.nonzero_balances() == balances


@pytest.mark.parametrize("field,value", [("price", D("99.10")), ("quantity", D("0.5")), ("fee", D("0.123")), ("liquidity", "maker")])
async def test_conflicting_redelivery_is_contained_not_ignored(tmp_path, field, value):
    h, fill = await _entry(tmp_path)
    balances = h.rt.portfolio.nonzero_balances()
    conflicting = replace(fill, **{field: value})
    assert await h.rt.orders.on_fill(conflicting) is False
    assert fill.fill_id in h.rt.orders.conflicting_fills
    assert h.rt.kill_switch.engaged, "contradictory fill did not halt the runtime"
    assert h.rt.portfolio.nonzero_balances() == balances  # never booked over
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("contradictory fill" in p for p in full["problems"])


async def test_conflicting_trade_in_venue_history_is_contained_on_recovery(tmp_path, monkeypatch):
    h, fill = await _entry(tmp_path)
    real = h.rt.venue.account_activity

    async def contradicting(start, end):
        activity = await real(start, end)
        trades = tuple(replace(t, price=t.price + D("0.50")) if t.trade_id == fill.fill_id else t for t in activity.trades)
        return replace(activity, trades=trades)

    monkeypatch.setattr(h.rt.venue, "account_activity", contradicting)
    assert await h.rt.recover_venue_fills() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills
    assert h.rt.kill_switch.engaged


# ---------------------------------------------------------------- EXT-04
async def test_expired_lease_cannot_write_or_renew(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    expires = h.rt.ownership.lease_expires_at
    h.t = expires + timedelta(seconds=1)
    h.clock.observe(h.t)  # suspended past the lease, nobody took over
    with pytest.raises(LeaseExpired):
        h.rt.ledger.assert_owner()
    with pytest.raises(LeaseExpired):
        h.rt.ledger.renew_ownership(h.rt.ownership.settings.lease_seconds)
    with pytest.raises(LeaseExpired):
        h.rt.kill_switch.engage("write attempted on an expired lease")
    with pytest.raises(Fenced):
        h.rt.ownership.renew_if_due()


async def test_expired_lease_cannot_dispatch(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long()
    sent = []
    real = h.rt.venue.place_limit_order

    async def spy(*a, **k):
        sent.append(a)
        return await real(*a, **k)

    monkeypatch.setattr(h.rt.venue, "place_limit_order", spy)
    h.t = h.rt.ownership.lease_expires_at + timedelta(seconds=1)
    h.clock.observe(h.t)
    with pytest.raises(Fenced):
        await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.SELL, quantity=D("0.5"), order_type=OrderType.LIMIT,
                                 limit_price=D("120"), time_in_force=TimeInForce.GTC, intent="exit:manual")
    assert not sent


# ---------------------------------------------------------------- EXT-08
async def test_token_revalidated_at_send_boundary(tmp_path, monkeypatch):
    """Authorization and the journal write succeeded, then (within the
    monotonic send window) a new owner took the ledger. The request must not reach the venue."""
    h = Harness(tmp_path)
    await h.open_long()
    sent = []
    real_place = h.rt.venue.place_limit_order

    async def spy(*a, **k):
        sent.append(a)
        return await real_place(*a, **k)

    monkeypatch.setattr(h.rt.venue, "place_limit_order", spy)
    real_begin = h.rt.ledger.begin_dispatch

    def journal_then_lose_ownership(*a, **k):
        # The write-ahead journal entry commits under our token; then, before
        # the request leaves, a new owner takes the ledger.
        dispatch_id = real_begin(*a, **k)
        with h.rt.ledger._lock:
            h.rt.ledger._conn.execute("UPDATE ownership SET token = token + 1, owner_id = 'usurper'")
            h.rt.ledger._conn.commit()
        return dispatch_id

    monkeypatch.setattr(h.rt.ledger, "begin_dispatch", journal_then_lose_ownership)
    with pytest.raises(Fenced):
        await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.SELL, quantity=D("0.5"), order_type=OrderType.LIMIT,
                                 limit_price=D("120"), time_in_force=TimeInForce.GTC, intent="exit:manual")
    assert not sent, "request dispatched after the fencing token was superseded"


# ------------------------------------------- EXT-03, round-3 re-review (R3-F3)
async def _held_then_contested(tmp_path, monkeypatch):
    """Fill F is held (first booking attempt fails); a contradictory F' with
    the same id then arrives."""
    h, base = await _entry(tmp_path)
    real = h.rt.ledger.record_fill
    state = {"fail": True}

    def flaky(order, fill):
        if state["fail"]:
            state["fail"] = False
            raise OSError("injected: disk hiccup")
        return real(order, fill)

    monkeypatch.setattr(h.rt.ledger, "record_fill", flaky)
    stop = h.rt._working_stop("BTCUSDT")
    held = replace(base, fill_id="T-NEW", client_order_id=stop.client_order_id, side=OrderSide.SELL, quantity=D("0.5"), price=D("98"))
    await h.rt.orders.on_fill(held)
    assert "T-NEW" in h.rt.orders.pending_fills
    await h.rt.orders.on_fill(replace(held, price=D("90")))
    assert "T-NEW" in h.rt.orders.conflicting_fills and h.rt.kill_switch.engaged
    return h, held


async def test_contested_held_fill_is_never_booked_on_retry(tmp_path, monkeypatch):
    h, _ = await _held_then_contested(tmp_path, monkeypatch)
    assert await h.rt.orders.retry_pending_fills() == 0
    assert h.rt.ledger.get_fill("T-NEW") is None, "one of two contested copies was booked"
    assert "T-NEW" in h.rt.orders.pending_fills  # still held as evidence


async def test_fill_conflict_evidence_survives_restart_and_blocks_redelivery(tmp_path, monkeypatch):
    from tests.integration.test_rev23_findings import _restart

    h, held = await _held_then_contested(tmp_path, monkeypatch)
    deliveries = h.rt.ledger.fill_conflicts()["T-NEW"]
    assert {d["delivered"]["price"] for d in deliveries} == {"90"} and deliveries[0]["previous"]["price"] == "98"
    monkeypatch.undo()
    h2 = await _restart(h, tmp_path)
    assert "T-NEW" in h2.rt.orders.conflicting_fills  # durable, not memory-only
    assert await h2.rt.orders.on_fill(held) is False  # either copy, after restart
    assert h2.rt.ledger.get_fill("T-NEW") is None
    full = await h2.rt.full_reconciliation()
    assert not full["ok"] and any("contradictory fill" in p for p in full["problems"])


# ------------------------------------------- EXT-03, round-4 re-review (R4-N3/N4)
async def test_conflict_concludes_only_on_authoritative_venue_history(tmp_path):
    """A stray contradictory delivery of a booked fill is concluded once the
    venue's complete history shows the booked terms; the deliveries stay on
    record, the conclusion carries the venue evidence."""
    from tests.integration.test_rev23_findings import _restart

    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    assert fill.fill_id in h.rt.orders.conflicting_fills
    h2 = await _restart(h, tmp_path)  # restore concludes on venue evidence
    assert fill.fill_id not in h2.rt.orders.conflicting_fills
    record = h2.rt.ledger.fill_conflicts(include_concluded=True)[fill.fill_id]
    assert record and h2.rt.ledger.fill_conflicts() == {}
    import json

    raw = json.loads(h2.rt.ledger.binding(f"fill_conflict:{fill.fill_id}"))
    assert raw["concluded"]["outcome"] == "booked copy confirmed by venue history"
    assert raw["concluded"]["venue_trade"]["price"] == str(fill.price)
    assert (await h2.rt.full_reconciliation())["ok"]


async def test_conflict_not_concluded_when_venue_contradicts_the_ledger(tmp_path, monkeypatch):
    from tests.integration.test_rev23_findings import _restart

    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    h2 = await _restart(h, tmp_path)
    real = h2.rt.venue.account_activity

    async def contradicting(start, end):
        activity = await real(start, end)
        return replace(activity, trades=tuple(replace(t, price=t.price + D("2")) if t.trade_id == fill.fill_id else t for t in activity.trades))

    # re-record a conflict and try to conclude against a venue that disagrees with the booked copy
    await h2.rt.orders.on_fill(replace(fill, price=fill.price + D("3")))
    monkeypatch.setattr(h2.rt.venue, "account_activity", contradicting)
    assert await h2.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h2.rt.orders.conflicting_fills


async def test_conflict_not_concluded_on_incomplete_history(tmp_path, monkeypatch):
    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    real = h.rt.venue.account_activity

    async def partial(start, end):
        return replace(await real(start, end), complete=False, incomplete_reason="page 2 timed out")

    monkeypatch.setattr(h.rt.venue, "account_activity", partial)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills


async def test_held_contested_fill_concluded_by_booking_the_venue_record(tmp_path, monkeypatch):
    """A real execution was held (its booking failed), then a contradictory
    copy arrived. Neither delivered copy decides: the venue's own record is
    booked under its terms once complete history shows it."""
    from execution.disposition import fill_from_trade

    h = Harness(tmp_path)
    real = h.rt.ledger.record_fill
    state = {"fail": True}

    def flaky(order, fill):
        if state["fail"]:
            state["fail"] = False
            raise OSError("injected: disk hiccup")
        return real(order, fill)

    monkeypatch.setattr(h.rt.ledger, "record_fill", flaky)
    await h.open_long()
    [held_id] = list(h.rt.orders.pending_fills)  # the entry execution, held
    held = h.rt.orders.pending_fills[held_id]
    await h.rt.orders.on_fill(replace(held, price=held.price + D("5")))
    assert held_id in h.rt.orders.conflicting_fills and h.rt.ledger.get_fill(held_id) is None
    assert await h.rt.orders.retry_pending_fills() == 0  # contested: not booked by retry
    assert await h.rt.conclude_fill_conflicts() == 1
    venue = [t for t in (await h.rt.venue.account_activity(h.rt.venue.history_start, h.t)).trades if t.trade_id == held_id][0]
    assert h.rt.ledger.get_fill(held_id).terms() == fill_from_trade(venue).terms()
    assert held_id not in h.rt.orders.conflicting_fills and held_id not in h.rt.orders.pending_fills


async def test_runtime_never_concludes_a_conflict_whose_booking_fails(tmp_path, monkeypatch):
    """R255-03 in the runtime: the venue's record is authoritative but cannot
    be written. Not concluded, not counted, still contained after a restart;
    the restart then books and concludes it together."""
    from persistence.ledger import Ledger
    from tests.integration.test_rev23_findings import _restart

    h = Harness(tmp_path)
    real, failures = Ledger._chain_row, []

    def broken(self, conn, table, *a, **k):
        if table == "fills":
            failures.append(table)
            raise OSError("injected: disk full")
        return real(self, conn, table, *a, **k)

    monkeypatch.setattr(Ledger, "_chain_row", broken)
    await h.open_long()
    [held_id] = list(h.rt.orders.pending_fills)
    held = h.rt.orders.pending_fills[held_id]
    await h.rt.orders.on_fill(replace(held, price=held.price + D("5")))
    before = len(failures)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert len(failures) == before + 1  # it was attempted
    assert held_id in h.rt.orders.conflicting_fills and held_id in h.rt.ledger.fill_conflicts() and h.rt.ledger.get_fill(held_id) is None
    monkeypatch.setattr(Ledger, "_chain_row", real)
    h2 = await _restart(h, tmp_path)
    assert h2.rt.ledger.get_fill(held_id) is not None and h2.rt.ledger.fill_conflicts() == {} and held_id not in h2.rt.orders.conflicting_fills


async def test_redelivered_contested_copy_adds_no_evidence(tmp_path, monkeypatch):
    h, held = await _held_then_contested(tmp_path, monkeypatch)
    before = (len(h.rt.ledger.fill_conflicts()["T-NEW"]), h.rt.orders.integrity_failures)
    for _ in range(5):
        await h.rt.orders.on_fill(held)
        await h.rt.orders.on_fill(replace(held, price=D("90")))
    assert (len(h.rt.ledger.fill_conflicts()["T-NEW"]), h.rt.orders.integrity_failures) == before
    assert h.rt.ledger.get_fill("T-NEW") is None


async def test_conflict_not_concluded_when_venue_movements_contradict_its_trade(tmp_path, monkeypatch):
    """R5-R2: the venue's trade matches the booked copy, but its own balance
    movements for that trade do not: not evidence, not concluded."""
    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    real = h.rt.venue.account_activity

    async def inconsistent(start, end):
        activity = await real(start, end)
        moves = tuple(replace(m, amount=m.amount * 2) if m.reference == fill.fill_id and m.kind == "fee" else m for m in activity.movements)
        return replace(activity, movements=moves)

    monkeypatch.setattr(h.rt.venue, "account_activity", inconsistent)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills


async def test_reopened_conflict_keeps_the_earlier_conclusion(tmp_path):
    """R5-R3."""
    import json

    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    assert await h.rt.conclude_fill_conflicts() == 1
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("2")))  # a new contradiction reopens it
    record = json.loads(h.rt.ledger.binding(f"fill_conflict:{fill.fill_id}"))
    assert "concluded" not in record and len(record["earlier_conclusions"]) == 1 and len(record["deliveries"]) == 2
    assert fill.fill_id in h.rt.ledger.fill_conflicts()


async def test_unattributable_contested_trade_does_not_crash_conclusion(tmp_path, monkeypatch):
    """R5-R4: a contested id whose venue trade carries no client order id is an
    integrity event, not an exception escaping restore."""
    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    real = h.rt.venue.account_activity

    async def anonymous(start, end):
        activity = await real(start, end)
        return replace(activity, trades=tuple(replace(t, client_order_id=None) if t.trade_id == fill.fill_id else t for t in activity.trades))

    monkeypatch.setattr(h.rt.venue, "account_activity", anonymous)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills


async def test_conflict_not_concluded_when_the_venue_later_adjusted_the_trade(tmp_path, monkeypatch):
    """R6-S5: an adjustment referencing the trade means the venue's record is
    not settled evidence."""
    from execution.exchange.base import BalanceMovement

    h, fill = await _entry(tmp_path)
    await h.rt.orders.on_fill(replace(fill, price=fill.price + D("1")))
    real = h.rt.venue.account_activity

    async def adjusted(start, end):
        activity = await real(start, end)
        extra = BalanceMovement(f"adj-{fill.fill_id}", "USDT", D("-0.01"), "adjustment", fill.fill_id, activity.as_of)
        return replace(activity, movements=(*activity.movements, extra))

    monkeypatch.setattr(h.rt.venue, "account_activity", adjusted)
    assert await h.rt.conclude_fill_conflicts() == 0
    assert fill.fill_id in h.rt.orders.conflicting_fills
