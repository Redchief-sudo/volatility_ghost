"""VG-02: an ambiguous order is VOID only on complete, attributable venue
history past the venue's finality rule. Every missing piece of evidence keeps
it contained. Each test removes exactly one piece of evidence."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

from core.constants import OrderSide, OrderStatus
from execution.exchange.base import BalanceMovement, LiveOrderResult, VenueTrade
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _ambiguous_exit(h: Harness, monkeypatch) -> object:
    """An exit whose request never reached the venue (timeout before send)."""
    await h.open_long(tp="101.00")

    async def lost(*a, **k):
        raise TimeoutError("injected: request lost")

    monkeypatch.setattr(h.rt.venue, "place_limit_order", lost)
    await h.book("101.50")
    exit_ = h.orders("exit:take_profit")[0]
    assert exit_.status is OrderStatus.UNKNOWN
    monkeypatch.undo()
    return exit_


def _past_deadline(h: Harness, order) -> None:
    deadline = h.rt.ledger.last_dispatch(order.client_order_id)["expires_at"]
    h.advance(deadline + timedelta(seconds=1))


async def _verdict(h: Harness, order):
    return await h.rt.orders.resolver.evaluate(order, h.rt.ledger.last_dispatch(order.client_order_id), h.rt._ledger_view())


async def test_void_requires_finality_then_complete_attributable_history(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    verdict = await _verdict(h, exit_)
    assert not verdict.void and verdict.awaiting_finality  # the venue could still accept it
    _past_deadline(h, exit_)
    verdict = await _verdict(h, exit_)
    assert verdict.void, verdict.reasons
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.VOID


async def test_incomplete_history_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    real = h.rt.venue.account_activity

    async def partial(start, end):
        return replace(await real(start, end), complete=False, incomplete_reason="page 3 of 5 timed out")

    monkeypatch.setattr(h.rt.venue, "account_activity", partial)
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN
    assert any("incomplete" in r for r in h.rt.orders.unresolved[exit_.client_order_id])


async def test_history_not_covering_window_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    real = h.rt.venue.account_activity

    async def late_start(start, end):
        activity = await real(start, end)
        return replace(activity, history_start=start + timedelta(seconds=1))  # venue lost the beginning

    monkeypatch.setattr(h.rt.venue, "account_activity", late_start)
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("history begins after" in r for r in verdict.reasons)


async def test_unattributable_trade_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    h.rt.venue.trades.append(VenueTrade("ext-1", "someone-else", "x1", "BTCUSDT", OrderSide.SELL, D("1"), D("101"), D("0"), "USDT", "taker", h.clock.now()))
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("not attributable" in r for r in verdict.reasons)


async def test_trade_differing_from_booked_fill_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    venue = h.rt.venue
    booked = venue.trades[0]
    venue.trades[0] = replace(booked, price=booked.price + D("0.01"))
    real = venue.account_activity

    async def wide(start, end):  # window covering the entry's trade
        return await real(start - timedelta(minutes=5), end)

    monkeypatch.setattr(venue, "account_activity", wide)
    verdict = await h.rt.orders.resolver.evaluate(
        exit_, {**h.rt.ledger.last_dispatch(exit_.client_order_id), "ts": booked.timestamp}, h.rt._ledger_view()
    )
    assert not verdict.void and any("differs from the booked fill" in r for r in verdict.reasons)


async def test_delayed_fee_adjustment_blocks_void_and_halts(tmp_path, monkeypatch):
    """A fee charged after the fact (separate movement) is unattributed: no
    VOID, and the balance divergence it causes latches the kill switch."""
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    venue = h.rt.venue
    venue.free["USDT"] -= D("0.25")
    venue._journal(None, movements=(BalanceMovement("adj-1", "USDT", D("-0.25"), "adjustment", "delayed-fee", h.clock.now()),))
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("unattributed adjustment" in r for r in verdict.reasons)
    assert (await h.rt.reconcile())["status"] == "mismatch"
    assert h.rt.kill_switch.engaged


async def test_unexplained_balance_change_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    h.rt.venue.free["BTC"] -= D("0.001")  # moved without any movement record
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("venue total" in r for r in verdict.reasons)


async def test_order_working_at_venue_or_foreign_open_order_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    real = h.rt.venue.account_activity

    async def foreign(start, end):
        activity = await real(start, end)
        return replace(activity, open_orders=activity.open_orders + (LiveOrderResult(OrderStatus.ACCEPTED, "manual-ui-order"),))

    monkeypatch.setattr(h.rt.venue, "account_activity", foreign)
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("does not hold as working" in r for r in verdict.reasons)


async def test_missing_capability_or_deadline_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    view = h.rt._ledger_view()
    no_deadline = await h.rt.orders.resolver.evaluate(exit_, None, view)
    assert not no_deadline.void and "no journaled request deadline" in no_deadline.reasons[0]
    real_caps = h.rt.venue.capabilities()
    monkeypatch.setattr(h.rt.venue, "capabilities", lambda: replace(real_caps, activity_audit=False))
    no_audit = await _verdict(h, exit_)
    assert not no_audit.void and "no audited account history" in no_audit.reasons[0]


async def test_held_fill_blocks_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    h.rt.orders.pending_fills["held"] = object()  # type: ignore[assignment]
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("awaiting booking" in r for r in verdict.reasons)


async def test_executed_but_invisible_order_is_booked_from_history_never_voided(tmp_path, monkeypatch):
    """Delayed fill: the venue accepted and filled the request, but the
    response and the fill notification were lost and lookups say not found."""
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    venue = h.rt.venue
    real_place, real_get = venue.place_limit_order, venue.get_order

    async def accepted_then_lost(*a, **k):
        venue.fill_sink, venue.state_sink = None, None
        await real_place(*a, **k)
        raise TimeoutError("injected: response lost")

    async def invisible(symbol, cid):
        if h.rt.orders.orders[cid].intent == "exit:take_profit":
            return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")
        return await real_get(symbol, cid)

    monkeypatch.setattr(venue, "place_limit_order", accepted_then_lost)
    monkeypatch.setattr(venue, "get_order", invisible)
    await h.book("101.50")
    await h.book("101.50")  # executes at the venue, unseen by the runtime
    exit_ = h.orders("exit:take_profit")[0]
    _past_deadline(h, exit_)
    for _ in range(3):  # repeated reconciliation must book it exactly once
        await h.rt.orders.reconcile_open_orders()
    assert exit_.status is not OrderStatus.VOID
    assert exit_.filled_quantity == venue.orders[exit_.client_order_id].filled > 0
    booked = [f.fill_id for f in h.rt.ledger.load_fills() if f.client_order_id == exit_.client_order_id]
    venue_ids = [t.trade_id for t in venue.trades if t.client_order_id == exit_.client_order_id]
    assert booked == venue_ids, "executions must be booked under the venue's own trade ids (never synthesized)"
    assert h.rt.portfolio.nonzero_balances() == await venue.get_account_balances()


async def test_fill_lost_in_crash_window_is_recovered_on_restart(tmp_path):
    """The venue committed an execution but the process died before booking
    it: restore books it from venue history, exactly once."""
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    h.rt.venue.fill_sink = None  # the crash: the fill never reaches the ledger
    h.rt.venue.state_sink = None
    await h.book("101.50")
    await h.book("101.50")
    venue_fills = len(h.rt.venue.trades)
    assert len(h.rt.ledger.load_fills()) < venue_fills
    h2 = await _restart(h, tmp_path)
    assert len(h2.rt.ledger.load_fills()) == venue_fills
    assert (await h2.rt.reconcile())["status"] == "matched"
    h3 = await _restart(h2, tmp_path)
    assert len(h3.rt.ledger.load_fills()) == venue_fills  # idempotent across further restarts
    await asyncio.gather(*h3.rt._background)
    assert not h3.rt.kill_switch.engaged
