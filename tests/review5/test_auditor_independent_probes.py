"""The second external audit's independent probes
(``vg_phase1a_independent_probes.py``, received 2026-11-28) as permanent
regression tests. Each asserts the fail-closed outcome the probe printed on
Phase I-A revision 16464b1. Evidence class: SIMULATED."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.exchange.base import LiveOrderResult
from tests.integration.test_phase1a_disposition import _ambiguous_exit, _past_deadline, _verdict
from tests.integration.test_venue_stops import Harness


async def test_p1_venue_cannot_claim_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    o = await _ambiguous_exit(h, monkeypatch)
    v = await _verdict(h, o)
    assert o.status is OrderStatus.UNKNOWN and not v.void and v.awaiting_finality
    failures = h.rt.orders.integrity_failures
    await h.rt.orders.apply_venue_state(LiveOrderResult(OrderStatus.VOID, o.client_order_id, reason="unexpected adapter status"))
    assert o.status is OrderStatus.UNKNOWN
    assert [x.status for x in h.rt.ledger.load_orders() if x.client_order_id == o.client_order_id] == [OrderStatus.UNKNOWN]
    assert h.rt.orders.integrity_failures == failures + 1


async def test_p2_duplicate_open_order_list_fails_reconciliation(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    real = h.rt.venue.account_activity

    async def dup(start, end):
        a = await real(start, end)
        return replace(a, open_orders=a.open_orders + a.open_orders)

    h.rt.venue.account_activity = dup
    result = await h.rt.full_reconciliation()
    assert not result["ok"] and any("duplicate order ids" in p for p in result["problems"])
    assert any("duplicate exchange order ids" in p for p in result["problems"])


async def test_p3_contradictory_open_order_fails_reconciliation(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    real = h.rt.venue.account_activity

    async def wrong(start, end):
        a = await real(start, end)
        return replace(a, open_orders=tuple(replace(o, filled_quantity=o.quantity / 2, exchange_order_id="different-venue-order") for o in a.open_orders))

    h.rt.venue.account_activity = wrong
    problems = (await h.rt.full_reconciliation())["problems"]
    for needle in ("disagree on", "exchange order id different-venue-order", "cumulative filled", "remaining"):
        assert any(needle in p for p in problems), needle


async def test_p4_rejected_stop_replacement_is_reported_not_counted(tmp_path):
    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00")
    await h.book("101.50")
    old = h.rt._working_stop("BTCUSDT")
    assert old.status is OrderStatus.ACCEPTED and h.rt.protections["BTCUSDT"].stop > old.trigger_price

    async def reject(symbol, side, quantity, trigger_price, client_order_id, *args, **kwargs):
        return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="injected reject")

    h.rt.venue.place_stop_order = reject
    placed = h.rt.metrics["venue_stops_placed"]
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert h.rt._working_stop("BTCUSDT") is None and h.rt.metrics["venue_stops_placed"] == placed
    assert "position without venue stop" in h.alerts


async def test_p5_liquidation_without_cover_fails_reconciliation_and_accounting(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    old = h.rt._working_stop("BTCUSDT")
    await h.rt.orders.cancel(old.client_order_id)
    job = {"reason": "test", "since": h.clock.now(), "attempts": 0, "escalated": False}
    h.rt.liquidations["BTCUSDT"] = job
    h.rt.ledger.save_liquidation("BTCUSDT", job)
    assert h.rt._position_qty("BTCUSDT") > 0 and h.rt._working_stop("BTCUSDT") is None
    for result in (await h.rt.full_reconciliation(), await h.rt.verify_accounting()):
        assert not result["ok"] and any("under liquidation is covered by 0 stop(s) and 0 working exit(s)" in p for p in result["problems"])


async def test_p6_lost_submit_later_canceled_is_never_void(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    venue = h.rt.venue
    real = venue.place_limit_order

    async def lost(*args, **kw):
        raise TimeoutError("request lost")

    venue.place_limit_order = lost
    o = await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                 limit_price=D("90"), time_in_force=TimeInForce.GTC, intent="open_long")
    venue.place_limit_order = real
    assert o.status is OrderStatus.UNKNOWN
    exp = h.rt.ledger.last_dispatch(o.client_order_id)["expires_at"]
    accepted = await real(o.symbol, o.side.value, str(o.quantity), str(o.limit_price), o.client_order_id, o.time_in_force.value, expires_at=exp)
    canceled = await venue.cancel_order(o.symbol, o.client_order_id)
    assert (accepted.status, canceled.status) == (OrderStatus.ACCEPTED, OrderStatus.CANCELED)
    _past_deadline(h, o)
    v = await _verdict(h, o)
    assert not v.void and "venue order history records the order as canceled" in v.reasons
    orig = venue.get_order

    async def invisible(symbol, cid):
        if cid == o.client_order_id:
            return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")
        return await orig(symbol, cid)

    venue.get_order = invisible
    await h.rt.orders.reconcile_open_orders()
    assert o.status is OrderStatus.CANCELED  # from the venue's order history, not from the lookup miss
