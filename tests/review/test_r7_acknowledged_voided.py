"""REVIEW R7: an acknowledged order regresses to UNKNOWN on an ambiguous
venue answer, after which the resolver treats it as never-acknowledged and
can VOID it automatically."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.exchange.base import LiveOrderResult
from tests.integration.test_venue_stops import Harness

D = Decimal


async def test_acknowledged_order_ends_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    order = await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                     limit_price=D("90.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    await h.book("100.00")
    assert order.status is OrderStatus.ACCEPTED and order.exchange_order_id
    venue = h.rt.venue

    async def timeout(symbol, cid):
        return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="venue timeout")

    monkeypatch.setattr(venue, "get_order", timeout)
    await h.rt.orders.reconcile_open_orders()
    print("after ambiguous query:", order.status.value)
    # the venue then expires the order (its own housekeeping); our stream misses it and the venue no longer finds it
    venue.state_sink = None
    sim_order = venue.orders[order.client_order_id]
    await venue._finish(sim_order, OrderStatus.EXPIRED, "venue housekeeping", False)

    async def not_found(symbol, cid):
        return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")

    monkeypatch.setattr(venue, "get_order", not_found)
    h.advance(h.t + timedelta(seconds=30))
    await h.rt.orders.reconcile_open_orders()
    print("final:", order.status.value, order.reason)
    assert order.status is not OrderStatus.VOID, "acknowledged order (exchange id %s) closed as VOID by automation" % order.exchange_order_id
