"""R23-01: 'not found' must never be treated as proof of non-acceptance."""
from __future__ import annotations

from decimal import Decimal

from core.constants import OrderStatus
from execution.exchange.base import LiveOrderResult
from tests.integration.test_venue_stops import Harness

D = Decimal


async def test_order_manager_never_infers_rejection_from_absence(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")

    async def boom(*a, **k):
        raise TimeoutError("injected")

    monkeypatch.setattr(h.rt.venue, "place_limit_order", boom)
    await h.book("101.50")
    exit_ = h.orders("exit:take_profit")[0]
    for _ in range(10):  # well past any polling threshold, no time elapsed
        await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN, "absence alone concluded the order"


async def test_filled_but_invisible_order_is_never_voided(tmp_path, monkeypatch):
    """The dangerous case: the venue executed the order, but lookups say not found."""
    from datetime import timedelta

    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    venue = h.rt.venue
    real_get = venue.get_order

    async def invisible(symbol, cid):
        result = await real_get(symbol, cid)
        if cid.startswith("vgp") and h.rt.orders.orders[cid].intent == "exit:take_profit":
            return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")
        return result

    monkeypatch.setattr(venue, "get_order", invisible)
    venue.fill_sink = None  # its fills never reach us either (lost stream)
    venue.state_sink = None
    await h.book("101.50")
    await h.book("101.50")  # executes at the venue, unseen
    exit_ = h.orders("exit:take_profit")[0]
    h.advance(h.t + timedelta(minutes=10))
    for _ in range(5):
        await h.rt.orders.reconcile_open_orders()
    # Acknowledged, then invisible to point lookups: the venue's own order
    # history (IA-EXT-12) records it FILLED, and its trades are booked under
    # the venue's trade ids - never voided, never "rejected", never guessed.
    assert venue.orders[exit_.client_order_id].filled > 0  # it really did execute at the venue
    verdict = await h.rt.orders.resolver.evaluate(exit_, h.rt.ledger.last_dispatch(exit_.client_order_id), h.rt._ledger_view())
    assert not verdict.void  # an acknowledged order is never eligible for VOID
    history = await venue.account_activity(venue.history_start, h.clock.now())
    venue_trades = {t.trade_id for t in history.trades if t.client_order_id == exit_.client_order_id}
    assert venue_trades and exit_.fill_ids == venue_trades  # booked exactly the venue's executions
    assert exit_.status is OrderStatus.FILLED and exit_.client_order_id not in h.rt.orders.unresolved
    assert (await h.rt.reconcile())["status"] == "matched"


async def test_acknowledged_invisible_order_without_history_record_is_escalated(tmp_path, monkeypatch):
    """Without the venue's record the order is left as last confirmed and
    escalated (no history: never concluded)."""
    from dataclasses import replace
    from datetime import timedelta

    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    venue = h.rt.venue
    real_get, real_activity = venue.get_order, venue.account_activity

    async def invisible(symbol, cid):
        result = await real_get(symbol, cid)
        if cid.startswith("vgp") and h.rt.orders.orders[cid].intent == "exit:take_profit":
            return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")
        return result

    async def no_order_history(start, end):
        return replace(await real_activity(start, end), order_history=(), order_history_complete=False)

    monkeypatch.setattr(venue, "get_order", invisible)
    monkeypatch.setattr(venue, "account_activity", no_order_history)
    venue.fill_sink = None
    venue.state_sink = None
    await h.book("101.50")
    await h.book("101.50")
    exit_ = h.orders("exit:take_profit")[0]
    h.advance(h.t + timedelta(minutes=10))
    for _ in range(5):
        await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.ACCEPTED
    assert exit_.client_order_id in h.rt.orders.unresolved
    import asyncio

    await asyncio.gather(*h.rt._background)
    assert "order disposition unresolved - operator review required" in h.alerts
    assert (await h.rt.reconcile())["status"] == "mismatch"  # and the unbooked fill halts trading
    assert h.rt.kill_switch.engaged


def test_bybit_spot_fee_from_cum_fee_detail():
    from execution.exchange.bybit import BybitSpotClient

    row = {"orderStatus": "Filled", "orderId": "1", "cumExecQty": "0.5", "avgPrice": "100", "cumExecFee": "", "cumFeeDetail": {"BTC": "0.0005"}}
    result = BybitSpotClient._order_from_row(row, "c", {})
    assert result.cumulative_fee == D("0.0005") and result.fee_asset == "BTC"
    mixed = BybitSpotClient._order_from_row({**row, "cumFeeDetail": {"BTC": "0.0001", "MNT": "0.2"}}, "c", {})
    assert mixed.fee_asset == "MIXED" and mixed.cumulative_fee is None
