"""Internal fresh-context re-review (round 7) of the IA-EXT-11..15 fixes:
reproductions of its confirmed findings on protection truth (IA-EXT-14/15
class) and venue record keeping (IA-EXT-12/13 class)."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from core.constants import OrderStatus, OrderType
from execution.exchange.base import LiveOrderResult
from tests.integration.test_venue_stops import Harness
from tests.review4.test_ext14_15_protection_truth import _trailing_lag

D = Decimal


async def test_r7_f2_ambiguous_stop_confirmed_at_venue_clears(tmp_path, monkeypatch):
    """The venue accepted the stop but the answer was lost: once the venue
    confirms it, protection is no longer reported as failed (no false halt)."""
    h = await _trailing_lag(tmp_path)
    real = h.rt.venue.place_stop_order

    async def placed_then_lost(*a, **k):
        await real(*a, **k)
        raise TimeoutError("injected: response lost after the venue accepted")

    monkeypatch.setattr(h.rt.venue, "place_stop_order", placed_then_lost)
    await h.rt._sync_stop("BTCUSDT", force=True)
    monkeypatch.undo()
    assert h.rt.protection_failures["BTCUSDT"]["ambiguous"]
    await h.rt.orders.reconcile_open_orders()
    assert h.rt._working_stop("BTCUSDT").status is OrderStatus.ACCEPTED
    assert "BTCUSDT" not in h.rt.protection_failures
    assert (await h.rt.full_reconciliation())["ok"]


async def test_r7_f3_stop_market_protection_reconciles(tmp_path):
    """protective_stop_type: stop_market (supported config) - the venue's
    record of a resting stop matches the ledger's (GTC)."""
    h = Harness(tmp_path, protective_stop_type="stop_market")
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    assert stop is not None and stop.order_type.value == "stop_market"
    full = await h.rt.full_reconciliation()
    assert full["ok"], full["problems"]
    report = await h.rt.drain_and_shutdown()
    assert report["verification"]["ok"], report["verification"]["problems"]


async def test_r7_f3_triggered_stop_limit_still_reported_as_stop(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    sim = h.rt.venue.orders[stop.client_order_id]
    sim.triggered = True
    sim.order_type = OrderType.LIMIT  # what triggering does internally
    assert sim.result().order_type == stop.order_type.value


async def test_r7_f4_late_duplicate_never_overwrites_a_live_order(tmp_path):
    """A delayed duplicate of a live order arriving after its deadline must
    leave the live order's durable record intact (the venue must restart)."""
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    late = h.clock.now() - timedelta(seconds=1)
    result = await h.rt.venue.place_stop_order("BTCUSDT", "sell", "1.998", "98", stop.client_order_id, "97.50", expires_at=late)
    assert result.status is OrderStatus.REJECTED and result.reason == "duplicate client order id"
    h.rt.venue.load()  # would raise on an orphaned reservation
    assert h.rt.venue.orders[stop.client_order_id].active


async def test_r7_f13_unsupported_time_in_force_is_recorded(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    t0 = h.clock.now()
    result = await h.rt.venue.place_limit_order("BTCUSDT", "buy", "0.1", "50", "vg-badtif", "XYZ")
    assert result.status is OrderStatus.REJECTED
    assert [r.status for r in h.rt.venue.order_history(t0, h.clock.now()) if r.client_order_id == "vg-badtif"] == [OrderStatus.REJECTED]


async def test_r7_f5_fresh_stop_refused_by_gate_is_reported(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long()
    await h.rt.orders.cancel(h.rt._working_stop("BTCUSDT").client_order_id)  # stop gone (expired / cancelled)
    h.alerts.clear()

    async def refuse(request, *, replacing=False):
        h.rt._last_gate_reason = "injected: market data stale"
        return False

    monkeypatch.setattr(h.rt, "_gate", refuse)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert h.rt._working_stop("BTCUSDT") is None and h.rt._has_position("BTCUSDT")
    assert "position without venue stop" in h.alerts and "BTCUSDT" in h.rt.protection_failures
    assert h.rt.metrics["venue_stops_rejected"] == 1


async def test_r7_f6_rejected_exit_rearms_protection_immediately(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")

    async def reject(symbol, side, qty, price, cid, tif, expires_at=None):
        return LiveOrderResult(OrderStatus.REJECTED, cid, reason="injected: exit rejected")

    monkeypatch.setattr(h.rt.venue, "place_limit_order", reject)
    await h.rt._submit_exit("BTCUSDT", "take_profit")
    assert [o.status for o in h.orders("exit:take_profit")] == [OrderStatus.REJECTED]
    assert h.rt._working_stop("BTCUSDT") is not None, "position left without a stop after its exit was rejected"


async def test_r7_f6_rejected_exit_with_unplaceable_stop_is_reported(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    h.alerts.clear()

    async def reject(*a, **k):
        cid = k.get("client_order_id") or a[4]
        return LiveOrderResult(OrderStatus.REJECTED, cid, reason="injected")

    monkeypatch.setattr(h.rt.venue, "place_limit_order", reject)
    monkeypatch.setattr(h.rt.venue, "place_stop_order", reject)
    await h.rt._submit_exit("BTCUSDT", "take_profit")
    assert h.rt._working_stop("BTCUSDT") is None
    assert "position without venue stop" in h.alerts and "BTCUSDT" in h.rt.protection_failures


async def test_r7_f7_missing_protection_level_keeps_the_venue_stop(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    h.rt.protections.pop("BTCUSDT")  # restored position awaiting ATR
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert stop.status is OrderStatus.ACCEPTED, "venue-held protection removed for lack of a level"


async def test_r7_f7_position_without_level_or_stop_is_reported(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    await h.rt.orders.cancel(h.rt._working_stop("BTCUSDT").client_order_id)
    h.rt.protections.pop("BTCUSDT")
    h.alerts.clear()
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert "position without venue stop" in h.alerts and "BTCUSDT" in h.rt.protection_failures


async def test_r8_n1_stop_armed_once_a_protection_level_exists(tmp_path):
    """A position with no level and no stop stays due for a stop pass; once a
    level is attached the venue stop is armed without waiting for a fill."""
    from runtime.paper import Protection

    h = Harness(tmp_path)
    await h.open_long()
    await h.rt.orders.cancel(h.rt._working_stop("BTCUSDT").client_order_id)
    saved = h.rt.protections.pop("BTCUSDT")
    h.rt._stops_dirty.clear()  # the stop pass consumes the dirty mark, as _service_stops does
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert "BTCUSDT" in h.rt._stops_dirty
    h.rt.protections["BTCUSDT"] = Protection(saved.stop, saved.take_profit, saved.risk_per_unit)
    for _ in range(3):
        await h.book("100.00", seconds=40)
    assert h.rt._working_stop("BTCUSDT") is not None
    assert "BTCUSDT" not in h.rt.protection_failures
