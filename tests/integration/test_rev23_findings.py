"""Reproductions of the Rev.2.2 audit findings N-01..N-04 (fail on Rev.2.2)."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from core.constants import OrderStatus
from data.tick_normalization import Tick
from execution.exchange.base import LiveOrderResult
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _restart(old: Harness, tmp_path) -> Harness:
    """Simulate a crash: drop the old process state without shutdown, reopen
    the same ledger. The dead process's lease must expire before a new owner
    may take over (VG-10), so the restart happens just after it."""
    new = Harness(tmp_path)
    expiry = old.rt.ledger.ownership()["lease_expires_at"]
    new.t = max(old.t, expiry)
    new.uid = old.uid
    new.clock.observe(new.t)
    await new.rt.restore()
    return new


# N-01 ----------------------------------------------------------------------
async def test_n01_liquidation_obligation_survives_crash(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    h.advance(h.t + timedelta(seconds=30))  # stale data blocks the exit
    h.rt.kill_switch.engage("maximum drawdown reached")
    await h.rt._on_kill("maximum drawdown reached")
    assert "BTCUSDT" in h.rt.liquidations

    h2 = await _restart(h, tmp_path)  # crash mid-liquidation
    assert "BTCUSDT" in h2.rt.liquidations, "liquidation instruction lost on restart"
    assert h2.rt.liquidations["BTCUSDT"]["reason"] == "kill_switch"
    await h2.book("100.00", seconds=31)
    await h2.book("100.00")
    assert not h2.rt._has_position("BTCUSDT") and not h2.rt.liquidations


# N-02 ----------------------------------------------------------------------
async def test_n02_definitive_exit_failure_rearms_stop_immediately(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    venue = h.rt.venue

    async def reject(symbol, side, quantity, price, cid, tif="GTC"):
        return LiveOrderResult(OrderStatus.REJECTED, cid, reason="injected: venue rejected exit")

    monkeypatch.setattr(venue, "place_limit_order", reject)
    await h.book("101.50")  # TP: stop cancelled, exit rejected
    stop = h.rt._working_stop("BTCUSDT")
    assert stop is not None and stop.status is OrderStatus.ACCEPTED, "position left without venue stop after failed exit"


async def test_n02_ambiguous_exit_does_not_block_stop_rearm(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    venue = h.rt.venue

    async def boom(*a, **k):
        raise TimeoutError("injected: no response from venue")

    monkeypatch.setattr(venue, "place_limit_order", boom)
    await h.book("101.50")
    exit_ = h.orders("exit:take_profit")[0]
    assert exit_.status is OrderStatus.UNKNOWN
    stop = h.rt._working_stop("BTCUSDT")
    assert stop is not None, "ambiguous exit left position without venue stop"


# N-03 ----------------------------------------------------------------------
async def test_n03_failed_event_during_drain_fails_verification(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long()
    from data.feeds.live.events import TradeEvent

    await h.market.on_event(TradeEvent(Tick("BTCUSDT", h.t + timedelta(seconds=1), D("97.00"), D("1"), "sell", "t")))
    real = h.rt.process_event

    async def flaky(event):
        if isinstance(event, TradeEvent):
            raise RuntimeError("injected: stop check crashed")
        return await real(event)

    monkeypatch.setattr(h.rt, "process_event", flaky)
    report = await h.rt.drain_and_shutdown(timeout_seconds=5)
    assert report["failed_events"] == 1
    assert not report["verification"]["ok"]
    assert any("event" in p for p in report["verification"]["problems"])


async def test_n03_event_failure_in_run_loop_fails_closed(tmp_path, monkeypatch):
    import asyncio

    h = Harness(tmp_path)
    await h.open_long()
    from data.feeds.live.events import TradeEvent

    async def boom(event):
        raise RuntimeError("injected")

    monkeypatch.setattr(h.rt, "process_event", boom)
    await h.market.on_event(TradeEvent(Tick("BTCUSDT", h.t + timedelta(seconds=1), D("99.00"), D("1"), "sell", "t")))
    stop = asyncio.Event()
    stop.set()
    await h.rt.run(stop, drain=True)
    assert h.rt.kill_switch.engaged and "event processing" in h.rt.kill_switch.reason


# N-04 ----------------------------------------------------------------------
async def test_n04_paper_venue_orders_survive_restart(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    h2 = await _restart(h, tmp_path)
    restored = h2.rt._working_stop("BTCUSDT")
    assert restored is not None and restored.client_order_id == stop.client_order_id, "venue stop abandoned on restart"
    assert h2.rt.venue.orders[stop.client_order_id].locked == stop.quantity  # base still reserved at the venue
    assert h2.rt.metrics["venue_stops_placed"] == 0  # nothing re-placed: the original order persists
    h2.market.state["BTCUSDT"].book = None
    await h2.book("97.80")
    await h2.trade("97.90")
    assert h2.rt.venue.orders[stop.client_order_id].status is OrderStatus.FILLED
    report = await h2.rt.drain_and_shutdown()
    assert report["verification"]["ok"], report


async def test_n02_unknown_exit_never_reaching_venue_is_resolved(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")

    async def boom(*a, **k):
        raise TimeoutError("injected")

    monkeypatch.setattr(h.rt.venue, "place_limit_order", boom)
    await h.book("101.50")
    exit_ = h.orders("exit:take_profit")[0]
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN  # before the request deadline: the venue could still act
    deadline = h.rt.ledger.last_dispatch(exit_.client_order_id)["expires_at"]
    h.advance(deadline + timedelta(seconds=1))
    await h.rt.orders.reconcile_open_orders()
    # Never "rejected": only proven, from complete venue history, to have had no effect.
    assert exit_.status is OrderStatus.VOID and "venue history" in exit_.reason
    voided = [e for e in h.rt.ledger.order_events(exit_.client_order_id) if e["detail"].get("event") == "voided"]
    assert voided and voided[0]["detail"]["evidence"]["digest"], "VOID recorded without its evidence"


async def test_restore_order_closed_at_venue_but_not_yet_in_ledger(tmp_path):
    """Crash window found by the SIGKILL test: the venue closed the order but
    the crash came before the ledger recorded it. The paper venue now keeps
    its own terminal record, so restore takes the venue's answer."""
    from core.constants import OrderSide, OrderType, TimeInForce

    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    order = await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                     limit_price=D("90.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    await h.book("100.00")
    assert order.status is OrderStatus.ACCEPTED
    h.rt.venue.state_sink = None  # the venue's close never reaches the ledger (crash)
    await h.rt.venue.cancel_order("BTCUSDT", order.client_order_id)
    h2 = await _restart(h, tmp_path)
    restored = h2.rt.orders.orders[order.client_order_id]
    assert restored.status is OrderStatus.CANCELED, restored.status


async def test_acknowledged_order_unknown_to_venue_is_contained_not_concluded(tmp_path):
    """An order the ledger holds as acknowledged but the venue has no record
    of is never concluded automatically: it stays open and is escalated."""
    from core.constants import OrderSide, OrderType, TimeInForce
    from execution.order_state import ManagedOrder

    h = Harness(tmp_path)
    await h.rt.restore()
    ghost = ManagedOrder("vgp-ghost", "BTCUSDT", OrderSide.BUY, OrderType.LIMIT, D("1"), "open_long",
                         limit_price=D("100.00"), time_in_force=TimeInForce.IOC)
    ghost.status = OrderStatus.ACCEPTED
    h.rt.ledger.upsert_order(ghost)
    h2 = await _restart(h, tmp_path)
    restored = h2.rt.orders.orders["vgp-ghost"]
    assert restored.status is OrderStatus.ACCEPTED
    assert "vgp-ghost" in h2.rt.orders.unresolved
    import asyncio

    await asyncio.gather(*h2.rt._background)
    assert any("unresolved" in a for a in h2.alerts)
