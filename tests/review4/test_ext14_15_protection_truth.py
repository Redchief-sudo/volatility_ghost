"""IA-EXT-14: a protective stop counts as placed only when the venue
acknowledges it; a rejected or ambiguous one raises the critical alert and a
recovery obligation, and consistency fails.

IA-EXT-15: a liquidation obligation never exempts an exposed position from
protection verification."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

from core.constants import OrderStatus
from execution.exchange.base import LiveOrderResult
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _trailing_lag(tmp_path):
    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00", seconds=1)
    await h.book("101.50", seconds=1)
    assert h.rt._working_stop("BTCUSDT").trigger_price < h.rt.protections["BTCUSDT"].stop
    return h


async def test_rejected_replacement_is_reported_not_counted(tmp_path, monkeypatch):
    """Auditor's probe: working stop + updated trailing level; the venue
    rejects the replacement."""
    h = await _trailing_lag(tmp_path)
    original = h.rt._working_stop("BTCUSDT")
    placed_before = h.rt.metrics["venue_stops_placed"]

    async def reject(*a, **k):
        cid = k["client_order_id"] if "client_order_id" in k else a[4]
        return LiveOrderResult(OrderStatus.REJECTED, cid, reason="injected: venue rejected the stop")

    monkeypatch.setattr(h.rt.venue, "place_stop_order", reject)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert original.status is OrderStatus.CANCELED  # the gate admitted it, so the old one was cancelled
    assert h.rt._working_stop("BTCUSDT") is None
    assert h.rt.metrics["venue_stops_placed"] == placed_before, "a rejected stop was counted as placed"
    assert h.rt.metrics["venue_stops_rejected"] == 1
    assert "position without venue stop" in h.alerts
    assert "BTCUSDT" in h.rt.protection_failures and "BTCUSDT" in h.rt._stops_dirty  # recovery obligation
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("venue protection failed" in p for p in full["problems"])


async def test_recovery_obligation_clears_once_a_stop_is_acknowledged(tmp_path, monkeypatch):
    h = await _trailing_lag(tmp_path)

    async def reject(*a, **k):
        cid = k["client_order_id"] if "client_order_id" in k else a[4]
        return LiveOrderResult(OrderStatus.REJECTED, cid, reason="injected")

    monkeypatch.setattr(h.rt.venue, "place_stop_order", reject)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert "BTCUSDT" in h.rt.protection_failures
    monkeypatch.undo()
    await h.rt._service_stops(force=True)
    assert h.rt._working_stop("BTCUSDT") is not None and "BTCUSDT" not in h.rt.protection_failures


async def test_ambiguous_stop_is_unconfirmed_protection(tmp_path, monkeypatch):
    h = await _trailing_lag(tmp_path)

    async def lost(*a, **k):
        raise TimeoutError("injected: response lost")

    monkeypatch.setattr(h.rt.venue, "place_stop_order", lost)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert h.rt.metrics["venue_stops_ambiguous"] == 1 and h.rt.protection_failures["BTCUSDT"]["ambiguous"]
    assert "venue protection unconfirmed" in h.alerts
    assert not (await h.rt.full_reconciliation())["ok"]


async def test_liquidation_obligation_is_not_protection(tmp_path):
    """Auditor's probe: persisted liquidation obligation, stop cancelled, no
    exit working."""
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    await h.rt.orders.cancel(stop.client_order_id)
    job = {"reason": "probe", "since": datetime(2026, 3, 2, tzinfo=timezone.utc), "attempts": 0, "escalated": False}
    h.rt.liquidations["BTCUSDT"] = job
    h.rt.ledger.save_liquidation("BTCUSDT", job)
    assert h.rt._has_position("BTCUSDT") and h.rt._working_exit("BTCUSDT") is None
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("under liquidation is covered by 0 stop(s) and 0 working exit(s)" in p for p in full["problems"]), full["problems"]
    assert not (await h.rt.verify_accounting())["ok"]


async def test_liquidation_with_its_stop_still_held_is_verified(tmp_path):
    """A blocked liquidation keeps the venue stop; the stop is verified like any other."""
    h = Harness(tmp_path)
    await h.open_long()
    job = {"reason": "probe", "since": datetime(2026, 3, 2, tzinfo=timezone.utc), "attempts": 0, "escalated": False}
    h.rt.liquidations["BTCUSDT"] = job
    full = await h.rt.full_reconciliation()
    assert full["ok"], full["problems"]
