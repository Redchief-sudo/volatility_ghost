"""IA-EXT-07 / IA-EXT-09: "the books are consistent" is decided by one
authority (PaperTradingRuntime.full_reconciliation) that checks far more than
balances. Checkpoint tail recovery, kill-switch reset and the final shutdown
verification all use it. Each probe keeps total balances equal (so a
balance-only check would pass) and breaks exactly one other invariant."""
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

from core.constants import OrderSide, OrderType, TimeInForce
from execution.exchange.base import AssetBalance
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _protected_long(tmp_path) -> Harness:
    h = Harness(tmp_path)
    await h.open_long()
    assert h.rt._working_stop("BTCUSDT") is not None
    full = await h.rt.full_reconciliation()
    assert full["ok"], full["problems"]  # control
    return h


async def _problems(h: Harness) -> list[str]:
    full = await h.rt.full_reconciliation()
    assert not full["ok"]
    return full["problems"]


async def test_stop_cancelled_at_venue_behind_our_back_is_detected(tmp_path):
    h = await _protected_long(tmp_path)
    stop = h.rt._working_stop("BTCUSDT")
    await h.rt.venue.cancel_order("BTCUSDT", stop.client_order_id)  # e.g. operator in the venue UI
    problems = await _problems(h)
    assert any("open orders differ" in p for p in problems), problems
    assert any("locked" in p for p in problems), problems  # its reservation was released


async def test_position_without_any_protective_stop_is_detected(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    # An entry with no protection plan: balances will reconcile, protection will not.
    await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                             limit_price=D("100.20"), time_in_force=TimeInForce.IOC, intent="open_long")
    await h.book("100.00")
    assert h.rt._has_position("BTCUSDT") and h.rt._working_stop("BTCUSDT") is None
    balances = await h.rt.reconcile(engage_on_mismatch=False)
    assert balances["status"] == "matched"  # the old balance-only check passed this
    problems = await _problems(h)
    assert any("0 working protective stops" in p for p in problems), problems


async def test_locked_funds_differing_from_reservations_is_detected(tmp_path, monkeypatch):
    h = await _protected_long(tmp_path)
    real = h.rt.venue.account_activity

    async def shifted(start, end):
        activity = await real(start, end)
        base = activity.balances["BTC"]
        # same total, but the venue reports a different split between free and locked
        moved = AssetBalance("BTC", base.free + base.locked, D("0"))
        return replace(activity, balances={**activity.balances, "BTC": moved})

    monkeypatch.setattr(h.rt.venue, "account_activity", shifted)
    problems = await _problems(h)
    assert any("venue locked" in p for p in problems), problems


async def test_ledger_fill_missing_from_venue_history_is_detected(tmp_path, monkeypatch):
    h = await _protected_long(tmp_path)
    real = h.rt.venue.account_activity

    async def amnesiac(start, end):
        activity = await real(start, end)
        return replace(activity, trades=())  # venue no longer shows our entry execution

    monkeypatch.setattr(h.rt.venue, "account_activity", amnesiac)
    problems = await _problems(h)
    assert any("absent from venue history" in p for p in problems), problems


async def test_checkpoint_tail_is_not_reanchored_while_protection_is_missing(tmp_path, monkeypatch):
    h = await _protected_long(tmp_path)
    log = h.rt.checkpoints.log
    real_append = log.append
    outage = {"on": True}

    def flaky(signer, body):
        if outage["on"]:
            raise OSError("anchor volume unavailable")
        return real_append(signer, body)

    monkeypatch.setattr(log, "append", flaky)
    h.rt.kill_switch.engage("test: trip anchoring")
    h.rt.kill_switch.reset()
    assert not h.rt.checkpoints.healthy
    outage["on"] = False
    stop = h.rt._working_stop("BTCUSDT")
    await h.rt.venue.cancel_order("BTCUSDT", stop.client_order_id)
    h.advance(h.t + timedelta(seconds=1))
    await h.rt._recover_checkpoints()
    assert not h.rt.checkpoints.healthy, "tail re-anchored although venue protection is gone"


async def test_final_verification_fails_when_protection_is_missing(tmp_path):
    h = await _protected_long(tmp_path)
    stop = h.rt._working_stop("BTCUSDT")
    await h.rt.venue.cancel_order("BTCUSDT", stop.client_order_id)
    verification = await h.rt.verify_accounting()
    assert not verification["ok"]
