"""Independent re-review of the IA-EXT fixes (round 3) found that the single
consistency authority still had gaps. Reproductions:

* R3-F1: full_reconciliation judged freshness against the window the venue's
  answer declared for itself, so a stale cached answer vouched for itself
  (the IA-EXT-05 class on the EXT-07/09 path).
* R3-F2: an order of undetermined disposition (UNKNOWN, before finality)
  was ignored, so the books were declared consistent while it could still
  execute.
* R3-F4: protection was checked by order id and size only; a venue stop with
  a different trigger passed.
* R3-F7: after a legacy migration the venue's opening-balance adjustments were
  unattributable forever (permanent false halt).
"""
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

from core.constants import OrderStatus
from persistence.ledger import Ledger
from tests.integration.test_phase1a_disposition import _ambiguous_exit
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _protected(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    assert (await h.rt.full_reconciliation())["ok"]
    return h


async def test_r3_f1_stale_answer_cannot_vouch_for_itself(tmp_path, monkeypatch):
    h = await _protected(tmp_path)
    real = h.rt.venue.account_activity
    cached = await real(h.rt.venue.history_start, h.t)  # taken while protected
    stop = h.rt._working_stop("BTCUSDT")
    await h.rt.venue.cancel_order("BTCUSDT", stop.client_order_id)  # protection then lost at the venue
    h.advance(h.t + timedelta(hours=2))

    async def stale(start, end):
        return cached  # self-consistent: its own end and as_of match each other

    monkeypatch.setattr(h.rt.venue, "account_activity", stale)
    full = await h.rt.full_reconciliation()
    assert not full["ok"], "a two-hour-old snapshot was accepted as current"
    assert any("stale" in p or "does not cover" in p for p in full["problems"]), full["problems"]


async def test_r3_f2_order_of_undetermined_disposition_blocks_consistency(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    assert exit_.status is OrderStatus.UNKNOWN and exit_.client_order_id not in h.rt.orders.unresolved  # before finality
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("undetermined venue disposition" in p for p in full["problems"]), full["problems"]


async def test_r3_f4_venue_stop_with_other_trigger_is_not_protection(tmp_path, monkeypatch):
    h = await _protected(tmp_path)
    stop = h.rt._working_stop("BTCUSDT")
    real = h.rt.venue.account_activity

    async def moved(start, end):
        activity = await real(start, end)
        orders = tuple(replace(o, trigger_price=D("0.01")) if o.client_order_id == stop.client_order_id else o for o in activity.open_orders)
        return replace(activity, open_orders=orders)

    monkeypatch.setattr(h.rt.venue, "account_activity", moved)
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("trigger 0.01" in p for p in full["problems"]), full["problems"]
    assert not (await h.rt.verify_accounting())["ok"]


async def test_r3_f4_venue_not_reporting_stop_terms_is_unproven(tmp_path, monkeypatch):
    h = await _protected(tmp_path)
    real = h.rt.venue.account_activity

    async def opaque(start, end):
        activity = await real(start, end)
        return replace(activity, open_orders=tuple(replace(o, trigger_price=None, side=None) for o in activity.open_orders))

    monkeypatch.setattr(h.rt.venue, "account_activity", opaque)
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("protection unproven" in p for p in full["problems"]), full["problems"]


async def _migrated_flat(tmp_path, monkeypatch) -> Harness:
    """A pre-v4 ledger with a completed round trip (flat, so no protection is
    involved) whose venue store is created by migration on restart."""
    h = Harness(tmp_path, take_profit_r=1.0)
    await h.open_long(tp="101.00")
    await h.book("101.50")
    await h.book("101.50")
    assert not h.rt._has_position("BTCUSDT") and h.rt.ledger.load_fills()
    store = h.rt.cfg.venue_store_path
    h.rt.venue_store.close()
    for suffix in ("", "-wal", "-shm"):
        store.with_name(store.name + suffix).unlink(missing_ok=True)
    real_binding = Ledger.binding
    monkeypatch.setattr(Ledger, "was_migrated_from", lambda self, v: True)
    monkeypatch.setattr(Ledger, "binding", lambda self, k: None if k == "venue_store_id" else real_binding(self, k))
    h2 = await _restart(h, tmp_path)
    monkeypatch.setattr(Ledger, "binding", real_binding)
    assert h2.rt.venue_store.get_meta("origin") == "migrated-from-ledger"
    return h2


async def test_r3_f7_migration_opening_balances_are_attributed(tmp_path, monkeypatch):
    h = await _migrated_flat(tmp_path, monkeypatch)
    full = await h.rt.full_reconciliation()
    assert full["ok"], full["problems"]


async def test_r3_f7_wrong_opening_balance_is_still_caught(tmp_path, monkeypatch):
    h = await _migrated_flat(tmp_path, monkeypatch)
    real = h.rt.venue.account_activity

    async def inflated(start, end):
        activity = await real(start, end)
        moves = tuple(replace(m, amount=m.amount + 1) if m.reference == "migration-opening-balance" else m for m in activity.movements)
        return replace(activity, movements=moves)

    monkeypatch.setattr(h.rt.venue, "account_activity", inflated)
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("migration opening balance" in p for p in full["problems"]), full["problems"]


# ---------------------------------------------------- round-4 re-review (R4-N2)
async def test_r4_n2_trailing_stop_lagging_in_throttle_converges_at_shutdown(tmp_path):
    """The venue stop legitimately lags a trailing protection level inside the
    replace throttle. Verification still requires the intended level, so
    shutdown must converge the venue before it stops watching."""
    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00", seconds=1)
    await h.book("101.50", seconds=1)  # protection trails up; replacement throttled
    protection = h.rt.protections["BTCUSDT"].stop
    assert h.rt._working_stop("BTCUSDT").trigger_price < protection
    assert not (await h.rt.full_reconciliation())["ok"]  # truthfully not yet at the intended level
    report = await h.rt.drain_and_shutdown(timeout_seconds=1)
    assert report["verification"]["ok"], report["verification"]["problems"]
    held = [o for o in (await h.rt.venue.account_activity(h.rt.venue.history_start, h.t)).open_orders]
    assert [o.trigger_price for o in held] == [protection]  # the venue holds the intended protection


# ---------------------------------------------------- round-5 re-review (R5-R1)
async def test_r5_r1_stop_never_cancelled_when_its_replacement_is_refused(tmp_path):
    """A trailing stop lags at shutdown, and the replacement is refused by the
    pre-trade gate (market data went stale before SIGTERM). The old stop must
    stay: a lagging stop is protection, no stop is none."""
    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00", seconds=1)
    await h.book("101.50", seconds=1)
    old = h.rt._working_stop("BTCUSDT")
    assert old.trigger_price < h.rt.protections["BTCUSDT"].stop
    h.advance(h.t + timedelta(minutes=10))  # feed silent: book stale
    report = await h.rt.drain_and_shutdown(timeout_seconds=1)
    held = (await h.rt.venue.account_activity(h.rt.venue.history_start, h.clock.now())).open_orders
    assert [o.client_order_id for o in held] == [old.client_order_id], "the only venue stop was removed"
    assert not report["verification"]["ok"]  # and the lag is reported truthfully
    assert any("not the protection level" in p for p in report["verification"]["problems"])


# ---------------------------------------------------- round-6 re-review (R6-S1/S2)
async def test_r6_s1_shutdown_rearms_protection_after_cancelling_a_pending_exit(tmp_path):
    """The runtime's own IOC exit had taken the stop's base when shutdown came;
    cancelling it must be followed by re-arming venue protection."""
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    await h.book("101.50")  # take-profit exit submitted, waiting out venue latency
    assert [o.status for o in h.rt.orders.orders.values() if o.intent.startswith("exit:")] == [OrderStatus.ACCEPTED]
    assert h.rt._working_stop("BTCUSDT") is None  # the exit owns the position right now
    report = await h.rt.drain_and_shutdown(timeout_seconds=1)
    assert h.rt._has_position("BTCUSDT")
    held = (await h.rt.venue.account_activity(h.rt.venue.history_start, h.clock.now())).open_orders
    assert [o.trigger_price for o in held] == [h.rt.protections["BTCUSDT"].stop], "position left without a venue stop"
    assert report["verification"]["ok"], report["verification"]["problems"]


async def test_r6_s2_undispatchable_replacement_keeps_the_working_stop(tmp_path, monkeypatch):
    """A replacement the runtime could not dispatch (lease budget) is detected
    before the working stop is cancelled."""
    from persistence.ledger import DispatchRefused

    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00", seconds=1)
    await h.book("101.50", seconds=1)
    old = h.rt._working_stop("BTCUSDT")

    def refuse():
        raise DispatchRefused("lease too short for a request deadline")

    monkeypatch.setattr(h.rt.ownership, "authorize", refuse)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert h.rt._working_stop("BTCUSDT") is old and old.status.is_open


async def test_r6_s2_dispatch_failure_after_cancel_is_alerted_never_silent(tmp_path, monkeypatch):
    from persistence.ledger import DispatchRefused

    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=30)
    await h.open_long()
    await h.book("100.00", seconds=1)
    await h.book("101.50", seconds=1)
    real = h.rt.orders.submit

    async def refuse(**kw):
        if kw.get("intent") == "protective_stop":
            raise DispatchRefused("injected after authorization")
        return await real(**kw)

    monkeypatch.setattr(h.rt.orders, "submit", refuse)
    await h.rt._sync_stop("BTCUSDT", force=True)
    assert "position without venue stop" in h.alerts
    assert "BTCUSDT" in h.rt._stops_dirty
