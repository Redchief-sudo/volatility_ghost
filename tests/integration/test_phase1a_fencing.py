"""VG-10: single-writer ownership with fencing tokens. A stale owner can
neither write the ledger nor reach the venue, a takeover waits until the
previous owner's requests are dead, and in-flight requests are reconciled."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.fencing import OwnershipManager
from execution.paper_venue_store import PaperVenueStore
from persistence.ledger import Fenced, Ledger, OwnershipConflict, OwnershipError
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness

D = Decimal
REPO = Path(__file__).resolve().parents[2]


async def test_takeover_refused_while_previous_lease_is_live(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    h2 = Harness(tmp_path)
    h2.clock.observe(h.t)
    with pytest.raises(OwnershipConflict):
        await h2.rt.restore()


async def test_stale_owner_cannot_write_or_dispatch_after_takeover(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    h2 = await _restart(h, tmp_path)  # h is now stale (suspended past its lease)
    chain_before = h2.rt.ledger.chain_head()
    venue_orders_before = len(h.rt.venue.orders)
    with pytest.raises(Fenced):
        await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                 limit_price=D("99.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    with pytest.raises(Fenced):
        h.rt.kill_switch.engage("stale process trying to write")
    with pytest.raises(Fenced):
        await h.rt.orders.cancel(h.rt._working_stop("BTCUSDT").client_order_id)
    assert h2.rt.ledger.chain_head() == chain_before, "stale owner changed the ledger"
    assert len(h.rt.venue.orders) == venue_orders_before, "stale owner reached the venue"
    assert h.rt.ledger.verify_chain()["ok"]


async def test_venue_rejects_request_arriving_after_its_deadline(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    deadline = h.clock.now() - timedelta(milliseconds=1)
    result = await h.rt.venue.place_limit_order("BTCUSDT", "buy", "1", "99.00", "late-1", "GTC", expires_at=deadline)
    assert result.status is OrderStatus.REJECTED and "deadline" in result.reason
    assert "late-1" not in h.rt.venue.orders


async def test_request_not_sent_when_authorization_outlives_its_budget(tmp_path, monkeypatch):
    """The process stalled between authorization and send: it abandons the
    request (journaled as not sent) instead of sending a stale one."""
    h = Harness(tmp_path)
    await h.rt.restore()
    await h.book("100.00")
    import execution.order_manager as om

    real = om.time.monotonic
    calls_seen = {"n": 0}
    stall = h.rt.ownership.settings.request_deadline_seconds + 1

    def stalled():  # authorization reads the clock first; every later read is after the stall
        calls_seen["n"] += 1
        return real() if calls_seen["n"] == 1 else real() + stall

    calls = []
    monkeypatch.setattr(h.rt.venue, "place_limit_order", lambda *a, **k: calls.append(a))
    monkeypatch.setattr(om.time, "monotonic", stalled)
    from persistence.ledger import DispatchRefused

    with pytest.raises(DispatchRefused):  # a local refusal, not a loss of ownership
        await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                 limit_price=D("99.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    assert not calls, "request sent after its authorization expired"
    [dispatch] = [d for d in h.rt.ledger.open_dispatches()] or [None]
    assert dispatch is None  # concluded as not sent


class _Crash(BaseException):
    """Process death between journaling a request and sending it."""


async def test_inflight_request_of_dead_owner_is_reconciled_on_takeover(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")

    async def die(*a, **k):
        raise _Crash()

    monkeypatch.setattr(h.rt.venue, "place_limit_order", die)
    with pytest.raises(_Crash):
        await h.book("101.50")  # take-profit exit journaled, then the process dies
    monkeypatch.undo()
    [inflight] = h.rt.ledger.open_dispatches()
    exit_cid = inflight["client_order_id"]
    h2 = await _restart(h, tmp_path)
    assert h2.rt.ownership.token > inflight["token"]
    order = h2.rt.orders.orders[exit_cid]
    assert order.status is OrderStatus.VOID, (order.status, h2.rt.orders.unresolved.get(exit_cid))
    assert not h2.rt.ledger.open_dispatches(), "in-flight request left unreconciled after takeover"


async def test_replay_takeover_before_ready_is_refused(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    ownership = h.rt.ledger.ownership()
    h2 = Harness(tmp_path)
    h2.clock.observe(ownership["lease_expires_at"] - timedelta(seconds=1))
    with pytest.raises(OwnershipError):
        await h2.rt.restore()


def test_token_never_reissued_below_anchored_maximum(tmp_path):
    ledger = Ledger(tmp_path / "l.db")
    from execution.simulator import SimulatedExchange

    caps = SimulatedExchange({}, {}, {}, lambda s: None).capabilities()
    owner = OwnershipManager(ledger, caps, clock=lambda: datetime.now(timezone.utc))
    assert owner.acquire(min_token=41)["token"] == 42


def test_venue_without_deadline_enforcement_is_refused(tmp_path):
    from dataclasses import replace

    from execution.simulator import SimulatedExchange

    caps = replace(SimulatedExchange({}, {}, {}, lambda s: None).capabilities(), enforces_request_deadline=False)
    with pytest.raises(OwnershipError):
        OwnershipManager(Ledger(tmp_path / "l.db"), caps, clock=lambda: datetime.now(timezone.utc))


def _write_lock_free(ledger_path) -> bool:
    import sqlite3

    probe = sqlite3.connect(str(ledger_path), timeout=0.05, isolation_level=None)
    try:
        probe.execute("BEGIN IMMEDIATE")
        probe.execute("ROLLBACK")
        return True
    except sqlite3.OperationalError:
        return False
    finally:
        probe.close()


def _suspend_between_transactions(proc, ledger_path, attempts=200) -> None:
    """SIGSTOP the owner at a point where it holds no SQLite write lock (the
    case the lease/fencing protocol is about; the mid-transaction case is
    test_takeover_refused_explicitly_while_suspended_owner_holds_write_lock)."""
    for _ in range(attempts):
        os.kill(proc.pid, signal.SIGSTOP)
        if _write_lock_free(ledger_path):
            return
        os.kill(proc.pid, signal.SIGCONT)
        time.sleep(0.01)
    raise AssertionError("owner never observed outside a write transaction")


def test_takeover_refused_explicitly_while_suspended_owner_holds_write_lock(tmp_path):
    import sqlite3

    owner = Ledger(tmp_path / "l.db")
    owner.acquire_ownership("old", 0.01, skew_seconds=0.0)
    time.sleep(0.05)  # its lease has expired...
    contender = Ledger(tmp_path / "l.db")
    contender._conn.execute("PRAGMA busy_timeout=100")
    holder = sqlite3.connect(str(tmp_path / "l.db"), isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")  # ...but it is frozen holding the write lock
    try:
        with pytest.raises(OwnershipConflict, match="write lock held"):
            Ledger(tmp_path / "l.db")  # opening refuses explicitly too
        with pytest.raises(OwnershipConflict, match="write lock held"):
            contender.acquire_ownership("new", 5.0, skew_seconds=0.0)
    finally:
        holder.execute("ROLLBACK")
        holder.close()
    assert contender.acquire_ownership("new", 5.0, skew_seconds=0.0)["token"] == 2  # once released, takeover proceeds


def test_suspended_owner_process_is_fenced_after_takeover(tmp_path):
    """Real processes: SIGSTOP the owner past its lease, take over, SIGCONT."""
    ledger_path, venue_path = tmp_path / "l.db", tmp_path / "venue.db"
    proc = subprocess.Popen([sys.executable, "-m", "tests.fixtures.stale_owner", str(ledger_path), str(venue_path)],
                            cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        ready = proc.stdout.readline().split()
        assert ready[0] == "READY", ready
        stale_token = int(ready[1])
        time.sleep(0.4)  # let it trade
        _suspend_between_transactions(proc, ledger_path)
        frozen_at = datetime.now(timezone.utc)
        time.sleep(3.0 + 0.6)  # past its 3 s lease
        new_owner = Ledger(ledger_path)
        venue_caps = __import__("execution.simulator", fromlist=["SimulatedExchange"]).SimulatedExchange({}, {}, {}, lambda s: None).capabilities()
        manager = OwnershipManager(new_owner, venue_caps, clock=lambda: datetime.now(timezone.utc))
        grant = manager.acquire()
        taken_at = datetime.now(timezone.utc)
        assert grant["token"] > stale_token
        os.kill(proc.pid, signal.SIGCONT)
        out, _ = proc.communicate(timeout=20)
    finally:
        if proc.poll() is None:
            proc.kill()
    assert proc.returncode == 4, out
    assert "FENCED" in out
    with new_owner._lock:
        late = new_owner._conn.execute("SELECT COUNT(*) FROM dispatch_events WHERE token=? AND ts > ?", (stale_token, taken_at.isoformat())).fetchone()[0]
    assert late == 0, "stale owner journaled a request after losing ownership"
    store = PaperVenueStore(venue_path)
    # Judged by when the venue *received* the order, not by the trade's time: this
    # venue lives in the frozen process, so an order it received before the freeze
    # may execute on resume. That one was sent by the rightful owner.
    received = {o.client_order_id: datetime.fromisoformat(o.state["created_at"]) for o in store.load_orders()}
    trades = store.load_trades()
    assert trades and all(t.client_order_id in received for t in trades)
    late_requests = [t for t in trades if received[t.client_order_id] > frozen_at]
    assert not late_requests, "a request the venue received after the owner was suspended was executed"
    assert new_owner.verify_chain()["ok"]


async def test_local_dispatch_refusal_is_not_reported_as_lost_ownership(tmp_path):
    """Before reconciliation a dispatch is refused, but ownership is not lost:
    the runtime must not report itself fenced."""
    from persistence.ledger import DispatchRefused

    h = Harness(tmp_path)
    await h.rt.restore()
    h.rt.ownership.reconciled = False
    with pytest.raises(DispatchRefused):
        await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                 limit_price=D("99.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    assert not h.rt.fenced
    h.rt.ledger.assert_owner()  # still the owner
