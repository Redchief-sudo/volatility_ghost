"""REVIEW R2: Fenced raised from the kill-switch write inside _event_failed
escapes run() without setting runtime.fenced; shutdown then runs the full
(non-fenced) path."""
from __future__ import annotations

import asyncio

from data.feeds.live.events import BookEvent
from persistence.ledger import Fenced
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness, _book


async def test_fenced_from_event_failed_escapes_run(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long()
    h2 = await _restart(h, tmp_path)

    async def boom(event):
        raise RuntimeError("injected non-fencing event failure (e.g. venue store IntegrityError)")

    monkeypatch.setattr(h.rt, "process_event", boom)
    h.t = h2.t
    await h.market.on_event(BookEvent(_book(h.t, "100.00", 999)))
    stop = asyncio.Event()
    escaped = None
    try:
        await asyncio.wait_for(h.rt.run(stop), 5)
    except Fenced as exc:
        escaped = exc
    print("escaped:", repr(escaped), "runtime.fenced:", h.rt.fenced, "kill_switch in memory:", h.rt.kill_switch.engaged)
    monkeypatch.undo()
    shutdown_exc = None
    try:
        report = await h.rt.drain_and_shutdown(timeout_seconds=0)
        print("report", report["verification"])
    except Exception as exc:
        shutdown_exc = exc
    print("shutdown raised:", repr(shutdown_exc))
    assert escaped is None and h.rt.fenced, "Fenced escaped run() and runtime.fenced was not set"
