"""N1: a local send-window refusal is still raised as Fenced; the runtime then
declares itself fenced (ownership passed) while it still owns the ledger."""
from __future__ import annotations

from datetime import timedelta

from data.feeds.live.events import BookEvent
from tests.integration.test_venue_stops import Harness, _book


async def test_stall_between_authorize_and_send_is_reported_as_split_brain(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    import execution.order_manager as om
    real = om.time.monotonic
    n = {"c": 0}

    def stalled():
        n["c"] += 1
        return real() if n["c"] == 1 else real() + h.rt.ownership.settings.request_deadline_seconds + 1

    monkeypatch.setattr(om.time, "monotonic", stalled)
    h.t += timedelta(seconds=1)
    await h.market.on_event(BookEvent(_book(h.t, "101.50", 500)))
    for e in await h.market.take(0):
        await h.rt._process_guarded(e)
    monkeypatch.undo()
    h.rt.ledger.assert_owner()  # still the owner
    report = await h.rt.drain_and_shutdown(timeout_seconds=0)
    print("fenced flag:", h.rt.fenced, "report:", report["verification"]["problems"])
    assert not h.rt.fenced, "local send-window refusal reported as loss of ownership"
