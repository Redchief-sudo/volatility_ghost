"""IA-EXT-05: venue activity metadata is evidence too. Stale, future-dated,
contradictory or structurally impossible answers must never authorize VOID.
Each case takes a VOID-eligible order (past finality, otherwise clean history)
and corrupts exactly one metadata field."""
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta

import pytest

from core.constants import OrderStatus
from tests.integration.test_phase1a_disposition import _ambiguous_exit, _past_deadline, _verdict
from tests.integration.test_venue_stops import Harness


def _stale(a):
    return replace(a, as_of=a.as_of - timedelta(hours=1))


def _future(a):
    return replace(a, as_of=a.as_of + timedelta(hours=1))


def _end_after_as_of(a):
    return replace(a, end=a.as_of + timedelta(hours=1))


def _zero_pages(a):
    return replace(a, pages=0)


def _complete_with_reason(a):
    return replace(a, incomplete_reason="page 2 timed out")  # complete=True yet a reason


def _history_after_as_of(a):
    return replace(a, history_start=a.as_of + timedelta(seconds=5))


def _record_outside_window(a, earlier_trades):
    # the entry execution, which predates the requested window, smuggled in
    assert earlier_trades, "control: the entry produced a venue trade"
    return replace(a, trades=(*a.trades, earlier_trades[0]))


def _closed_order_listed_open(a):
    if not a.open_orders:
        pytest.skip("no open order to corrupt")
    closed = replace(a.open_orders[0], status=OrderStatus.FILLED)
    return replace(a, open_orders=(closed, *a.open_orders[1:]))


CORRUPTIONS = {
    "stale as_of": (_stale, "snapshot is stale"),
    "future as_of": (_future, "after it was received"),
    "window end beyond snapshot": (_end_after_as_of, "window ends after the snapshot"),
    "zero pages": (_zero_pages, "from 0 retrieved pages"),
    "complete but with an incomplete reason": (_complete_with_reason, "flagged complete but carries"),
    "history start after snapshot": (_history_after_as_of, "begins after the snapshot"),
    "trade outside the window": (_record_outside_window, "outside the declared history window"),
    "non-open order in open list": (_closed_order_listed_open, "contains orders that are not open"),
}


@pytest.mark.parametrize("name", sorted(CORRUPTIONS))
async def test_corrupted_activity_metadata_never_voids(tmp_path, monkeypatch, name):
    corrupt, expect = CORRUPTIONS[name]
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    clean = await _verdict(h, exit_)
    assert clean.void, clean.reasons  # control: the honest answer would void it
    real = h.rt.venue.account_activity

    entry_trades = [t for t in (await real(h.rt.venue.history_start, exit_.created_at)).trades if t.timestamp < exit_.created_at]

    async def corrupted(start, end):
        activity = await real(start, end)
        return corrupt(activity, entry_trades) if corrupt is _record_outside_window else corrupt(activity)

    monkeypatch.setattr(h.rt.venue, "account_activity", corrupted)
    verdict = await _verdict(h, exit_)
    assert not verdict.void, f"{name} authorized VOID"
    assert any(expect in r.lower() for r in verdict.reasons), verdict.reasons
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN
