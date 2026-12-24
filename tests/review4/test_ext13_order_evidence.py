"""IA-EXT-13: contradictory or missing open-order evidence is never
reconciliation success. Each probe keeps everything else honest and corrupts
one aspect of the venue's order evidence."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from tests.integration.test_venue_stops import Harness

D = Decimal


async def _protected(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    full = await h.rt.full_reconciliation()
    assert full["ok"], full["problems"]  # control
    return h


def _patch_open(h, monkeypatch, fn):
    real = h.rt.venue.account_activity

    async def patched(start, end):
        activity = await real(start, end)
        return fn(activity)

    monkeypatch.setattr(h.rt.venue, "account_activity", patched)


async def _problems(h):
    full = await h.rt.full_reconciliation()
    assert not full["ok"], "corrupted order evidence reconciled"
    return full["problems"]


async def test_duplicate_open_order_record(tmp_path, monkeypatch):
    """Auditor's probe 1."""
    h = await _protected(tmp_path)
    _patch_open(h, monkeypatch, lambda a: replace(a, open_orders=(*a.open_orders, a.open_orders[0])))
    assert any("duplicate order ids" in p for p in await _problems(h))


async def test_wrong_cumulative_filled_and_exchange_order_id(tmp_path, monkeypatch):
    """Auditor's probe 2."""
    h = await _protected(tmp_path)
    _patch_open(h, monkeypatch, lambda a: replace(a, open_orders=tuple(
        replace(o, filled_quantity=D("0.5"), exchange_order_id="sim-forged-9") for o in a.open_orders)))
    problems = await _problems(h)
    assert any("exchange order id" in p for p in problems), problems
    assert any("cumulative filled" in p for p in problems), problems


@pytest.mark.parametrize("field,value,expect", [
    ("status", OrderStatus.PARTIALLY_FILLED, "status"),
    ("time_in_force", "ioc", "time in force"),
    ("quantity", D("0.5"), "quantity"),
])
async def test_each_order_term_is_compared(tmp_path, monkeypatch, field, value, expect):
    h = await _protected(tmp_path)
    _patch_open(h, monkeypatch, lambda a: replace(a, open_orders=tuple(replace(o, **{field: value}) for o in a.open_orders)))
    assert any(expect in p for p in await _problems(h))


@pytest.mark.parametrize("field", ["exchange_order_id", "filled_quantity", "time_in_force", "quantity", "trigger_price"])
async def test_missing_required_evidence_is_not_a_match(tmp_path, monkeypatch, field):
    h = await _protected(tmp_path)
    _patch_open(h, monkeypatch, lambda a: replace(a, open_orders=tuple(replace(o, **{field: None}) for o in a.open_orders)))
    assert any("lacks required evidence" in p or "unproven" in p for p in await _problems(h))


async def test_duplicate_exchange_order_ids(tmp_path, monkeypatch):
    h = await _protected(tmp_path)
    await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("0.1"), order_type=OrderType.LIMIT, limit_price=D("50"),
                             time_in_force=TimeInForce.GTC, intent="open_long")
    _patch_open(h, monkeypatch, lambda a: replace(a, open_orders=tuple(replace(o, exchange_order_id="sim-same") for o in a.open_orders)))
    assert any("duplicate exchange order ids" in p for p in await _problems(h))


async def test_venue_terminal_record_contradicting_the_ledger(tmp_path, monkeypatch):
    """IA-EXT-12 on the consistency path: a closed order the ledger holds with
    another disposition than the venue's record."""
    h = await _protected(tmp_path)
    entry = [o for o in h.rt.orders.orders.values() if o.intent == "open_long"][0]
    _patch_open(h, monkeypatch, lambda a: replace(a, order_history=tuple(
        replace(o, status=OrderStatus.CANCELED) if o.client_order_id == entry.client_order_id else o for o in a.order_history)))
    assert any("venue records" in p and entry.client_order_id in p for p in await _problems(h))


async def test_incomplete_order_history_fails_consistency(tmp_path, monkeypatch):
    h = await _protected(tmp_path)
    _patch_open(h, monkeypatch, lambda a: replace(a, order_history_complete=False))
    assert any("order history incomplete" in p for p in await _problems(h))
