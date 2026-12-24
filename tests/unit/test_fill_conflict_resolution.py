"""R255-03 and R255-02 at the unit level.

A fill conflict is concluded in the same transaction that books the fill: an
error or a killed process at any write leaves neither, and every row is there
once it succeeds. Uses the real order manager and the real SQLite ledger.
Evidence class: SIMULATED."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace

import pytest

import scripts.kraken_conformance as kc
from core.constants import OrderSide, OrderStatus, OrderType
from execution.disposition import fill_from_trade
from execution.exchange.base import AssetBalance, BalanceMovement, LiveOrderResult, VenueTrade
from execution.order_manager import OrderManager
from execution.order_state import Fill, ManagedOrder
from persistence.ledger import Ledger, LedgerIntegrityError

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
VENUE_FILL = Fill("T1", "c1", "BTCUSD", OrderSide.BUY, D("1"), D("100"), D("0.4"), "USD", "taker", T0, D("100"))


def _manager(ledger: Ledger) -> OrderManager:
    venue = SimpleNamespace(register_client_orders=lambda orders: None, bind_dispatch_authority=lambda ledger, fence: None)  # never called: no dispatch here
    manager = OrderManager(venue, ledger, fence=SimpleNamespace(), clock=lambda: T0)
    manager.restore()
    return manager


def _contested(path: Path, *, booked: Fill | None = None) -> None:
    """A ledger with one order and an open conflict on T1."""
    ledger = Ledger(path)
    order = ManagedOrder("c1", "BTCUSD", OrderSide.BUY, OrderType.MARKET, D("1"), "open_long", status=OrderStatus.ACCEPTED, exchange_order_id="O1")
    ledger.upsert_order(order)
    if booked is not None:
        order.apply_fill(booked)
        assert ledger.record_fill(order, booked)
    ledger.record_fill_conflict("T1", {"source": "test", "delivered": {"price": "101"}, "previous": None, "differences": None})
    ledger.close()


def _durable(path: Path) -> dict:
    ledger = Ledger(path)  # reopened: only what is on disk
    try:
        assert not ledger.verify_chain()["problems"]
        fill = ledger.get_fill("T1")
        return {"fill": fill and fill.terms(), "open": "T1" in ledger.fill_conflicts(), "filled": ledger.load_orders()[0].filled_quantity}
    finally:
        ledger.close()


UNTOUCHED = {"fill": None, "open": True, "filled": D("0")}
RESOLVED = {"fill": VENUE_FILL.terms(), "open": False, "filled": D("1")}
WRITES = 4  # orders, fills, order_events, bindings


@pytest.mark.parametrize("nth", range(1, WRITES + 1))
async def test_an_error_at_any_write_leaves_the_conflict_open_and_nothing_booked(tmp_path, monkeypatch, nth):
    path = tmp_path / "l.db"
    _contested(path)
    ledger = Ledger(path)
    manager, told = _manager(ledger), []
    real, calls = Ledger._chain_row, []

    def chain_row(self, conn, table, *a, **kw):
        calls.append(table)
        if len(calls) == nth:
            raise OSError("injected")
        return real(self, conn, table, *a, **kw)

    monkeypatch.setattr(Ledger, "_chain_row", chain_row)
    monkeypatch.setattr(manager, "_notify_fill", lambda order, fill: told.append(fill.fill_id))
    why_not = await manager.resolve_fill_conflict(VENUE_FILL, {"evidence": "test"})
    assert why_not and "injected" in why_not
    assert "T1" in manager.conflicting_fills and manager.orders["c1"].filled_quantity == 0 and not manager.orders["c1"].fill_ids and not told
    monkeypatch.setattr(Ledger, "_chain_row", real)
    assert await manager.on_fill(VENUE_FILL) is False  # still contained: only a resolution books it
    # the same process may simply try again
    assert await manager.resolve_fill_conflict(VENUE_FILL, {"evidence": "test"}) is None
    assert told == ["T1"] and "T1" not in manager.conflicting_fills
    ledger.close()
    assert _durable(path) == RESOLVED


_KILLED = """
import asyncio, os, sys
from persistence.ledger import Ledger
from tests.unit.test_fill_conflict_resolution import VENUE_FILL, _manager
path, nth, after = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "after"
ledger = Ledger(path)
manager, real, calls = _manager(ledger), Ledger._chain_row, []
def chain_row(self, conn, table, *a, **kw):
    calls.append(table)
    if len(calls) == nth and not after:
        os._exit(9)
    out = real(self, conn, table, *a, **kw)
    if len(calls) == nth:
        os._exit(9)
    return out
Ledger._chain_row = chain_row
if nth == 0:
    manager._notify_fill = lambda *a: os._exit(9)  # committed, not yet announced
asyncio.run(manager.resolve_fill_conflict(VENUE_FILL, {"evidence": "test"}))
os._exit(0)
"""


@pytest.mark.parametrize("nth, when", [(n, w) for n in range(1, WRITES + 1) for w in ("before", "after")] + [(0, "after")])
async def test_a_killed_process_leaves_both_or_neither_and_a_restart_finishes(tmp_path, nth, when):
    path = tmp_path / "l.db"
    _contested(path)
    root = Path(__file__).resolve().parents[2]
    run = subprocess.run([sys.executable, "-c", _KILLED, str(path), str(nth), when], cwd=root, env={**os.environ, "PYTHONPATH": str(root)},
                         capture_output=True, text=True, timeout=60)
    assert run.returncode == 9, run.stderr  # really killed at that point
    assert _durable(path) == (RESOLVED if nth == 0 else UNTOUCHED)
    ledger = Ledger(path)
    manager = _manager(ledger)
    assert await manager.resolve_fill_conflict(VENUE_FILL, {"evidence": "test"}) == ("no open conflict for this fill" if nth == 0 else None)
    ledger.close()
    assert _durable(path) == RESOLVED


async def test_a_booked_copy_is_confirmed_only_on_exactly_the_venues_terms(tmp_path):
    same, other = tmp_path / "same.db", tmp_path / "other.db"
    _contested(same, booked=VENUE_FILL)
    ledger = Ledger(same)
    manager = _manager(ledger)
    assert await manager.resolve_fill_conflict(VENUE_FILL, {}) is None
    assert json.loads(ledger.binding("fill_conflict:T1"))["concluded"]["outcome"] == "booked copy confirmed by venue history"
    ledger.close()
    assert _durable(same) == RESOLVED

    _contested(other, booked=VENUE_FILL)
    ledger = Ledger(other)
    manager = _manager(ledger)
    differs = replace(VENUE_FILL, price=D("101"), cost=D("101"))
    assert "differs from the venue's settled record" in await manager.resolve_fill_conflict(differs, {})
    assert "T1" in manager.conflicting_fills
    with pytest.raises(LedgerIntegrityError, match="differs"):  # the ledger does not rely on its caller
        ledger.conclude_fill_conflict(differs, {})
    ledger.close()
    assert _durable(other) == {**RESOLVED, "open": True}


async def test_the_ledger_has_no_way_to_conclude_without_the_fill(tmp_path):
    path = tmp_path / "l.db"
    _contested(path)
    ledger = Ledger(path)
    with pytest.raises(LedgerIntegrityError, match="not booked"):
        ledger.conclude_fill_conflict(VENUE_FILL, {})
    order = ledger.load_orders()[0]
    order.apply_fill(replace(VENUE_FILL, fill_id="T2"))
    with pytest.raises(LedgerIntegrityError, match="no recorded conflict"):
        ledger.conclude_fill_conflict(replace(VENUE_FILL, fill_id="T2"), {}, order=order)
    assert ledger.get_fill("T2") is None  # rolled back with it
    ledger.close()
    assert _durable(path) == UNTOUCHED


async def test_a_ledger_listener_failing_after_the_commit_does_not_undo_it(tmp_path, monkeypatch):
    path = tmp_path / "l.db"
    _contested(path)
    ledger = Ledger(path)
    manager = _manager(ledger)
    failures = manager.integrity_failures

    def listener(kind, ref):
        raise RuntimeError("listener")

    monkeypatch.setattr(ledger, "_financial_listeners", [listener])
    assert await manager.resolve_fill_conflict(VENUE_FILL, {}) is None
    assert manager.orders["c1"].filled_quantity == 1 and "T1" not in manager.conflicting_fills
    assert manager.integrity_failures == failures + 1  # reported
    ledger.close()
    assert _durable(path) == RESOLVED


async def test_a_trade_that_does_not_fit_its_order_is_refused(tmp_path):
    path = tmp_path / "l.db"
    _contested(path)
    ledger = Ledger(path)
    manager = _manager(ledger)
    assert "does not fit" in await manager.resolve_fill_conflict(replace(VENUE_FILL, quantity=D("2"), cost=D("200")), {})
    assert "does not know" in await manager.resolve_fill_conflict(replace(VENUE_FILL, client_order_id="other"), {})
    ledger.close()
    assert _durable(path) == UNTOUCHED


# ------------------------------------------------------------------ R255-02
def _activity(**kw):
    return SimpleNamespace(**{"trades": (), "order_history": (), "open_orders": (), "movements": (), "complete": True, "as_of": T0, **kw})


def _trade(tid, cid=None, price="100"):
    return VenueTrade(tid, cid, "O9", "BTCUSD", OrderSide.BUY, D("1"), D(price), D("0"), "USD", "taker", T0, D(price))


def test_every_record_keeps_its_own_identity():
    activity = _activity(trades=(_trade("X"),), order_history=(LiveOrderResult(OrderStatus.CANCELED, "c9", exchange_order_id="X"),),
                         movements=(BalanceMovement("X", "USD", D("5"), "deposit", "R", T0),))
    foreign = kc._foreign_items(activity, set())
    assert set(foreign) == {"trade:X", "order:X", "movement:X"} and not kc.repeated_identities(activity)
    entries, refused = kc._attested_items(["X"], foreign)
    assert not entries and "ambiguous" in refused[0] and all(i in refused[0] for i in foreign)
    assert kc._attested_items(["order:X"], foreign) == ({"order:X": foreign["order:X"]}, [])
    assert kc._attested_items(["order:Y", "Y"], foreign) == ({}, ["order:Y", "Y"])


def test_a_ledger_entry_is_named_by_its_venue_id_alone_only_if_no_other_type_has_it():
    legs = tuple(BalanceMovement(f"L1:{leg}", "USD", D("5"), "deposit", "R", T0) for leg in ("amount", "fee"))
    foreign = kc._foreign_items(_activity(movements=legs), set())
    assert set(kc._attested_items(["L1"], foreign)[0]) == set(kc._attested_items(["movement:L1"], foreign)[0]) == {"movement:L1:amount", "movement:L1:fee"}
    assert set(kc._attested_items(["L1:fee"], foreign)[0]) == {"movement:L1:fee"}
    assert kc._attested_items(["L1"], {**foreign, "order:L1": "order"})[1]


@pytest.mark.parametrize("kind, records", [
    ("trades", (_trade("X"), _trade("X", price="101"))),
    ("trades", (_trade("X", "ours"), _trade("X"))),  # one of them the run's own
    ("order_history", (LiveOrderResult(OrderStatus.CANCELED, "a", exchange_order_id="X"), LiveOrderResult(OrderStatus.CANCELED, "b", exchange_order_id="X"))),
    ("movements", (BalanceMovement("X", "USD", D("5"), "deposit", "R", T0), BalanceMovement("X", "USD", D("-5"), "withdrawal", "R", T0))),
])
def test_two_records_under_one_identity_are_refused_even_when_attested(kind, records):
    activity = _activity(**{kind: records})
    client = SimpleNamespace(instruments=SimpleNamespace(pair=lambda s: SimpleNamespace(base="BTC", quote="USD")))
    attested = kc._foreign_items(activity, {"ours"})
    problems = kc._window_problems(client, activity, {}, {"ours"}, {}, attested)
    assert any("repeats identities" in p and ":X" in p for p in problems), problems


async def test_a_conflict_is_not_settled_by_one_of_two_venue_records():
    session = SimpleNamespace(orders=SimpleNamespace(conflicting_fills={"X": [{}]}), client=None)
    assert "more than one trade" in (await kc._conclude_fill_conflicts(session, _activity(trades=(_trade("X", "c"), _trade("X", "c", "101")))))["X"]


# ------------------------------------------------------------------ R255-01
@pytest.mark.parametrize("before, after, part", [
    (dict(), dict(trades=(_trade("X"),)), "trades"),
    (dict(trades=(_trade("X"),)), dict(trades=(_trade("X", price="101"),)), "trades"),
    (dict(trades=(_trade("X"),)), dict(trades=(_trade("X"), _trade("X"))), "trades"),
    (dict(), dict(order_history=(LiveOrderResult(OrderStatus.CANCELED, "a", exchange_order_id="X"),)), "orders"),
    (dict(), dict(open_orders=(LiveOrderResult(OrderStatus.ACCEPTED, "a", exchange_order_id="X"),)), "open orders"),
    (dict(), dict(movements=(BalanceMovement("X", "USD", D("5"), "deposit", "R", T0),)), "movements"),
    (dict(balances={"USD": AssetBalance("USD", D("10"), D("0"))}), dict(balances={"USD": AssetBalance("USD", D("5"), D("5"))}), "balances"),
])
async def test_any_difference_between_the_two_reads_is_reported(before, after, part):
    """Each kind of record on its own, including a hold that leaves the total unchanged."""
    before, after = dict(before), dict(after)
    first_balances, second_balances = before.pop("balances", {}), after.pop("balances", {})

    async def activity(start, end):
        return _activity(**after)

    async def balances():
        return second_balances

    client = SimpleNamespace(settings=SimpleNamespace(history_visibility_seconds=0), account_activity=activity, get_balance_detail=balances)
    (problem,) = await kc._changed_since(client, T0, _activity(**before), first_balances)
    assert f"reconciled - {part}:" in problem
    assert not await kc._changed_since(client, T0, _activity(**after), second_balances)  # unchanged: nothing reported


# ----------------------------------------- R256-02 in the conformance runner
@pytest.mark.parametrize("prices", [("100", "101"), ("101", "100"), ("100", "100")])
async def test_the_run_book_never_adopts_one_of_several_records(prices):
    """Identical copies too: per order they add up to the expected quantity once collapsed."""
    trades = tuple(_trade("X", "c", p) for p in prices)

    async def account_activity(start, end):
        return _activity(trades=trades)

    book, report = kc.RunBook("BTC", "USD", synced=False), kc.Report("BTCUSD", "SIMULATED", "", "", {})
    book.orders, book.expected = {"buy": "c"}, {"c": D("1")}
    assert not await kc._sync(SimpleNamespace(account_activity=account_activity), book, T0, report, timeout=0.5)
    assert not book.trades and any("each run trade once" in c["check"] and not c["ok"] for c in report.checks)


async def test_the_ledger_comparison_hands_over_every_copy_and_reports_the_repeat():
    offered = []

    async def book_venue_fills(fills, repeated):
        offered.append(([f.fill_id for f in fills], set(repeated)))
        return 0

    booked = fill_from_trade(_trade("X", "c"))
    order = SimpleNamespace(client_order_id="c", filled_quantity=D("1"))
    session = SimpleNamespace(orders=SimpleNamespace(book_venue_fills=book_venue_fills, orders={"c": order}),
                              ledger=SimpleNamespace(load_fills=lambda: [booked], load_orders=lambda: [order]))
    copies = (_trade("X", "c"), _trade("X", "c"))
    problems = await kc._ledger_problems(session, _activity(trades=copies), {"c"})
    assert offered == [(["X", "X"], {"X"})]
    assert problems == ["ledger: the venue's record repeats run trades ['X']"]  # all else agrees: the repeat alone refuses
    assert not await kc._ledger_problems(session, _activity(trades=copies[:1]), {"c"})
