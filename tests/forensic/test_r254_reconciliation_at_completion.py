"""R254-01 / R254-02 (auditor's comparative audit of Rev.2.5.4), behaviorally.

R254-01: a reconciliation that passed earlier must not vouch for financial
movements that happen afterwards - here, during --sell-residual, or between
two --recover invocations.
R254-02: the ledger's own booked fills must agree with the venue's trade
record before a run may complete, whatever the venue's records say of each
other.

Every scenario asserts its injection really happened, so a scenario that did
not run cannot pass. Evidence class: SIMULATED."""
from __future__ import annotations

from dataclasses import replace
from decimal import Decimal as D

import pytest

import execution.order_manager as om
import scripts.kraken_conformance as kc
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import FakeKraken
from tests.forensic.test_auditor_rev252_probes import RUN_RESIDUAL, _export, venue  # noqa: F401  (fixture)
from tests.unit.test_kraken_conformance_harness import LIMITS, _args, _failed, _real_orders, _run, _run_phase

SELL = ("--sell-residual", "--max-order-notional", "50", "--max-slippage", "0.01")


async def _run_with_open_residual(venue, monkeypatch):  # noqa: F811
    """A live run whose cleanup never ran, then one plain --recover: the window
    reconciliation has PASSED and only the residual inventory is outstanding."""
    async def no_cleanup(*a, **kw):
        return None

    real = kc._cleanup
    monkeypatch.setattr(kc, "_cleanup", no_cleanup)
    await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    monkeypatch.setattr(kc, "_cleanup", real)
    await _run(_args(venue, "--recover", "--confirm-live"))
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and state["reconciliation"] == "passed"
    assert all(p.startswith("residual run inventory") for p in state["unresolved"]), state["unresolved"]


def _during_recovery_sell(venue: FakeKraken, effect):  # noqa: F811
    """Run ``effect`` once, right after the venue accepted the recovery sell."""
    real_add, happened = venue._p_AddOrder, []

    def add(p):
        result = real_add(p)
        if p.get("validate") != "true" and p.get("type") == "sell" and not happened:
            happened.append(effect())
        return result

    venue._p_AddOrder = add
    return happened


# ------------------------------------------------------------------ R254-01
def _deposit(venue):  # noqa: F811
    return venue.deposit("ZUSD", "25")


def _withdrawal(venue):  # noqa: F811
    return venue.deposit("ZUSD", "-7")


def _unexplained_balance_change(venue):  # noqa: F811
    venue.balances["ZUSD"] -= D("3")  # no ledger entry at all
    return "balance only"


@pytest.mark.parametrize("effect", [_deposit, _withdrawal, _unexplained_balance_change])
async def test_a_movement_during_residual_liquidation_prevents_completion(venue, monkeypatch, effect):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    happened = _during_recovery_sell(venue, lambda: effect(venue))
    report = await _run(_args(venue, "--recover", "--confirm-live", *SELL))
    assert len(happened) == 1  # the movement was injected, during the sell
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and not report.ok, state
    assert any("run window" in p for p in state["unresolved"]), state["unresolved"]
    _export(venue, f"r254_01_{effect.__name__.strip('_')}")


# ------------------------------------------------------------------ R254-02
def _other_price(fill):
    return replace(fill, price=fill.price + 1, cost=None)


def _other_fee(fill):
    return replace(fill, fee=fill.fee + D("0.01"))


def _other_id(fill):
    return replace(fill, fill_id="T-LOCAL-ONLY")


@pytest.mark.parametrize("alter", [_other_price, _other_fee, _other_id])
async def test_a_local_fill_that_differs_from_the_venue_record_prevents_completion(venue, monkeypatch, alter):  # noqa: F811
    """The venue's order and trade records agree with each other; the ledger booked something else."""
    real, altered = om.fill_from_trade, []

    def booked(trade):
        fill = real(trade)
        if trade.side.value == "buy" and (not altered or altered[0] == trade.trade_id):
            altered[:] = [trade.trade_id]
            return alter(fill)
        return fill

    monkeypatch.setattr(om, "fill_from_trade", booked)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert len(altered) == 1  # the discrepancy was injected
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and not report.ok, state
    assert any("ledger" in p for p in state["unresolved"]), state["unresolved"]
    _export(venue, f"r254_02_{alter.__name__.strip('_')}")


async def test_a_movement_between_two_recoveries_is_not_covered_by_the_earlier_pass(venue, monkeypatch):  # noqa: F811
    """The earlier recovery passed; the deposit lands before the next one, which attests the residual."""
    await _run_with_open_residual(venue, monkeypatch)
    lid = _deposit(venue)
    report = await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "kept"))
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and state["reconciliation"] == "failed" and not report.ok
    # resolvable: the operator attests that exact entry; conservation is then exact again
    done = await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "kept", "--attest-foreign", lid, "--attest-reason", "top-up"))
    assert done.ok, _failed(done)
    assert _run_phase(venue)["phase"] == "recovered"


async def test_attesting_the_deposit_made_during_liquidation_completes_but_an_unexplained_change_cannot_be_attested(venue, monkeypatch):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    happened = _during_recovery_sell(venue, lambda: _deposit(venue))
    await _run(_args(venue, "--recover", "--confirm-live", *SELL))
    venue.balances["ZUSD"] += D("1")  # and, on top, a change the venue's ledger does not explain
    attest = ("--attest-foreign", happened[0], "--attest-reason", "top-up")
    refused = await _run(_args(venue, "--recover", "--confirm-live", *attest))
    assert not refused.ok and any("USD not conserved" in p for p in _run_phase(venue)["unresolved"])
    venue.balances["ZUSD"] -= D("1")
    done = await _run(_args(venue, "--recover", "--confirm-live"))  # the attestation is on record; conservation is exact
    assert done.ok, _failed(done)
    assert _run_phase(venue)["phase"] == "recovered"


async def test_liquidation_without_any_other_movement_completes(venue, monkeypatch):  # noqa: F811
    """Positive control for every scenario above."""
    await _run_with_open_residual(venue, monkeypatch)
    before = len(_real_orders(venue))
    report = await _run(_args(venue, "--recover", "--confirm-live", *SELL))
    assert report.ok, _failed(report)
    assert len(_real_orders(venue)) == before + 1
    state = _run_phase(venue)
    assert state["phase"] == "recovered" and state["reconciliation"] == "passed" and D(state["residual_inventory"]["quantity"]) < RUN_RESIDUAL


async def test_a_movement_after_the_live_reconciliation_prevents_done(venue, monkeypatch):  # noqa: F811
    """The same reuse in a live run: its final reconciliation passes, then a deposit lands before completion is judged."""
    real, passed = kc._reconcile_run, []

    async def reconcile(*a, **kw):
        passed.append(await real(*a, **kw))
        _deposit(venue)
        return passed[-1]

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert passed == [True]
    assert not report.ok and _run_phase(venue)["phase"] == "needs-recovery"


async def test_a_foreign_order_left_open_cannot_be_attested_away(venue, monkeypatch):  # noqa: F811
    """It could still execute after the verdict."""
    await _run_with_open_residual(venue, monkeypatch)
    foreign = venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "limit", "price": "1000", "volume": "0.001", "timeinforce": "GTC",
                                 "cl_ord_id": "00000000-0000-4000-8000-000000000001", "oflags": "fciq"})["txid"][0]
    report = await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "kept", "--attest-foreign", foreign, "--attest-reason", "mine"))
    assert not report.ok
    assert any(p.startswith("run window: foreign order open") for p in _run_phase(venue)["unresolved"]), _run_phase(venue)["unresolved"]


# ---------------------------------------------- R254-02 at the completion gate itself
def _amend(venue):  # noqa: F811
    """The venue's trade record of the run's buy changes (consistently: price and cost) after the ledger booked it."""
    (trade,) = [t for t in venue.trades.values() if t["type"] == "buy"]
    trade["price"] = str(D(trade["price"]) + 100)
    trade["cost"] = str((D(trade["price"]) * D(trade["vol"])).quantize(D(trade["cost"])))


async def test_a_discrepancy_arising_after_every_in_run_check_prevents_done(venue, monkeypatch):  # noqa: F811
    """Injected after the final reconciliation passed, so only the gate can see it."""
    real, passed = kc._reconcile_run, []

    async def reconcile(*a, **kw):
        passed.append(await real(*a, **kw))
        _amend(venue)
        return passed[-1]

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert passed == [True] and not report.ok
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery"
    assert any(p.startswith("ledger: fill ") and "'price'" in p for p in state["unresolved"]), state["unresolved"]
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.fill_conflicts()  # durable, not only a report line
    finally:
        ledger.close()


async def _ledger_problems_for(*, venue_trades, fills, memory, persisted):
    from types import SimpleNamespace

    from core.constants import OrderSide
    from execution.exchange.base import VenueTrade
    from execution.order_state import Fill

    at = kc._utcnow()
    trade = lambda tid, qty: VenueTrade(tid, "c-1", "O1", "BTCUSD", OrderSide.BUY, D(qty), D("100"), D("0.1"), "USD", "taker", at)  # noqa: E731
    fill = lambda tid, qty: Fill(tid, "c-1", "BTCUSD", OrderSide.BUY, D(qty), D("100"), D("0.1"), "USD", "taker", at)  # noqa: E731
    order = lambda qty: SimpleNamespace(client_order_id="c-1", filled_quantity=D(qty))  # noqa: E731

    async def book_venue_fills(fills, repeated):
        return 0

    session = SimpleNamespace(orders=SimpleNamespace(book_venue_fills=book_venue_fills, orders={"c-1": order(memory)} if memory else {}),
                              ledger=SimpleNamespace(load_fills=lambda: [fill(*f) for f in fills], load_orders=lambda: [order(persisted)] if persisted else []))
    return await kc._ledger_problems(session, SimpleNamespace(trades=[trade(*t) for t in venue_trades]), {"c-1"})


@pytest.mark.parametrize("case,needle", [
    (dict(venue_trades=[("T1", "1")], fills=[("T1", "1")], memory="1", persisted="1"), None),
    (dict(venue_trades=[("T1", "1")], fills=[], memory="1", persisted="1"), "venue trade T1 (c-1) is not booked"),
    (dict(venue_trades=[], fills=[("T1", "1")], memory="0", persisted="0"), "booked fill T1 (c-1) is not in the venue's trade record"),
    (dict(venue_trades=[("T1", "1")], fills=[("T1", "2")], memory="1", persisted="1"), "'quantity': ('2', '1')"),
    (dict(venue_trades=[("T1", "1")], fills=[("T1", "1")], memory="2", persisted="1"), "filled 2 in memory != venue trade record 1"),
    (dict(venue_trades=[("T1", "1")], fills=[("T1", "1")], memory="1", persisted="2"), "filled 2 persisted != venue trade record 1"),
    (dict(venue_trades=[("T1", "1")], fills=[("T1", "1")], memory=None, persisted="1"), "run order c-1 missing in memory"),
])
async def test_each_ledger_comparison_stands_on_its_own(case, needle):
    problems = await _ledger_problems_for(**case)
    if needle is None:
        assert problems == []
    else:
        assert len(problems) == 1 and needle in problems[0], problems


async def test_a_clean_run_agrees_with_the_venue_trade_by_trade(venue):  # noqa: F811
    """Positive control: done, and the ledger holds exactly the venue's trades."""
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert report.ok, _failed(report)
    ledger = Ledger(venue.ledger_path)
    try:
        assert {f.fill_id for f in ledger.load_fills()} == set(venue.trades) and len(venue.trades) >= 2
    finally:
        ledger.close()


async def test_a_ledger_discrepancy_stops_the_run_before_the_next_risk_order(venue, monkeypatch):  # noqa: F811
    real, altered = om.fill_from_trade, []

    def booked(trade):
        altered.append(trade.trade_id)
        return _other_fee(real(trade)) if trade.side.value == "buy" else real(trade)

    monkeypatch.setattr(om, "fill_from_trade", booked)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert altered
    assert [(p["type"], p["ordertype"]) for p in _real_orders(venue)] == [("buy", "limit")] or \
           [p["type"] for p in _real_orders(venue)] == ["buy"]  # nothing after the buy: no stop, no resting order, no cleanup sell
    assert any(c["check"].startswith("ledger fills equal the venue's trade record") and not c["ok"] for c in report.checks)


async def test_a_sent_order_absent_from_the_venues_history_prevents_done(venue, monkeypatch):  # noqa: F811
    """Terminal on a point lookup, but missing from the complete order history: the records disagree."""
    from execution.exchange.kraken import KrakenSpotClient

    real_reconcile, real_activity, hidden = kc._reconcile_run, KrakenSpotClient.account_activity, []

    async def without_the_stop(self, start, end):
        activity = await real_activity(self, start, end)
        kept = tuple(o for o in activity.order_history if getattr(o.order_type, "value", o.order_type) != "stop_limit")
        hidden.append(len(activity.order_history) - len(kept))
        return replace(activity, order_history=kept)

    async def reconcile(*a, **kw):
        ok = await real_reconcile(*a, **kw)
        monkeypatch.setattr(KrakenSpotClient, "account_activity", without_the_stop)
        return ok

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert 1 in hidden and not report.ok
    assert _run_phase(venue)["unresolved"] == ["stop: no order record in the venue's history"]
