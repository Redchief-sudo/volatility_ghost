"""Rev.2.5.5 pre-delivery independent review (K255-a..f): the reviewer's
adverse scenarios as assertions. Evidence class: SIMULATED."""
from __future__ import annotations

from decimal import Decimal as D

import scripts.kraken_conformance as kc
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import _Reject
from tests.forensic.test_auditor_rev252_probes import RUN_RESIDUAL, venue  # noqa: F401  (fixture)
from tests.forensic.test_r254_reconciliation_at_completion import SELL, _run_with_open_residual
from tests.unit.test_kraken_conformance_harness import LIMITS, _args, _failed, _real_orders, _run, _run_phase
from tests.support.book_nothing import book_nothing

LIVE = ("--live", "--confirm-live", *LIMITS)
RECOVER = ("--recover", "--confirm-live")


def _after_reconciliation(monkeypatch, effect):
    """Run ``effect`` once the live run's own final reconciliation has passed, so only the gate can see it."""
    real, passed = kc._reconcile_run, []

    async def reconcile(*a, **kw):
        passed.append(await real(*a, **kw))
        effect()
        return passed[-1]

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    return passed


def _ledger_view(venue):  # noqa: F811
    ledger = Ledger(venue.ledger_path)
    try:
        return {o.intent.rsplit(":", 1)[-1]: o.status.value for o in ledger.load_orders()}, ledger.fill_conflicts()
    finally:
        ledger.close()


def _foreign_sell(venue, volume):  # noqa: F811
    """The operator's own market sell on the account; returns every venue id it produced."""
    oid = venue._p_AddOrder({"pair": "XBTUSD", "type": "sell", "ordertype": "market", "volume": volume,
                             "cl_ord_id": "00000000-0000-4000-8000-000000000002", "oflags": "fciq"})["txid"][0]
    (tid,) = [k for k, t in venue.trades.items() if t["ordertxid"] == oid]
    return [oid, tid, *venue.trades[tid]["ledgers"]]


# ------------------------------------------------------------------ K255-a
async def test_one_defective_trade_read_is_contained_then_concluded_on_the_settled_record(venue, monkeypatch):  # noqa: F811
    def bad(records):
        for _, t in records:
            if t["type"] == "buy":
                t["price"] = str(D(t["price"]) + 1)

    passed = _after_reconciliation(monkeypatch, lambda: venue.corrupt.__setitem__("TradesHistory", bad))
    live = await _run(_args(venue, *LIVE))
    assert passed == [True] and not live.ok and _run_phase(venue)["phase"] == "needs-recovery"
    assert _ledger_view(venue)[1]  # contained durably
    still_bad = await _run(_args(venue, *RECOVER))
    assert not still_bad.ok and _ledger_view(venue)[1]  # the record still contradicts the booked fill: nothing is concluded
    venue.corrupt.clear()
    recovered = await _run(_args(venue, *RECOVER))
    assert recovered.ok, _failed(recovered)
    assert _run_phase(venue)["phase"] == "recovered" and not _ledger_view(venue)[1]


# ------------------------------------------------------------------ K255-b
async def test_a_run_is_not_done_while_the_ledger_has_an_order_unresolved(venue, monkeypatch):  # noqa: F811
    """The last IOC's submit answer is ambiguous and the order-history read behind every
    lookup of it fails: the venue says terminal, the ledger still says UNKNOWN."""
    from execution.order_manager import OrderManager

    real_record, real_add, sent = OrderManager._venue_record, venue._p_AddOrder, []

    async def unavailable(self, order):
        return None, "venue order history unavailable (injected)"

    def add(p):
        result = real_add(p)
        if p.get("validate") != "true":
            sent.append(1)
            if len(sent) == 4:
                venue.fail_after_processing = 1
        return result

    monkeypatch.setattr(OrderManager, "_venue_record", unavailable)
    venue._p_AddOrder = add
    live = await _run(_args(venue, *LIVE))
    assert _ledger_view(venue)[0]["ioc"] == "unknown"  # the injected state was reached
    state = _run_phase(venue)
    assert not live.ok and state["phase"] == "needs-recovery"
    assert any(p.startswith("ioc: ledger status ['unknown']") for p in state["unresolved"]), state["unresolved"]
    monkeypatch.setattr(OrderManager, "_venue_record", real_record)
    recovered = await _run(_args(venue, *RECOVER, *SELL))
    assert recovered.ok, _failed(recovered)
    assert _ledger_view(venue)[0]["ioc"] != "unknown" and _run_phase(venue)["phase"] == "recovered"


async def test_an_order_reported_rejected_but_filled_never_completes(venue):  # noqa: F811
    real_add, done = venue._p_AddOrder, []

    def add(p):
        result = real_add(p)
        if p.get("validate") != "true" and not done:
            done.append(1)
            raise _Reject("EOrder:Insufficient funds")  # and yet it executed
        return result

    venue._p_AddOrder = add
    await _run(_args(venue, *LIVE))
    recovered = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))
    assert not recovered.ok and any(p.startswith("buy: ledger status ['rejected'] != venue record") for p in _run_phase(venue)["unresolved"])


# ------------------------------------------------------------------ K255-c
async def test_offsetting_ledger_errors_between_trades_prevent_done(venue, monkeypatch):  # noqa: F811
    def shift():
        for t in venue.trades.values():
            entry = venue.ledger[t["ledgers"][1]]
            entry["amount"] = str(D(entry["amount"]) + (D("-0.01") if t["type"] == "buy" else D("0.01")))

    passed = _after_reconciliation(monkeypatch, shift)
    live = await _run(_args(venue, *LIVE))
    problems = _run_phase(venue)["unresolved"]
    assert passed == [True] and not live.ok and _run_phase(venue)["phase"] == "needs-recovery"
    assert len([p for p in problems if "!= its ledger entries" in p]) == 2 and not [p for p in problems if "not conserved" in p]


async def test_a_deposit_carrying_our_trade_reference_is_still_foreign(venue, monkeypatch):  # noqa: F811
    def disguise():
        tid = next(iter(venue.trades))
        for amount in ("500", "-500"):  # nets to zero
            venue.ledger[venue.deposit("ZUSD", amount)]["refid"] = tid

    passed = _after_reconciliation(monkeypatch, disguise)
    live = await _run(_args(venue, *LIVE))
    assert passed == [True] and not live.ok
    assert any(p.startswith("run window: foreign activity not attested") for p in _run_phase(venue)["unresolved"])


# ------------------------------------------------------------------ K255-d
async def test_an_attestation_covers_the_terms_it_was_given_for(venue, monkeypatch):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    lid = venue.deposit("ZUSD", "25")
    await _run(_args(venue, *RECOVER, "--attest-foreign", lid, "--attest-reason", "25 top-up"))
    (attestation,) = _run_phase(venue)["foreign_attestations"]
    assert len(attestation["entries"]) == 1 and "deposit 25" in next(iter(attestation["entries"].values()))
    venue.ledger[lid]["amount"] = "-900"
    venue.balances["ZUSD"] -= D("925")
    amended = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))
    assert not amended.ok and any("foreign activity not attested" in p for p in _run_phase(venue)["unresolved"])


async def test_an_id_that_is_not_in_the_window_cannot_be_attested(venue, monkeypatch):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    lid = venue.deposit("ZUSD", "25")
    report = await _run(_args(venue, *RECOVER, "--attest-foreign", f"{lid},L99999-NOPE", "--attest-reason", "x"))
    assert any(c["check"].startswith("recovery: every attested id") and not c["ok"] and c["unknown"] == ["L99999-NOPE"] for c in report.checks)
    assert "foreign_attestations" not in _run_phase(venue)  # all or nothing


# ------------------------------------------------------------------ K255-e
async def test_a_movement_while_the_start_balances_are_read_refuses_the_run_before_any_order(venue, monkeypatch):  # noqa: F811
    real = kc.live

    async def live(*a, **kw):
        venue.deposit("ZUSD", "25")
        return await real(*a, **kw)

    monkeypatch.setattr(kc, "live", live)
    report = await _run(_args(venue, *LIVE))
    assert any(c["check"].startswith("account quiet while the start balances were read") and not c["ok"] for c in report.checks)
    assert not report.ok and not _real_orders(venue)
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.get_meta(kc.RUN_STATE_KEY) is None  # no run was opened: nothing to recover
    finally:
        ledger.close()


# ------------------------------------------------------------------ K255-f
async def test_a_residual_sold_by_hand_is_not_sold_again_from_other_holdings(venue, monkeypatch):  # noqa: F811
    venue.balances["XXBT"] = D("1")
    await _run_with_open_residual(venue, monkeypatch)
    ids = _foreign_sell(venue, str(RUN_RESIDUAL))
    attest = ("--attest-foreign", ",".join(ids), "--attest-reason", "sold by hand")
    refused = await _run(_args(venue, *RECOVER, *SELL, *attest))
    assert not refused.ok and any(c["check"].startswith("recovery: --sell-residual only while") and not c["ok"] for c in refused.checks)
    assert venue.balances["XXBT"] == D("1")  # nothing more was sold
    resolved = await _run(_args(venue, *RECOVER, "--attest-residual", "already sold by hand"))
    assert resolved.ok, _failed(resolved)
    assert venue.balances["XXBT"] == D("1") and _run_phase(venue)["phase"] == "recovered"


async def test_a_fill_conflict_is_concluded_only_on_a_settled_agreeing_record():
    """Each condition of the rule on its own; the first failing one leaves the conflict contained."""
    from types import SimpleNamespace

    from core.constants import OrderSide
    from execution.disposition import fill_from_trade
    from execution.exchange.base import BalanceMovement, VenueTrade

    at = kc._utcnow()
    trade = VenueTrade("T1", "c-1", "O1", "BTCUSD", OrderSide.BUY, D("1"), D("100"), D("0.4"), "USD", "taker", at, cost=D("100"))

    def legs(quote="-100", *extra):
        return [BalanceMovement("L1", "BTC", D("1"), "trade", "T1", at), BalanceMovement("L2", "USD", D(quote), "trade", "T1", at),
                BalanceMovement("L3", "USD", D("-0.4"), "fee", "T1", at), *extra]

    async def conclude(*, trades=(trade,), movements=None, complete=True, refusal=None):
        resolved = []

        async def resolve(fill, evidence):  # the atomic half: tests/unit/test_fill_conflict_resolution.py
            resolved.append((fill.fill_id, fill.terms() == fill_from_trade(trade).terms()))
            return refusal

        session = SimpleNamespace(
            orders=SimpleNamespace(conflicting_fills={"T1": [{}]}, resolve_fill_conflict=resolve),
            client=SimpleNamespace(instruments=SimpleNamespace(pair=lambda s: SimpleNamespace(base="BTC", quote="USD"))))
        activity = SimpleNamespace(trades=trades, movements=legs() if movements is None else movements, complete=complete, as_of=at)
        return (await kc._conclude_fill_conflicts(session, activity))["T1"], resolved

    assert await conclude() == (None, [("T1", True)])
    assert await conclude(refusal="not booked") == ("not booked", [("T1", True)])  # reported, never swallowed
    adjustment = BalanceMovement("L4", "USD", D("0.1"), "adjustment", "T1", at)
    for case, needle in (
        (dict(complete=False), "not complete"),
        (dict(trades=()), "no attributable trade"),
        (dict(movements=legs("-100", adjustment)), "adjusted this trade later"),
        (dict(movements=legs("-99")), "!= its ledger entries"),
    ):
        why_not, resolved = await conclude(**case)
        assert why_not and needle in why_not and not resolved, (case, why_not)


async def test_the_gate_refuses_an_order_the_ledger_has_not_concluded_even_if_every_record_agrees(monkeypatch):
    from types import SimpleNamespace

    from core.constants import OrderStatus
    from execution.exchange.base import LiveOrderResult

    order = SimpleNamespace(client_order_id="c-1", status=OrderStatus.ACCEPTED, filled_quantity=D("0"), exchange_order_id="O1")

    async def activity(start, end):
        return SimpleNamespace(trades=(), order_history=(order,), open_orders=(), movements=(), complete=True, order_history_complete=True, incomplete_reason=None)

    async def balances():
        return {}

    async def terminal(session, symbol, cid):
        return LiveOrderResult(OrderStatus.CANCELED, cid)

    monkeypatch.setattr(kc, "_venue_state", terminal)
    session = SimpleNamespace(
        ledger=SimpleNamespace(open_dispatches=lambda: [], dispatch_send_authorized=lambda c, a: True, load_fills=lambda: [], load_orders=lambda: [order]),
        orders=SimpleNamespace(orders={"c-1": order}, is_consistent=True, record_identity_evidence=lambda *a: True, book_venue_fills=book_nothing),
        client=SimpleNamespace(instruments=SimpleNamespace(pair=lambda s: SimpleNamespace(lot_decimals=8, ordermin=D("0.00005"), base="BTC")),
                               account_activity=activity, get_balance_detail=balances))
    gate = await kc._completion_gate(session, "BTCUSD", {"rest": "c-1"}, kc._utcnow(), start_totals={})
    assert gate.problems == ["rest: ledger status ['accepted'] != venue record ['accepted']"]
