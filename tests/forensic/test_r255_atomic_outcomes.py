"""R255-01..03 (auditor's consolidated audit of Rev.2.5.3-2.5.5), end to end
against the fake venue, the real order manager and the real SQLite ledger.

R255-01: activity and balances are separate reads; a run may complete only if
nothing changed between or after them, up to a confirmed cutoff.
R255-02: records of different kinds must never share an identity.
R255-03: a fill conflict is concluded only together with the booked fill.

Every scenario asserts that its injection happened. Evidence class: SIMULATED."""
from __future__ import annotations

import json
from decimal import Decimal as D

import pytest

import scripts.kraken_conformance as kc
from execution.exchange.kraken import KrakenSpotClient
from persistence.ledger import Ledger
from tests.forensic.test_auditor_rev252_probes import RUN_RESIDUAL, _export, venue  # noqa: F401  (fixture)
from tests.forensic.test_r254_reconciliation_at_completion import _run_with_open_residual
from tests.forensic.test_rev255_review_findings import LIVE, RECOVER
from tests.unit.test_kraken_conformance_harness import _args, _failed, _run, _run_phase


# ------------------------------------------------------------------ R255-01
def _foreign_order(venue):  # noqa: F811
    """Another actor's resting buy: locks 10 USD, changes no total."""
    return venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "limit", "price": "10000", "volume": "0.001", "timeinforce": "GTC",
                              "cl_ord_id": "00000000-0000-4000-8000-000000000003", "oflags": "fciq"})["txid"][0]


def _order_and_cancel(venue):  # noqa: F811
    txid = _foreign_order(venue)
    venue._p_CancelOrder({"txid": txid, "cl_ord_id": "00000000-0000-4000-8000-000000000003"})
    assert venue.orders[txid]["status"] == "canceled"
    return txid


def _round_trip(venue):  # noqa: F811
    """Two funding entries that cancel out: every balance is as before."""
    return venue.deposit("ZUSD", "50"), venue.deposit("ZUSD", "-50")


def _at_gate_read(monkeypatch, method: str, nth: int, effect):
    """Run ``effect`` right after the completion gate's nth call of a client read returned."""
    real, state = getattr(KrakenSpotClient, method), {"in_gate": False, "calls": 0, "done": []}
    real_gate = kc._completion_gate

    async def gate(*a, **kw):
        state["in_gate"] = True
        try:
            return await real_gate(*a, **kw)
        finally:
            state["in_gate"] = False

    async def read(self, *a, **kw):
        result = await real(self, *a, **kw)
        if state["in_gate"]:
            state["calls"] += 1
            if state["calls"] == nth and not state["done"]:
                state["done"].append(effect())
        return result

    monkeypatch.setattr(kc, "_completion_gate", gate)
    monkeypatch.setattr(KrakenSpotClient, method, read)
    return state["done"]


@pytest.mark.parametrize("effect", [_foreign_order, _order_and_cancel, _round_trip])
@pytest.mark.parametrize("after", ["account_activity", "get_balance_detail"])
async def test_activity_around_the_completion_snapshot_prevents_done(venue, monkeypatch, effect, after):  # noqa: F811
    """After the activity read (the auditor's case: capital locked, totals unchanged) or after the balance read."""
    done = _at_gate_read(monkeypatch, after, 1, lambda: effect(venue))
    report = await _run(_args(venue, *LIVE))
    assert len(done) == 1  # injected inside the gate
    state = _run_phase(venue)
    assert not report.ok and state["phase"] == "needs-recovery", state
    _export(venue, f"r255_01_{effect.__name__.strip('_')}_after_{after}")


async def test_capital_on_hold_with_no_open_order_prevents_done(venue, monkeypatch):  # noqa: F811
    """Stable across every read and invisible in totals: a hold the venue explains with no open order."""
    real, held = KrakenSpotClient.get_balance_detail, []
    in_gate = _at_gate_read(monkeypatch, "account_activity", 1, lambda: held.append(1))

    async def with_hold(self):
        balances = await real(self)
        if held:
            usd = balances["USD"]
            balances["USD"] = type(usd)("USD", usd.free - 10, usd.locked + 10)
        return balances

    monkeypatch.setattr(KrakenSpotClient, "get_balance_detail", with_hold)
    report = await _run(_args(venue, *LIVE))
    state = _run_phase(venue)
    assert in_gate and not report.ok and state["phase"] == "needs-recovery"
    assert any("capital held" in p for p in state["unresolved"]), state["unresolved"]


@pytest.mark.parametrize("failure", ["raises", "incomplete"])
async def test_an_unconfirmed_snapshot_prevents_done_and_recovery_completes(venue, monkeypatch, failure):  # noqa: F811
    """The second read fails: refused, not assumed unchanged. Once it succeeds, recovery completes the run."""
    from dataclasses import replace

    arm = _at_gate_read(monkeypatch, "account_activity", 1, lambda: "armed")
    counted, failed = KrakenSpotClient.account_activity, []

    async def second_read_fails(self, *a, **kw):
        if arm and not failed:
            failed.append(1)
            if failure == "raises":
                raise ConnectionError("injected")
            return replace(await counted(self, *a, **kw), complete=False, incomplete_reason="injected")
        return await counted(self, *a, **kw)

    monkeypatch.setattr(KrakenSpotClient, "account_activity", second_read_fails)
    report = await _run(_args(venue, *LIVE))
    state = _run_phase(venue)
    assert failed and not report.ok and state["phase"] == "needs-recovery"
    assert any("could not be confirmed" in p and "injected" in p for p in state["unresolved"]), state["unresolved"]
    again = await _run(_args(venue, *RECOVER))
    assert again.ok, _failed(again)


async def test_a_run_does_not_start_on_an_account_with_held_capital(venue, monkeypatch):  # noqa: F811
    real = KrakenSpotClient.get_balance_detail

    async def with_hold(self):
        balances = await real(self)
        usd = balances["USD"]
        balances["USD"] = type(usd)("USD", usd.free - 10, usd.locked + 10)
        return balances

    monkeypatch.setattr(KrakenSpotClient, "get_balance_detail", with_hold)
    report = await _run(_args(venue, *LIVE))
    assert any(f["check"].startswith("account quiet") for f in report.checks if not f["ok"]) and not venue.orders  # nothing was sent


async def test_a_run_does_not_start_if_the_start_balances_do_not_read_the_same_again(venue, monkeypatch):  # noqa: F811
    """No activity explains it, so no window could ever reconcile from these balances."""
    real, reads = KrakenSpotClient.get_balance_detail, []

    async def drifting(self):
        balances = await real(self)
        reads.append(1)
        usd = balances["USD"]
        balances["USD"] = type(usd)("USD", usd.free + len(reads), usd.locked)
        return balances

    monkeypatch.setattr(KrakenSpotClient, "get_balance_detail", drifting)
    report = await _run(_args(venue, *LIVE))
    assert any(f["check"].startswith("account quiet") for f in report.checks if not f["ok"]) and not venue.orders


# ------------------------------------------------------------------ R255-02
async def test_an_attestation_covers_only_the_account_it_was_given_for(venue, monkeypatch):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    lid = venue.deposit("ZUSD", "25")
    await _run(_args(venue, *RECOVER, "--attest-foreign", f"movement:{lid}", "--attest-reason", "top-up"))  # the residual keeps the run open
    state = _run_phase(venue)
    (recorded,) = state["foreign_attestations"]
    assert recorded["account"].startswith("kraken:") and list(recorded["entries"]) == [f"movement:{lid}:amount"]

    def as_account(account):
        recorded["account"] = account
        ledger = Ledger(venue.ledger_path)
        ledger.set_meta(kc.RUN_STATE_KEY, json.dumps(state))
        ledger.close()

    own = recorded["account"]
    as_account("kraken:another")
    refused = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))
    assert not refused.ok and any("not attested" in p and lid in p for p in _run_phase(venue)["unresolved"])
    as_account(own)
    accepted = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))  # control: the same attestation, for this account
    assert accepted.ok, _failed(accepted)


async def test_an_attestation_is_not_recorded_on_a_record_that_repeats_identities(venue, monkeypatch):  # noqa: F811
    from dataclasses import replace

    await _run_with_open_residual(venue, monkeypatch)
    lid = venue.deposit("ZUSD", "25")
    real = KrakenSpotClient.account_activity

    async def repeated(self, *a, **kw):
        activity = await real(self, *a, **kw)
        return replace(activity, movements=activity.movements + tuple(replace(m, amount=m.amount + 1) for m in activity.movements if m.movement_id.startswith(lid)))

    monkeypatch.setattr(KrakenSpotClient, "account_activity", repeated)
    report = await _run(_args(venue, *RECOVER, "--attest-foreign", lid, "--attest-reason", "top-up", "--attest-residual", "kept"))
    state = _run_phase(venue)
    assert not report.ok and not state.get("foreign_attestations")
    assert any("repeats identities" in p and lid in p for p in state["unresolved"]), state["unresolved"]


def _colliding_order_and_trade(venue):  # noqa: F811
    """A foreign trade whose id equals the id of a different, cancelled foreign order."""
    cancelled = _order_and_cancel(venue)
    oid = venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "market", "volume": "0.001",
                             "cl_ord_id": "00000000-0000-4000-8000-000000000004", "oflags": "fciq"})["txid"][0]
    (tid,) = [k for k, t in venue.trades.items() if t["ordertxid"] == oid]
    trade = venue.trades.pop(tid)
    venue.trades[cancelled] = trade
    for lid in trade["ledgers"]:
        venue.ledger[lid]["refid"] = cancelled
    return cancelled, oid, trade["ledgers"]


async def test_a_shared_identifier_never_hides_a_foreign_record(venue, monkeypatch):  # noqa: F811
    await _run_with_open_residual(venue, monkeypatch)
    same, order, ledgers = _colliding_order_and_trade(venue)
    attest = ("--attest-reason", "investigated", "--attest-residual", "kept")
    bare = await _run(_args(venue, *RECOVER, "--attest-foreign", ",".join([same, order, *ledgers]), *attest))
    assert not bare.ok and _run_phase(venue)["phase"] == "needs-recovery"  # one id, two records: which was investigated?
    one = await _run(_args(venue, *RECOVER, "--attest-foreign", ",".join([f"trade:{same}", order, *ledgers]), *attest))
    assert not one.ok
    assert any(f"order:{same}" in p for p in _run_phase(venue)["unresolved"]), _run_phase(venue)["unresolved"]  # the other one is still reported
    both = await _run(_args(venue, *RECOVER, "--attest-foreign", f"order:{same}", *attest))
    assert both.ok, _failed(both)
    assert _run_phase(venue)["phase"] == "recovered"


# ------------------------------------------------------------------ R255-03
def _break_booking(monkeypatch, then):
    """Every attempt to write a row of the fills table fails, inside its transaction; ``then`` runs with each failure."""
    real = Ledger._chain_row

    def chain_row(self, conn, table, *a, **kw):
        if table == "fills":
            then()
            raise OSError("injected: the fill cannot be written")
        return real(self, conn, table, *a, **kw)

    monkeypatch.setattr(Ledger, "_chain_row", chain_row)
    return lambda: monkeypatch.setattr(Ledger, "_chain_row", real)


async def test_a_conflict_is_never_concluded_without_its_fill(venue, monkeypatch):  # noqa: F811
    """The buy could not be booked and a defective copy of it arrived: contested, unbooked. Recovery
    has the settled venue record but the booking still fails; the process then restarts."""
    def bad(records):
        for _, t in records:
            if t["type"] == "buy":
                t["price"] = str(D(t["price"]) + 1)

    repair = _break_booking(monkeypatch, then=lambda: venue.corrupt.__setitem__("TradesHistory", bad))
    await _run(_args(venue, *LIVE))
    venue.corrupt.clear()
    monkeypatch.setattr(venue, "corrupt", type("Clean", (dict,), {"__setitem__": lambda self, k, v: None})())  # the venue answers correctly from here
    failed = await _run(_args(venue, *RECOVER))
    (tid,) = [k for k, t in venue.trades.items() if t["type"] == "buy"]
    ledger = Ledger(venue.ledger_path)  # reopened: only what is durable
    try:
        assert ledger.get_fill(tid) is None
        assert ledger.fill_conflicts(include_concluded=True)[tid]  # the scenario was reached
        assert tid in ledger.fill_conflicts()  # still open: nothing was booked
    finally:
        ledger.close()
    assert not failed.ok
    assert not [c for c in failed.checks if c["check"].startswith(f"recovery: fill conflict on {tid}") and c["ok"]]
    _export(venue, "r255_03_booking_fails")
    repair()
    resolved = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))
    assert resolved.ok, _failed(resolved)
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.get_fill(tid).quantity == RUN_RESIDUAL and not ledger.fill_conflicts()
        assert not ledger.verify_chain()["problems"]
    finally:
        ledger.close()


async def test_a_conclusion_left_without_its_fill_by_rev255_is_reopened_and_repaired(venue, monkeypatch):  # noqa: F811
    """A ledger already damaged by the defect: the conclusion was committed, then the process died."""
    repair = _break_booking(monkeypatch, then=lambda: None)
    await _run(_args(venue, *LIVE))
    repair()
    (tid,) = [k for k, t in venue.trades.items() if t["type"] == "buy"]
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.get_fill(tid) is None
        with ledger._unfenced_transaction() as conn:
            ledger._bind(conn, f"fill_conflict:{tid}", json.dumps({"fill_id": tid, "deliveries": [], "concluded": {"outcome": "rev 2.5.5"}}))
        assert tid in ledger.fill_conflicts()  # concluded on record, yet open
    finally:
        ledger.close()
    resolved = await _run(_args(venue, *RECOVER, "--attest-residual", "kept"))
    assert resolved.ok, _failed(resolved)
    ledger = Ledger(venue.ledger_path)
    try:
        record = json.loads(ledger.binding(f"fill_conflict:{tid}"))
        assert ledger.get_fill(tid) and record["concluded"]["evidence"] and record["earlier_conclusions"] == [{"outcome": "rev 2.5.5"}]
    finally:
        ledger.close()
