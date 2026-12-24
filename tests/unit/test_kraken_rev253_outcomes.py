"""Rev.2.5.3: the Rev.2.5.2 forensic audit's findings K252-EXT-01..08 as
permanent adversarial regressions - execution outcomes, inventory obligations,
contradictory evidence, run completion, fee-inclusive capital, takeover
reconciliation and account-ownership deployment rules.

Evidence class: SIMULATED (loopback fake venue, temporary ledgers)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from pathlib import Path

import aiohttp
import pytest

import scripts.kraken_conformance as kc
from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.account_lock import (
    PRODUCTION_LOCK_DIR,
    AccountLocked,
    bind_ledger_to_account,
    lock_directory,
)
from execution.exchange.base import LiveOrderResult
from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
from execution.intent import Reservation
from execution.order_manager import OrderManager
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import API_KEY, SECRET, SIM_RATE, FakeKraken
from tests.fixtures.fencing import owned
from tests.unit.test_kraken_conformance_harness import LIMITS, _args, _failed, _real_orders, _run, _run_phase
from tests.support.book_nothing import book_nothing

GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)
FEE = D("0.004")
now = lambda: datetime.now(timezone.utc)  # noqa: E731


@pytest.fixture
async def venue(monkeypatch, tmp_path):
    fake = FakeKraken()
    fake.ledger_path = tmp_path / "kraken_account.db"  # type: ignore[attr-defined]
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    monkeypatch.setenv("KRAKEN_SIM_API_KEY", API_KEY)
    monkeypatch.setenv("KRAKEN_SIM_API_SECRET", SECRET)
    yield fake
    await fake.stop()


def _cleanup_sells(venue):
    return [p for p in _real_orders(venue) if p["type"] == "sell" and p.get("timeinforce") == "IOC"]


# ------------------------------------------------------------- K252-EXT-01
async def test_no_second_cleanup_sell_while_the_first_is_unresolved(venue, monkeypatch):
    """The auditor's repro: the first cleanup IOC sell stays open (the venue neither fills,
    expires nor cancels it). Its inventory stays promised: no second sell is ever sent,
    and the run is left needs-recovery."""
    real_match, real_cancel = venue._match, venue._p_CancelOrder
    stuck: set[str] = set()

    def match(txid, *, taker):
        o = venue.orders[txid]
        if o["descr"]["type"] == "sell" and o["_tif"] == "IOC":
            stuck.add(txid)
            return  # neither filled nor closed
        return real_match(txid, taker=taker)

    def cancel(p):
        if any(venue.orders[t]["cl_ord_id"] == p.get("cl_ord_id") for t in stuck):
            return {"count": 0, "pending": True}  # acknowledged, never effective
        return real_cancel(p)

    monkeypatch.setattr(venue, "_match", match)
    monkeypatch.setattr(venue, "_p_CancelOrder", cancel)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert len(_cleanup_sells(venue)) == 1, _cleanup_sells(venue)
    assert any(c["check"].startswith("cleanup IOC sell 1 confirmed terminal before any further sell") and not c["ok"] for c in report.checks)
    assert not report.ok and _run_phase(venue)["phase"] == "needs-recovery"


# ------------------------------------------------------------- K252-EXT-03
async def test_a_contradictory_exchange_identity_is_contained_and_blocks_completion(venue, monkeypatch):
    """The auditor's repro: a point lookup names a different Kraken txid for the cancelled stop.
    The identity is not replaced, the contradiction is durable, nothing further is admitted,
    and the run cannot complete."""
    real_get = KrakenSpotClient.get_order
    seen = {"stop_cancelled": False}

    async def get_order(self, symbol, cid):
        result = await real_get(self, symbol, cid)
        if getattr(result.order_type, "value", result.order_type) == "stop_limit" and result.status is OrderStatus.CANCELED:
            seen["stop_cancelled"] = True
            from dataclasses import replace

            return replace(result, exchange_order_id="OFORGED-IDENTITY-0001")
        return result

    monkeypatch.setattr(KrakenSpotClient, "get_order", get_order)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert seen["stop_cancelled"]
    assert not report.ok
    assert not [p for p in _real_orders(venue) if p["type"] == "buy" and p["ordertype"] == "limit" and p.get("timeinforce") == "GTC"]  # no resting order after it
    ledger = Ledger(venue.ledger_path)
    try:
        conflicts = ledger.identity_conflicts()
        assert len(conflicts) == 1 and next(iter(conflicts.values()))[0]["contradicting"] == "OFORGED-IDENTITY-0001"
        stop = next(o for o in ledger.load_orders() if o.order_type is OrderType.STOP_LIMIT)
        assert stop.exchange_order_id != "OFORGED-IDENTITY-0001"  # the established identity stands
        assert json.loads(ledger.get_meta(kc.RUN_STATE_KEY))["phase"] == "needs-recovery"
    finally:
        ledger.close()


async def test_an_established_identity_is_immutable_and_its_contradiction_survives_restart(venue, tmp_path):
    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        manager = OrderManager(client, ledger, fence=owned(ledger, client, now), clock=now, fee_asset_resolver=lambda s, side: "USD")
        halts: list[str] = []
        manager.add_integrity_listener(lambda kind, detail: halts.append(kind))
        order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                     limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
        established = manager.orders[order.client_order_id].exchange_order_id
        assert established
        await manager.apply_venue_state(LiveOrderResult(OrderStatus.CANCELED, order.client_order_id, exchange_order_id="OTHER-TXID"))
        assert manager.orders[order.client_order_id].exchange_order_id == established
        assert manager.orders[order.client_order_id].status is OrderStatus.ACCEPTED  # the contradicting status is not applied either
        assert halts == ["exchange_order_identity_contradiction"] and not manager.is_consistent
        client.release_account()
        restarted = OrderManager(client, ledger, fence=manager.fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
        restarted.restore()
        assert not restarted.is_consistent and order.client_order_id in restarted.identity_conflicts
        client.release_account()
        ledger.close()


# ------------------------------------------------------------- K252-EXT-04
async def test_a_failed_final_reconciliation_never_completes_the_run(venue, monkeypatch):
    """The auditor's repro: account history incomplete during final reconciliation, no
    manual-action observation - the run used to be persisted 'done'."""
    real_reconcile = kc._reconcile_run
    real_activity = KrakenSpotClient.account_activity
    phase = {"final": False}

    async def reconcile(*a, **kw):
        phase["final"] = True
        return await real_reconcile(*a, **kw)

    async def activity(self, start, end):
        result = await real_activity(self, start, end)
        if phase["final"]:
            from dataclasses import replace

            return replace(result, complete=False, incomplete_reason="probe: history unavailable at reconciliation")
        return result

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    monkeypatch.setattr(KrakenSpotClient, "account_activity", activity)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not report.ok
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery"
    assert any("final reconciliation failed" in p for p in state["unresolved"]) and any("probe" in p for p in state["unresolved"])
    follow = await _run(_args(venue, "--recover", "--confirm-live"))  # not refused: the run is unfinished
    assert not any(c["check"].startswith("recovery: an unfinished conformance run") for c in follow.checks)


async def test_a_clean_run_is_completed_by_the_gate(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert report.ok, _failed(report)
    assert any(c["check"].startswith("run completion gate") and c["ok"] for c in report.checks)
    assert _run_phase(venue)["phase"] == "done"


async def test_an_operator_may_attest_keeping_the_exact_residual(venue, monkeypatch):
    """Residual inventory resolved by an explicit, recorded decision - not by a report line."""
    async def no_cleanup(*a, **kw):
        return None

    monkeypatch.setattr(kc, "_cleanup", no_cleanup)  # leaves the bought BTC with the run
    await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert _run_phase(venue)["residual_inventory"]["status"] == "open"
    attested = await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "kept as treasury inventory"))
    state = _run_phase(venue)
    assert attested.ok, _failed(attested)
    assert state["phase"] == "recovered" and state["residual_inventory"]["status"] == "attested"
    assert state["residual_attestation"]["reason"] == "kept as treasury inventory" and D(state["residual_attestation"]["quantity"]) > 0


def test_residual_resolution_flags_are_policed():
    base = ["--recover", "--confirm-live", "--ledger", "/tmp/x.db", "--account", "a"]
    assert kc.parse_args([*base, "--sell-residual"]).refused  # needs caps
    assert kc.parse_args([*base, "--sell-residual", "--attest-residual", "x", "--max-order-notional", "5", "--max-slippage", "0.01"]).refused
    assert kc.parse_args([*base, "--attest-residual", " "]).refused
    assert kc.parse_args([*base, "--sell-residual", "--max-order-notional", "5", "--max-slippage", "0.01"]).refused is None


# ------------------------------------------------------------- K252-EXT-05
def _book_with(cost, cid="c-buy"):
    book = kc.RunBook("BTC", "USD")
    book.orders["buy"] = cid

    class T:
        client_order_id = cid

    t = T()
    t.cost = D(cost)  # type: ignore[attr-defined]
    book.trades["T1"] = t
    return book


@pytest.mark.parametrize("cost,stops", [("49", False), ("51", True)])
def test_an_executed_notional_breach_stops_every_further_risk_order(cost, stops):
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, "--ledger", "/tmp/x.db", "--account", "a"]))
    report = kc.Report("BTCUSD", "SIMULATED", "", "", {})
    kc._verify_executed(_book_with(cost), budget, report, "buy")
    assert bool(budget.stopped) is stops
    if stops:
        assert budget.admit("next", D("1"), report) is None  # nothing risk-increasing after a mandatory stop


def test_a_session_turnover_breach_stops_the_sequence():
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, "--ledger", "/tmp/x.db", "--account", "a"]))
    book = _book_with("40")
    for n in range(5):
        cls = type("T", (), {"client_order_id": f"x{n}", "cost": D("40")})
        book.trades[f"T{n + 2}"] = cls()
    kc._verify_executed(book, budget, kc.Report("BTCUSD", "SIMULATED", "", "", {}), "buy")
    assert budget.stopped and "session turnover" in budget.stopped


# ------------------------------------------------------------- K252-EXT-06
async def test_a_reservation_below_the_accounts_fee_rate_is_refused(venue, tmp_path):
    """The account pays up to 0.4% (TradeVolume); a reservation allowing 0.1% bounds nothing."""
    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        manager = OrderManager(client, ledger, fence=owned(ledger, client, now), clock=now, fee_asset_resolver=lambda s, side: "USD")
        low = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                   limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=D("0.001")))
        assert low.status is OrderStatus.REJECTED and "the account pays up to 0.004" in low.reason
        assert client.known_fee_ceiling("BTCUSD") == D("0.004")
        ok = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                  limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
        assert ok.status is OrderStatus.ACCEPTED
        assert [m for m, p in venue.requests if m == "AddOrder" and p.get("validate") != "true"] == ["AddOrder"]
        client.release_account()
        ledger.close()


def test_the_authority_refuses_when_the_fee_floor_is_unknown(tmp_path):
    """Second layer: even if a caller skipped the client's refresh, an unknown account fee
    rate authorises nothing."""
    from execution.exchange.kraken import JournalAuthority

    authority = JournalAuthority(Ledger(tmp_path / "l.db"), object(), fee_floor=lambda symbol: None)
    authority._record = lambda cid, action: ({"detail": {"order_intent": intent.canonical(), "reservation": reservation.canonical()},  # type: ignore[method-assign]
                                              "expires_at": exp, "dispatch_id": "d"}, None)
    authority._consume = lambda record, action: None  # type: ignore[method-assign]
    from execution.intent import OrderIntent

    exp = now() + timedelta(seconds=20)
    intent = OrderIntent.build(venue="kraken", account="a", symbol="BTCUSD", side="buy", order_type="limit", quantity=D("0.0001"),
                               limit_price=D("40000"), trigger_price=None, time_in_force="GTC", client_order_id="c", expires_at=exp)
    reservation = Reservation.build("t", D("5"), max_fee_rate=FEE)
    assert "fee rate is unknown" in authority.authorize_submit(intent)
    authority.fee_floor = lambda symbol: D("0.004")
    assert authority.authorize_submit(intent) is None
    authority.ledger.close()


async def test_an_unreadable_fee_rate_sends_nothing(venue, tmp_path, monkeypatch):
    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        manager = OrderManager(client, ledger, fence=owned(ledger, client, now), clock=now, fee_asset_resolver=lambda s, side: "USD")

        async def unavailable(symbol):
            raise ConnectionError("TradeVolume down")

        monkeypatch.setattr(client, "fee_rates", unavailable)
        order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                     limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
        assert order.status is OrderStatus.REJECTED and "fee rate unavailable" in order.reason
        assert not [m for m, p in venue.requests if m == "AddOrder"]
        client.release_account()
        ledger.close()


# ------------------------------------------------------------- K252-EXT-07
async def _takeover_setup(venue, tmp_path, http):
    instruments = await KrakenInstrumentMap.fetch(http, venue.base)
    first = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
    ledger = Ledger(tmp_path / "l.db")
    fence = owned(ledger, first, now)
    manager = OrderManager(first, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    # an earlier owner journaled a cancel it never concluded (killed mid-request)
    ledger.begin_dispatch("cancel", manager.orders[order.client_order_id], token=fence.token, expires_at=None,
                          detail={"venue": "kraken", "account": first.account_id()})
    first.release_account()
    fence.acquire()  # takeover: a newer token
    second = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
    taken = OrderManager(second, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    taken.restore()
    return ledger, taken, second, order.client_order_id


async def test_takeover_concludes_a_dispatch_only_on_fresh_venue_evidence(venue, tmp_path):
    async with aiohttp.ClientSession() as http:
        ledger, taken, client, cid = await _takeover_setup(venue, tmp_path, http)
        before = len(venue.requests)
        outcome = await taken.reconcile_dispatch_journal()
        assert len(outcome["concluded"]) == 1 and {m for m, _ in venue.requests[before:]} & {"QueryOrders", "OpenOrders"}  # asked the venue
        end = ledger._conn.execute("SELECT detail FROM dispatch_events WHERE phase='end' AND action='cancel'").fetchone()
        detail = json.loads(end["detail"])
        assert detail["evidence"] == "fresh_venue_lookup" and detail["venue_status"] == "accepted"
        client.release_account()
        ledger.close()


async def test_takeover_leaves_a_dispatch_open_without_authoritative_evidence(venue, tmp_path, monkeypatch):
    """The local order says ACCEPTED, but the venue cannot be asked: nothing is concluded."""
    async with aiohttp.ClientSession() as http:
        ledger, taken, client, cid = await _takeover_setup(venue, tmp_path, http)

        established = taken.orders[cid].exchange_order_id

        async def unknown(symbol, client_order_id):  # even naming the right identity, UNKNOWN proves nothing
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, exchange_order_id=established, reason="timeout")

        monkeypatch.setattr(client, "get_order", unknown)
        outcome = await taken.reconcile_dispatch_journal()
        assert outcome["concluded"] == [] and len(outcome["still_open"]) == 1
        assert taken.orders[cid].status is OrderStatus.ACCEPTED
        client.release_account()
        ledger.close()


# ------------------------------------------------------------- K252-EXT-08
def test_a_production_lock_lives_only_in_the_system_directory(monkeypatch, tmp_path):
    monkeypatch.setenv("VG_ACCOUNT_LOCK_DIR", str(tmp_path))
    assert lock_directory(simulated=False) == Path(PRODUCTION_LOCK_DIR)  # the environment cannot move it
    with pytest.raises(AccountLocked, match="lives only in"):
        lock_directory(simulated=False, configured=tmp_path)
    assert lock_directory(simulated=True) == tmp_path


async def test_a_production_client_locks_in_the_system_directory(monkeypatch, tmp_path):
    import execution.exchange.kraken as kraken_mod

    seen = {}

    class Recorder:
        def __init__(self, account, lock_dir=None, *, simulated=True):
            seen.update(account=account, simulated=simulated)

        def acquire(self):
            return self

        def release(self):
            pass

    monkeypatch.setattr(kraken_mod, "AccountLock", Recorder)
    async with aiohttp.ClientSession() as http:
        client = KrakenSpotClient(http, API_KEY, SECRET, KrakenInstrumentMap.__new__(KrakenInstrumentMap),
                                  KrakenSettings(account_history_start=GENESIS, account_label="acct"), "https://api.kraken.com")
        ledger = Ledger(tmp_path / "l.db")
        client.bind_dispatch_authority(ledger, object())
        ledger.close()
    assert seen == {"account": "kraken:acct", "simulated": False}


def test_a_ledger_is_bound_to_its_host_until_an_explicit_migration(tmp_path):
    ledger = Ledger(tmp_path / "l.db")
    bind_ledger_to_account(ledger, "kraken:acct", host="host-a:1")
    bind_ledger_to_account(ledger, "kraken:acct", host="host-a:1")
    with pytest.raises(AccountLocked, match="from host host-a:1"):
        bind_ledger_to_account(ledger, "kraken:acct", host="host-b:2")
    bind_ledger_to_account(ledger, "kraken:acct", host="host-b:2", migrate_host=True)
    assert ledger.get_meta("venue_account_host") == "host-b:2"
    assert json.loads(ledger.get_meta("venue_account_host_migrations"))[0]["from"] == "host-a:1"
    with pytest.raises(AccountLocked):
        bind_ledger_to_account(ledger, "kraken:acct", host="host-a:1")  # the old host is now the stranger
    ledger.close()


# --------------------------------------------------- dispatch concluded locally after its deadline (regression)
async def test_takeover_concludes_a_never_authorised_submit_as_unsent(venue, tmp_path):
    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        fence = owned(ledger, client, now)
        OrderManager(client, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")  # binds the account
        from execution.order_state import ManagedOrder

        order = ManagedOrder("c-x", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("0.0001"), "t", limit_price=D("40000"))
        ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now() - timedelta(seconds=30), detail={"send_authorization": "ledger"})
        client.release_account()
        fence.acquire()
        taken = OrderManager(client, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
        taken.restore()
        outcome = await taken.reconcile_dispatch_journal()
        assert len(outcome["concluded"]) == 1 and taken.orders["c-x"].status is OrderStatus.REJECTED
        assert "QueryOrders" not in [m for m, _ in venue.requests]
        client.release_account()
        ledger.close()


async def test_an_identity_established_concurrently_is_still_immutable(venue, tmp_path):
    """The identity can be established while a venue answer is being checked (awaits before the
    state lock): a contradicting answer is still contained, never applied."""
    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        manager = OrderManager(client, ledger, fence=owned(ledger, client, now), clock=now, fee_asset_resolver=lambda s, side: "USD")
        from execution.order_state import ManagedOrder

        order = ManagedOrder("c-race", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("0.0001"), "t", limit_price=D("40000"))
        manager.orders[order.client_order_id] = order  # never acknowledged yet

        async def record_while_acknowledged(o):
            o.exchange_order_id = "OESTABLISHED"  # a concurrent acknowledgement lands meanwhile
            return LiveOrderResult(OrderStatus.CANCELED, o.client_order_id, exchange_order_id="OOTHER"), None

        manager._venue_record = record_while_acknowledged  # type: ignore[method-assign]
        await manager.apply_venue_state(LiveOrderResult(OrderStatus.CANCELED, "c-race", exchange_order_id="OOTHER"))
        assert order.exchange_order_id == "OESTABLISHED" and order.status is not OrderStatus.CANCELED
        assert "c-race" in manager.identity_conflicts
        client.release_account()
        ledger.close()


async def test_the_completion_gate_refuses_an_unconcluded_dispatch_even_for_a_terminal_order(monkeypatch):
    """Each gate condition stands on its own: a journaled request still open is an obligation
    even when the venue already reports the order terminal."""
    from types import SimpleNamespace

    cid = "c-1"
    order = LiveOrderResult(OrderStatus.CANCELED, cid, exchange_order_id="O1", filled_quantity=D("0"))
    ledger = SimpleNamespace(open_dispatches=lambda: [{"client_order_id": cid}], dispatch_send_authorized=lambda c, a: True,
                             load_fills=lambda: [], load_orders=lambda: [order])
    orders = SimpleNamespace(orders={cid: order}, is_consistent=True, identity_conflicts={}, conflicting_fills={}, pending_fills={}, record_identity_evidence=lambda *a: True, book_venue_fills=book_nothing)
    pair = SimpleNamespace(lot_decimals=8, ordermin=D("0.00005"), base="BTC")

    async def activity(start, end):
        return SimpleNamespace(trades=(), order_history=(order,), open_orders=(), movements=(), complete=True, order_history_complete=True, incomplete_reason=None)

    async def balances():
        return {}

    client = SimpleNamespace(instruments=SimpleNamespace(pair=lambda s: pair), account_activity=activity, get_balance_detail=balances,
                             settings=SimpleNamespace(history_visibility_seconds=0))
    session = SimpleNamespace(ledger=ledger, orders=orders, client=client)

    async def terminal(session, symbol, c):
        return LiveOrderResult(OrderStatus.FILLED, c)

    monkeypatch.setattr(kc, "_venue_state", terminal)
    gate = await kc._completion_gate(session, "BTCUSD", {"buy": cid}, now(), start_totals={})
    assert gate.problems == ["dispatches not concluded: ['c-1']"]
    ledger.open_dispatches = lambda: []
    assert (await kc._completion_gate(session, "BTCUSD", {"buy": cid}, now(), start_totals={})).complete
    unknown_start = await kc._completion_gate(session, "BTCUSD", {"buy": cid}, now(), start_totals=None)
    assert unknown_start.problems == ["run window: start balances not recorded - conservation cannot be established"]
    failed_live = await kc._completion_gate(session, "BTCUSD", {"buy": cid}, now(), start_totals={}, reconciliation_ok=False)
    assert failed_live.problems == ["final reconciliation failed"]


# ---------------------------------------------- Rev.2.5.3 pre-delivery review (NEW-1..3, D-1/2, EXT-03b/04)
async def test_a_contradicting_answer_is_never_terminal_evidence(venue, monkeypatch):
    """Review NEW-1: the stop's cancel is ineffective and the lookup answers CANCELED under another
    txid. That answer proves nothing: no cleanup sell is sent while the stop may be live (even with
    other BTC in the account), and recovery - on the venue's real record - cancels the stop,
    concludes the contradiction on the complete history and resolves the inventory."""
    venue.balances["XXBT"] = D("0.5")  # inventory that is not the run's
    real_cancel, real_get = venue._p_CancelOrder, KrakenSpotClient.get_order

    asked = {"cancel": False}

    def cancel(p):
        o = next((o for o in venue.orders.values() if o["cl_ord_id"] == p.get("cl_ord_id")), None)
        if o is not None and o["descr"]["ordertype"] == "stop-loss-limit":
            asked["cancel"] = True
            return {"count": 0, "pending": True}  # never effective
        return real_cancel(p)

    async def get_order(self, symbol, cid):
        result = await real_get(self, symbol, cid)
        if asked["cancel"] and getattr(result.order_type, "value", result.order_type) == "stop_limit":
            from dataclasses import replace

            return replace(result, status=OrderStatus.CANCELED, exchange_order_id="OFORGED-STOP")
        return result

    monkeypatch.setattr(venue, "_p_CancelOrder", cancel)
    monkeypatch.setattr(KrakenSpotClient, "get_order", get_order)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not report.ok and not _cleanup_sells(venue), _cleanup_sells(venue)
    assert [o for o in venue.orders.values() if o["descr"]["ordertype"] == "stop-loss-limit" and o["status"] == "open"]
    assert _run_phase(venue)["phase"] == "needs-recovery"
    monkeypatch.setattr(venue, "_p_CancelOrder", real_cancel)  # the venue behaves again
    monkeypatch.setattr(KrakenSpotClient, "get_order", real_get)
    first = await _run(_args(venue, "--recover", "--confirm-live"))
    assert any(c["check"].startswith("recovery: identity conflict on") and c["ok"] for c in first.checks), _failed(first)
    assert not [o for o in venue.orders.values() if o["status"] == "open"]
    sold = await _run(_args(venue, "--recover", "--confirm-live", "--sell-residual", "--max-order-notional", "50", "--max-slippage", "0.01"))
    assert sold.ok, _failed(sold)
    assert venue.balances["XXBT"] >= D("0.5")  # only the run's own inventory was ever sold


async def test_a_crash_between_recovery_sells_never_sells_inventory_that_is_not_the_runs(venue, monkeypatch):
    """Review NEW-2: recovery-sell keys were reused after a crash, dropping the killed sell's fills
    from the residual - a later recovery then sold the account's own BTC."""
    import asyncio

    venue.balances["XXBT"] = D("0.01")

    async def no_cleanup(*a, **kw):
        return None

    monkeypatch.setattr(kc, "_cleanup", no_cleanup)
    await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    real_settle = kc._settle

    async def killed(*a, **kw):
        await real_settle(*a, **kw)
        raise asyncio.CancelledError  # SIGKILL right after the first recovery sell executed

    monkeypatch.setattr(kc, "_settle", killed)
    args = _args(venue, "--recover", "--confirm-live", "--sell-residual", "--max-order-notional", "50", "--max-slippage", "0.01")
    report, _, _ = kc.new_report(args)
    with pytest.raises(asyncio.CancelledError):
        await kc.run(args, report)
    monkeypatch.setattr(kc, "_settle", real_settle)
    state = _run_phase(venue)
    keys = [k for k in state["orders"] if k.startswith("recovery")]
    final = await _run(args)
    after = _run_phase(venue)
    assert after["phase"] == "recovered", _failed(final)
    assert len([k for k in after["orders"] if k.startswith("recovery")]) >= len(keys) >= 1  # no key overwritten
    assert venue.balances["XXBT"] >= D("0.01")


async def test_a_contradiction_seen_only_in_history_stops_the_run(venue, monkeypatch):
    """Review EXT-03(b): the buy's identity contradicted only by the order history."""
    real = KrakenSpotClient.account_activity

    async def forged(self, start, end):
        from dataclasses import replace

        activity = await real(self, start, end)
        def is_the_buy(o):  # the run's filled buy (the only filled buy in the account)
            return str(getattr(o.side, "value", o.side)).lower() == "buy" and bool(o.filled_quantity)

        history = tuple(replace(o, exchange_order_id="OFORGED-HISTORY") if is_the_buy(o) else o for o in activity.order_history)
        return replace(activity, order_history=history)

    monkeypatch.setattr(KrakenSpotClient, "account_activity", forged)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not report.ok
    assert not [p for p in _real_orders(venue) if p["ordertype"] == "stop-loss-limit"]  # nothing after the buy
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.identity_conflicts() and json.loads(ledger.get_meta(kc.RUN_STATE_KEY))["phase"] == "needs-recovery"
    finally:
        ledger.close()


async def test_a_failed_reconciliation_is_not_cleared_by_a_recovery_that_does_nothing(venue, monkeypatch):
    """Review EXT-04: a deposit lands during the run; the final reconciliation fails. A plain
    --recover re-reconciles the window and stays needs-recovery; an operator attestation of
    that exact ledger entry (conservation still exact) completes it."""
    real_reconcile = kc._reconcile_run
    deposited = {}

    async def reconcile(*a, **kw):
        deposited["id"] = venue.deposit("ZUSD", "25")
        return await real_reconcile(*a, **kw)

    monkeypatch.setattr(kc, "_reconcile_run", reconcile)
    await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert _run_phase(venue)["phase"] == "needs-recovery"
    monkeypatch.setattr(kc, "_reconcile_run", real_reconcile)
    plain = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not plain.ok and _run_phase(venue)["phase"] == "needs-recovery"
    assert any("foreign activity not attested" in p for c in plain.checks if c["check"].startswith("recovery: run window") for p in c["problems"])
    attested = await _run(_args(venue, "--recover", "--confirm-live", "--attest-foreign", deposited["id"], "--attest-reason", "operator top-up"))
    assert attested.ok, _failed(attested)
    state = _run_phase(venue)
    assert state["phase"] == "recovered" and state["foreign_attestations"][0]["ids"] == [deposited["id"]]


async def test_a_venue_rejected_order_is_not_a_permanent_obligation(venue, monkeypatch):
    """Review D-1: the venue rejects the resting order outright; its complete record holds no
    such order, so the gate does not wait for a point lookup that can never find it."""
    real_add = venue._p_AddOrder

    def add(p):
        if p.get("timeinforce") == "GTC" and p.get("type") == "buy" and p.get("validate") != "true":
            from tests.fixtures.fake_kraken import _Reject

            raise _Reject("EOrder:Insufficient funds")
        return real_add(p)

    monkeypatch.setattr(venue, "_p_AddOrder", add)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    state = _run_phase(venue)
    assert not any("rest not terminal" in p for p in state.get("unresolved") or []), state
    assert state["phase"] == "done", state  # the rejection is reported (a failed check), not an obligation
    assert not report.ok


def test_a_lock_directory_and_file_are_shared_by_every_user(tmp_path, monkeypatch):
    """Review EXT-08: the production directory is world-writable and sticky, the lock file
    lockable by any user - whatever the umask."""
    import os
    import stat

    import execution.account_lock as al

    target = tmp_path / "locks"
    monkeypatch.setattr(al, "PRODUCTION_LOCK_DIR", str(target))
    old = os.umask(0o077)
    try:
        lock = al.AccountLock("kraken:acct", simulated=False).acquire()
    finally:
        os.umask(old)
    assert stat.S_IMODE(target.stat().st_mode) == 0o1777
    assert stat.S_IMODE(lock.path.stat().st_mode) == 0o666
    lock.release()


def test_the_host_identity_prefers_the_machine_id(monkeypatch):
    import execution.account_lock as al

    monkeypatch.setattr(al.Path, "read_text", lambda self, *a, **k: "abc123\n" if str(self) == "/etc/machine-id" else "")
    assert al.host_identity() == "machine-id:abc123"


def test_an_identity_conflict_is_concluded_only_when_the_complete_record_confirms_the_established_id(tmp_path):
    """Review NEW-3: never by code replacing an identity - only on the venue's complete record
    naming exactly the established one."""
    from types import SimpleNamespace

    from execution.order_state import ManagedOrder

    ledger = Ledger(tmp_path / "l.db")
    manager = OrderManager(SimpleNamespace(bind_dispatch_authority=lambda l, f: None, capabilities=lambda: None,
                                           journals_send_authorization=lambda: False, register_client_orders=lambda o: None),
                           ledger, fence=SimpleNamespace(token=1), clock=now, fee_asset_resolver=lambda s, side: "USD")
    order = ManagedOrder("c-1", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("1"), "t", limit_price=D("1"))
    order.exchange_order_id = "OREAL"
    manager.orders["c-1"] = order
    manager.record_identity_evidence("c-1", "OFORGED", "probe")
    assert "c-1" in manager.identity_conflicts

    def activity(*records, trades=(), complete=True):
        return SimpleNamespace(complete=complete, order_history_complete=complete, order_history=records, trades=trades)

    rec = lambda xid: SimpleNamespace(client_order_id="c-1", exchange_order_id=xid)  # noqa: E731
    assert "not complete" in manager.conclude_identity_conflict("c-1", activity(rec("OREAL"), complete=False))
    assert "holds 2 records" in manager.conclude_identity_conflict("c-1", activity(rec("OREAL"), rec("OREAL")))
    assert "names ['OFORGED']" in manager.conclude_identity_conflict("c-1", activity(rec("OFORGED")))
    trade = SimpleNamespace(client_order_id="c-1", exchange_order_id="OFORGED")
    assert "names" in manager.conclude_identity_conflict("c-1", activity(rec("OREAL"), trades=(trade,)))
    assert manager.conclude_identity_conflict("c-1", activity(rec("OREAL"))) is None
    assert "c-1" not in manager.identity_conflicts and not ledger.identity_conflicts()
    assert ledger.identity_conflicts(include_concluded=True)["c-1"]  # the contradiction stays on record
    manager.record_identity_evidence("c-1", "OFORGED-2", "probe")  # a new one reopens it
    assert "c-1" in ledger.identity_conflicts()
    ledger.close()


def test_a_legacy_submit_can_be_cancelled_through_the_ledgers_account_binding(tmp_path):
    """Review D-2: a submit journaled before order intents existed; the ledger is bound to this
    account, so its cancel is authorised (and only for this account)."""
    from execution.exchange.base import VenueCapabilities
    from execution.exchange.kraken import JournalAuthority
    from execution.fencing import OwnershipManager
    from execution.order_state import ManagedOrder

    ledger = Ledger(tmp_path / "l.db")
    caps = VenueCapabilities(venue="kraken", enforces_request_deadline=True, max_request_deadline_seconds=58.0, activity_audit=True,
                             history_visibility_seconds=10, history_retention_seconds=None, max_clock_skew_seconds=2.0)
    fence = OwnershipManager(ledger, caps, clock=now)
    fence.acquire()
    order = ManagedOrder("c-legacy", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("1"), "t", limit_price=D("1"))
    ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now(), detail={})
    ledger.set_meta("venue_account", "kraken:acct")
    ledger.begin_dispatch("cancel", order, token=fence.token, expires_at=None, detail={"venue": "kraken", "account": "kraken:acct"})
    authority = JournalAuthority(ledger, fence)
    assert authority.authorize_cancel("kraken", "kraken:other", "c-legacy") is not None
    assert authority.authorize_cancel("kraken", "kraken:acct", "c-legacy") is None
    ledger.close()


async def test_takeover_asks_the_venue_about_a_legacy_submit(venue, tmp_path):
    """Review D-2: absence of a send authorisation proves nothing for a legacy dispatch, so the
    venue is asked; an order the venue knows concludes the dispatch on that evidence."""
    from execution.order_state import ManagedOrder
    from tests.fixtures.fake_kraken import ALLOW_ALL

    async with aiohttp.ClientSession() as http:
        instruments = await KrakenInstrumentMap.fetch(http, venue.base)
        settings = KrakenSettings(**SIM_RATE, account_history_start=GENESIS)
        old_build = KrakenSpotClient(http, API_KEY, SECRET, instruments, settings, venue.base, dispatch_authority=ALLOW_ALL)
        placed = await old_build.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-legacy", "GTC", expires_at=now() + timedelta(seconds=20))
        assert placed.status is OrderStatus.ACCEPTED  # live at the venue, sent by a build that journaled no authorisation
        ledger = Ledger(tmp_path / "l.db")
        client = KrakenSpotClient(http, API_KEY, SECRET, instruments, settings, venue.base)
        fence = owned(ledger, client, now)
        order = ManagedOrder("c-legacy", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("0.0001"), "t", limit_price=D("40000"))
        legacy = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now() - timedelta(seconds=30), detail={})
        fence.acquire()
        taken = OrderManager(client, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
        taken.restore()
        outcome = await taken.reconcile_dispatch_journal()
        assert legacy in outcome["concluded"] and taken.orders["c-legacy"].status is OrderStatus.ACCEPTED
        client.release_account()
        ledger.close()


async def test_venue_state_never_reports_a_contradicted_order_as_terminal(monkeypatch):
    """Review NEW-1, unit: the helper every conformance caller uses."""
    from types import SimpleNamespace

    async def get_order(symbol, cid):
        return LiveOrderResult(OrderStatus.CANCELED, cid, exchange_order_id="OFORGED")

    async def apply(result):
        return None

    session = SimpleNamespace(client=SimpleNamespace(get_order=get_order), orders=SimpleNamespace(apply_venue_state=apply, identity_conflicts={"c-1": [{}]}))
    assert (await kc._venue_state(session, "BTCUSD", "c-1")).status is OrderStatus.UNKNOWN
    session.orders.identity_conflicts = {}
    assert (await kc._venue_state(session, "BTCUSD", "c-1")).status is OrderStatus.CANCELED


async def test_cleanup_sells_nothing_while_contradictory_fill_evidence_is_on_record(venue, monkeypatch):
    """Cleanup's own consistency check (a fill conflict, not an identity one)."""
    from execution.order_manager import OrderManager as OM

    real_submit = OM.submit

    async def submit(self, **kw):
        order = await real_submit(self, **kw)
        if kw.get("intent", "").endswith(":ioc"):
            self.conflicting_fills["T-PROBE"] = [{"probe": True}]  # contradictory fill delivery under investigation
        return order

    monkeypatch.setattr(OM, "submit", submit)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not _cleanup_sells(venue)
    assert any(c["check"].startswith("cleanup: no contradictory venue evidence") and not c["ok"] for c in report.checks)


async def test_the_completion_gate_refuses_while_any_contradictory_evidence_is_on_record(monkeypatch):
    """Gate condition on its own: a contested fill (not an identity) under investigation."""
    from types import SimpleNamespace

    order = SimpleNamespace(client_order_id="c-1", status=OrderStatus.CANCELED, filled_quantity=D("0"), exchange_order_id="O1")
    ledger = SimpleNamespace(open_dispatches=lambda: [], dispatch_send_authorized=lambda c, a: True, load_fills=lambda: [], load_orders=lambda: [order])
    orders = SimpleNamespace(orders={"c-1": order}, is_consistent=False, identity_conflicts={}, conflicting_fills={"T9": [{}]}, pending_fills={},
                             record_identity_evidence=lambda *a: True, book_venue_fills=book_nothing)
    pair = SimpleNamespace(lot_decimals=8, ordermin=D("0.00005"), base="BTC")

    async def activity(start, end):
        return SimpleNamespace(trades=(), order_history=(order,), open_orders=(), movements=(), complete=True, order_history_complete=True, incomplete_reason=None)

    async def balances():
        return {}

    session = SimpleNamespace(ledger=ledger, orders=orders, client=SimpleNamespace(instruments=SimpleNamespace(pair=lambda s: pair), account_activity=activity,
                                                                                   get_balance_detail=balances))

    async def terminal(session, symbol, c):
        return LiveOrderResult(OrderStatus.FILLED, c)

    monkeypatch.setattr(kc, "_venue_state", terminal)
    gate = await kc._completion_gate(session, "BTCUSD", {"buy": "c-1"}, now(), start_totals={})
    assert gate.problems == ["contradictory venue evidence on record (identity [], fills ['T9'])"]


async def test_a_contradicting_answer_triggers_no_history_booking(tmp_path):
    """The identity check runs before anything else in apply_venue_state: a contradicting
    'filled' answer must not make the order manager fetch and book venue history for it."""
    from types import SimpleNamespace

    from execution.order_state import ManagedOrder

    calls = {"activity": 0}

    async def account_activity(start, end):
        calls["activity"] += 1
        raise AssertionError("history must not be read for a contradicting answer")

    caps = SimpleNamespace(activity_audit=True, order_history_audit=True, max_clock_skew_seconds=2.0)
    exchange = SimpleNamespace(bind_dispatch_authority=lambda l, f: None, capabilities=lambda: caps, account_activity=account_activity,
                               journals_send_authorization=lambda: False, register_client_orders=lambda o: None)
    ledger = Ledger(tmp_path / "l.db")
    manager = OrderManager(exchange, ledger, fence=SimpleNamespace(token=1), clock=now, fee_asset_resolver=lambda s, side: "USD")
    order = ManagedOrder("c-1", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("1"), "t", limit_price=D("1"))
    order.transition(OrderStatus.ACCEPTED, at=now())
    order.exchange_order_id = "OREAL"
    manager.orders["c-1"] = order
    await manager.apply_venue_state(LiveOrderResult(OrderStatus.FILLED, "c-1", exchange_order_id="OOTHER", filled_quantity=D("1")))
    assert calls["activity"] == 0 and "c-1" in manager.identity_conflicts and order.filled_quantity == 0
    ledger.close()
