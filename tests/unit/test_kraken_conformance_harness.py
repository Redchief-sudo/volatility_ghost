"""Self-test of the operator's Kraken conformance tool against the fake venue.
Evidence class of this test: SIMULATED - it proves the tool's controls work
and that its checks can fail, not anything about Kraken.

Covers audit findings K25-01 (preflight gate), -02 (hard budgets, reserved
cleanup, incremental loss), -08 (endpoint / evidence / credential policy),
-10 (two-sided residual), -11 (conservation), -13 (exclusive ownership) and
-14 (provenance)."""
from __future__ import annotations

import json
from decimal import Decimal as D

import pytest

from scripts import kraken_conformance as kc
from tests.fixtures.fake_kraken import API_KEY, SECRET, FakeKraken

DUST = D("0.00005")  # ordermin: a sub-minimum remainder cannot be sold and is kept rather than eaten from other holdings
SIM_ACCOUNT = "sim-account"
LEDGER = ["--ledger", "/tmp/unused-ledger.db", "--account", SIM_ACCOUNT]
LIMITS = ["--max-order-notional", "50", "--max-session-notional", "200", "--max-orders", "6", "--max-loss", "5", "--max-slippage", "0.01"]


@pytest.fixture
async def venue(monkeypatch, tmp_path):
    fake = FakeKraken()
    fake.ledger_path = tmp_path / "kraken_account.db"  # type: ignore[attr-defined]
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    monkeypatch.setenv("KRAKEN_SIM_API_KEY", API_KEY)
    monkeypatch.setenv("KRAKEN_SIM_API_SECRET", SECRET)
    monkeypatch.delenv("KRAKEN_API_KEY", raising=False)
    monkeypatch.delenv("KRAKEN_API_SECRET", raising=False)
    yield fake
    await fake.stop()


def _args(venue, *extra, simulated=True):
    if ("--live" in extra or "--recover" in extra) and "--ledger" not in extra:
        extra = (*extra, "--ledger", str(venue.ledger_path))
    if ("--live" in extra or "--recover" in extra) and "--account" not in extra:
        extra = (*extra, "--account", SIM_ACCOUNT)
    argv = ["--rest-base", venue.base, "--ws-url", venue.base.replace("http", "ws") + "/v2", "--ws-seconds", "1", "--visibility", "0", "--rate-tier", "unlimited", *extra]
    return kc.parse_args(argv + (["--simulated"] if simulated else []))


async def _run(args):
    assert args.refused is None, args.refused
    return await kc.run(args)


def _real_orders(venue):
    return [p for m, p in venue.requests if m == "AddOrder" and p.get("validate") != "true"]


def _failed(report):
    return [c["check"] for c in report.checks if not c["ok"]]


# --------------------------------------------------------------- happy paths
async def test_read_only_run_passes_on_a_conformant_venue_and_places_nothing(venue):
    report = await _run(_args(venue))
    assert report.ok, _failed(report)
    assert not venue.orders and not _real_orders(venue)


async def test_live_run_exercises_every_lifecycle_within_its_budget(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert report.ok, _failed(report)
    assert len(_real_orders(venue)) <= 6 and D("0") <= venue.balances["XXBT"] < DUST
    assert not [o for o in venue.orders.values() if o["status"] == "open"]
    assert "unfilled_ioc_status" in report.observations and "history_visibility_seconds_observed" in report.observations
    buy = _real_orders(venue)[0]
    assert (buy["type"], buy["ordertype"], buy["timeinforce"]) == ("buy", "limit", "IOC")  # venue-enforced price cap, never a live market buy


# ------------------------------------------------------- K25-08 endpoints/evidence
async def test_fake_venue_never_yields_production_evidence(venue):
    for extra in ((), ("--live", "--confirm-live", *LIMITS)):
        report = await _run(_args(venue, *extra))
        assert report.evidence_class == "SIMULATED"


def test_non_production_non_loopback_endpoint_is_refused_before_any_request():
    args = kc.parse_args(["--rest-base", "https://kraken.example.com", "--ws-url", "wss://kraken.example.com/v2", "--simulated"])
    refusal, _ = kc.endpoint_policy(args)
    assert refusal and "K25-08" in refusal


def test_loopback_requires_simulated_and_production_forbids_it():
    assert kc.endpoint_policy(kc.parse_args(["--rest-base", "http://127.0.0.1:1", "--ws-url", "ws://127.0.0.1:1/v2"]))[0]
    assert kc.endpoint_policy(kc.parse_args(["--simulated"]))[0]
    assert kc.endpoint_policy(kc.parse_args([])) == (None, "production")
    assert kc.evidence_class(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]), "production") == "LIVE_CONFORMANCE"


async def test_production_credentials_are_never_sent_to_a_fake_venue(venue, monkeypatch):
    monkeypatch.delenv("KRAKEN_SIM_API_KEY")
    monkeypatch.setenv("KRAKEN_API_KEY", API_KEY)
    monkeypatch.setenv("KRAKEN_API_SECRET", SECRET)
    report = await _run(_args(venue))
    assert "credentials present" in _failed(report) and not [m for m, _ in venue.requests]


# ------------------------------------------------------------ K25-14 provenance
async def test_report_carries_provenance(venue):
    data = (await _run(_args(venue))).to_dict()
    prov = data["provenance"]
    for key in ("purpose", "environment", "source_revision", "tool_sha256", "source_sha256", "config_sha256", "host", "python", "started", "finished"):
        assert prov.get(key), key
    assert prov["environment"] == "simulated" and data["ws_endpoint"].endswith("/v2")


# ------------------------------------------------------------- K25-01 preflight
@pytest.mark.parametrize("fault", ["withdraw", "history", "skew", "open_order", "recent_activity", "balances"])
async def test_any_failed_preflight_check_blocks_every_real_order(venue, fault):
    if fault == "withdraw":
        venue.key_can_withdraw = True
    elif fault == "history":
        venue.page_errors["Ledgers"] = 10
    elif fault == "skew":
        venue.clock_offset = 30.0
    elif fault == "open_order":
        venue.orders["OFOREIGN"] = {**_foreign_order(), "status": "open"}
    elif fault == "recent_activity":
        venue.set_price("XBTUSD", "43210.1")
        venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "market", "volume": "0.0001", "cl_ord_id": "someone-else"})
    else:
        venue.rewrite["BalanceEx"] = lambda r: {"error": [], "result": {"ZUSD": {"balance": "100"}}}
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not report.ok and report.observations.get("live_phase") == "not entered"
    assert any(c["check"].startswith("preflight gate") and not c["ok"] for c in report.checks)
    assert not [p for p in _real_orders(venue) if p.get("cl_ord_id") != "someone-else"]


def _foreign_order():
    return {"refid": None, "userref": 0, "cl_ord_id": None, "opentm": 1.0, "starttm": 0, "expiretm": 0, "_pair": "XXBTZUSD", "_tif": "GTC", "_triggered": False,
            "descr": {"pair": "XBTUSD", "type": "buy", "ordertype": "limit", "price": "1000.0", "price2": "0", "leverage": "none", "order": "", "close": ""},
            "vol": "0.00100000", "vol_exec": "0.00000000", "cost": "0", "fee": "0", "price": "0", "stopprice": "0", "limitprice": "1000.0",
            "misc": "", "oflags": "fciq", "time_in_force": "gtc", "reason": None}


# ------------------------------------------------------------- K25-02 budgets
@pytest.mark.parametrize("drop", [None, "--confirm-live", "--ledger", "--account", "--max-order-notional", "--max-session-notional", "--max-orders", "--max-loss", "--max-slippage"])
def test_live_run_requires_every_agents_6_limit(drop):
    argv = ["--live", "--confirm-live", *LIMITS, *LEDGER]
    if drop is not None:
        i = argv.index(drop)
        del argv[i : i + (1 if drop == "--confirm-live" else 2)]
    assert (kc.parse_args(argv).refused is None) == (drop is None)


def test_order_count_must_leave_room_for_reserved_cleanup():
    assert kc.parse_args(["--live", "--confirm-live", *LIMITS[:4], "--max-orders", "2", *LIMITS[6:], *LEDGER]).refused


async def test_max_orders_is_a_hard_limit_including_cleanup(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "3", "--max-loss", "5", "--max-slippage", "0.01"))
    assert len(_real_orders(venue)) <= 3  # 1 normal + 2 reserved cleanup slots at most
    assert not report.ok and any(c["check"].startswith("budget admits") and not c["ok"] for c in report.checks)
    assert D("0") <= venue.balances["XXBT"] < DUST  # the reserved cleanup still returned the inventory


async def test_a_refused_order_is_never_treated_as_sent(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "0.01", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "5", "--max-slippage", "0.01"))
    assert not [c for c in report.checks if c["check"].startswith("cleanup:") and not c["ok"]]


async def test_per_order_cap_refuses_before_anything_is_sent(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "0.01", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "5", "--max-slippage", "0.01"))
    assert not report.ok and not _real_orders(venue)


async def test_session_cap_reserves_cleanup_capacity(venue):
    # one capped buy costs ~2.2 and reserves ~2.2 for cleanup: a 3.0 session admits nothing
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "3",
                              "--max-orders", "6", "--max-loss", "5", "--max-slippage", "0.01"))
    assert not _real_orders(venue) and any("cleanup reserve" in str(c.get("reasons")) for c in report.checks)


async def test_running_loss_is_checked_before_each_next_order(venue):
    venue.before["QueryOrders"] = lambda: venue.set_price("XBTUSD", "30000.0")  # market falls right after the buy
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.4", "--max-slippage", "0.04"))
    assert any(c["check"] == "running loss within --max-loss" and not c["ok"] for c in report.checks)
    kinds = [(p["type"], p["ordertype"]) for p in _real_orders(venue)]
    assert kinds[0] == ("buy", "limit") and ("sell", "stop-loss-limit") not in kinds  # nothing after the breach but cleanup


async def test_failed_post_execution_cap_stops_the_sequence(venue):
    """The venue's trade record shows the buy executing above its cap: the
    sequence stops (the check reads the venue record, not order summaries)."""

    def above_cap(records):
        for _, r in records:
            r["price"] = str(D(r["price"]) * 2)
            r["cost"] = str(D(r["cost"]) * 2)

    venue.corrupt["TradesHistory"] = above_cap
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any(c["check"].startswith("capped buy executed at or below its cap") and not c["ok"] for c in report.checks)
    assert any(c["check"] == "live sequence completed without a limit breach" and not c["ok"] for c in report.checks)
    assert ("sell", "stop-loss-limit") not in [(p["type"], p["ordertype"]) for p in _real_orders(venue)]
    assert any(c["check"].startswith("run window: exact asset conservation") for c in report.checks)  # post-run checks still ran


@pytest.mark.parametrize("argv", [["--hours", "0"], ["--quiet-minutes", "0"], ["--max-fee-rate", "-0.1"]])
def test_evidence_weakening_settings_are_refused(argv):
    assert kc.parse_args(argv).refused


async def test_projected_loss_refuses_an_order_that_could_breach_max_loss(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.001", "--max-slippage", "0.01"))
    assert not _real_orders(venue) and any("projected loss" in str(c.get("reasons")) for c in report.checks)


async def test_live_run_never_sends_a_market_order(venue):
    await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert _real_orders(venue) and all(p["ordertype"] != "market" for p in _real_orders(venue))


async def test_live_run_records_enough_visibility_samples(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert len(report.observations["history_visibility_samples_seconds"]) >= 2


# ------------------------------------------------------ K25-10 / -11 / -13
async def test_oversold_inventory_fails_the_two_sided_residual(venue):
    """The venue sells more than asked on cleanup (pre-existing BTC is depleted):
    the run's own inventory goes negative and the residual check must fail."""
    venue.balances["XXBT"] = D("0.01")
    venue.mutate_add = lambda p: {**p, "volume": str(D(p["volume"]) * 3)} if p.get("type") == "sell" and p.get("timeinforce") == "IOC" else p
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    residual = [c for c in report.checks if c["check"].startswith("cleanup: run inventory returned")]
    assert residual and not residual[0]["ok"] and D(residual[0]["residual"]) < 0


async def test_fee_charged_in_base_never_sells_inventory_that_is_not_ours(venue):
    """Internal review finding 3: with the fee charged in BTC the run owns
    qty - fee BTC; selling qty would eat into pre-existing holdings."""
    venue.balances["XXBT"] = D("0.01")
    venue.charge_fee_in_base = True
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert report.ok, _failed(report)
    run_inventory = venue.balances["XXBT"] - D("0.01")
    assert D("0") <= run_inventory < D("0.00005")  # pre-existing BTC never sold; only sub-minimum run dust remains


async def test_an_error_during_cleanup_is_a_failed_check_and_the_report_survives(venue, monkeypatch):
    """Internal review finding 4: one EGeneral:Internal error on BalanceEx during cleanup."""
    from tests.fixtures.fake_kraken import _Reject

    state = {"cleanup": False, "failed": False}
    original = venue._p_BalanceEx

    def flaky(p):
        if state["cleanup"] and not state["failed"]:
            state["failed"] = True
            raise _Reject("EGeneral:Internal error")
        return original(p)

    venue._p_BalanceEx = flaky
    real = kc._cleanup

    async def cleanup(*a, **kw):
        state["cleanup"] = True
        return await real(*a, **kw)

    monkeypatch.setattr(kc, "_cleanup", cleanup)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert state["failed"] and any(c["check"] == "cleanup ran without an unhandled error" and not c["ok"] for c in report.checks)
    assert "manual_action_required" in report.observations
    assert any(c["check"].startswith("run window: exact asset conservation") for c in report.checks)  # post-run still ran


async def test_an_error_mid_sequence_still_runs_cleanup_and_post_run_checks(venue, monkeypatch):
    real = kc._best
    calls = {"n": 0}

    async def flaky(session, base, altname):
        calls["n"] += 1
        if calls["n"] == 3:
            raise ValueError("implausible ticker")
        return await real(session, base, altname)

    monkeypatch.setattr(kc, "_best", flaky)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any(c["check"] == "live sequence ran without an unhandled error" and not c["ok"] for c in report.checks)
    assert D("0") <= venue.balances["XXBT"] < DUST and any(c["check"].startswith("run window: exact asset conservation") for c in report.checks)


def test_main_writes_the_report_even_if_the_run_dies(tmp_path, monkeypatch):
    async def boom(args, report):
        report.check("started", True)
        raise KeyboardInterrupt

    monkeypatch.setattr(kc, "run", boom)
    path = tmp_path / "r.json"
    with pytest.raises(KeyboardInterrupt):
        kc.main(["--report", str(path)])
    assert json.loads(path.read_text())["checks"][0]["check"] == "started"


async def test_foreign_activity_during_the_run_fails_exclusive_ownership(venue):
    venue.before["CancelOrder"] = lambda: venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "market", "volume": "0.0001", "cl_ord_id": "intruder"})
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any(c["check"].startswith("run window: no foreign activity") and not c["ok"] for c in report.checks)
    assert venue.balances["XXBT"] > 0  # cleanup sold only the run's own inventory, not the intruder's


async def test_unexplained_balance_change_fails_conservation(venue):
    venue.before["CancelOrder"] = lambda: venue.balances.__setitem__("ZUSD", venue.balances["ZUSD"] + D("1"))  # no ledger entry
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any("exact asset conservation" in c["check"] and not c["ok"] for c in report.checks)


# ------------------------------------------------------------ round-2 review findings
async def test_an_interrupt_mid_run_still_cleans_up_and_never_passes(venue, monkeypatch):
    """Ctrl-C arrives as CancelledError inside the coroutine (a BaseException)."""
    import asyncio

    real = kc._sync
    state = {"n": 0}

    async def interrupted(*a, **kw):
        state["n"] += 1
        if state["n"] == 1:
            raise asyncio.CancelledError
        return await real(*a, **kw)

    monkeypatch.setattr(kc, "_sync", interrupted)
    args = _args(venue, "--live", "--confirm-live", *LIMITS)
    report, _, _ = kc.new_report(args)
    with pytest.raises(asyncio.CancelledError):
        await kc.run(args, report)
    assert not report.completed and not report.ok
    assert D("0") <= venue.balances["XXBT"] < DUST and not [o for o in venue.orders.values() if o["status"] == "open"]  # cleanup still ran


def test_an_interrupted_report_written_by_main_says_so(tmp_path, monkeypatch):
    async def interrupted(args, report):
        report.check("everything so far", True)
        raise KeyboardInterrupt

    monkeypatch.setattr(kc, "run", interrupted)
    path = tmp_path / "r.json"
    with pytest.raises(KeyboardInterrupt):
        kc.main(["--report", str(path)])
    data = json.loads(path.read_text())
    assert data["ok"] is False and data["completed"] is False and "manual_action_required" in data["observations"]


async def test_max_loss_bounds_the_realized_loss_including_the_exit(venue):
    """Round-2 probe: --max-loss 0.0105 --max-slippage 0 admitted a buy whose
    round trip realized 0.0173. Now the buy's worst case includes the exit."""
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.0105", "--max-slippage", "0"))
    assert not [c for c in report.checks if c["check"].startswith("session loss within --max-loss") and not c["ok"]]


async def test_cleanup_holds_rather_than_selling_beyond_max_loss(venue):
    """Market crashes after the buy: selling would realize more than --max-loss,
    so the tool holds the inventory and says so instead of dumping it."""
    venue.before["QueryOrders"] = lambda: venue.set_price("XBTUSD", "30000.0")
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.4", "--max-slippage", "0.04"))
    sells = [p for p in _real_orders(venue) if p["type"] == "sell"]
    assert not sells and "manual_action_required" in report.observations
    assert any(c["check"] == "cleanup can sell within --max-loss at the current market" and not c["ok"] for c in report.checks)


def test_unlimited_rate_tier_is_simulated_only():
    assert kc.parse_args(["--rate-tier", "unlimited"]).refused
    assert kc.parse_args(["--rate-tier", "unlimited", "--simulated", "--rest-base", "http://127.0.0.1:1", "--ws-url", "ws://127.0.0.1:1/v2"]).refused is None


async def test_a_locally_refused_send_is_not_counted_as_dispatched(venue, monkeypatch):
    real = kc.KrakenSpotClient._private
    state = {"n": 0}

    async def backoff(self, path, params, **kw):
        if path.endswith("AddOrder") and params.get("validate") != "true" and state["n"] == 0:
            state["n"] += 1
            from execution.exchange.kraken import _Response

            return _Response(429, {"error": ["EAPI:Rate limit exceeded (local backoff, not sent)"]}, None)
        return await real(self, path, params, **kw)

    monkeypatch.setattr(kc.KrakenSpotClient, "_private", backoff)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not [c for c in report.checks if c["check"].startswith("run window: every dispatched run order in order history") and not c["ok"]]


# ------------------------------------------------------------ round-3 review findings
async def test_a_failed_cancel_stops_the_run_and_nothing_is_sold_under_a_live_order(venue):
    """A stop whose cancel cannot be confirmed may still execute: selling the run's
    inventory beneath it would let it act on pre-existing holdings."""
    from tests.fixtures.fake_kraken import _Reject

    venue.balances["XXBT"] = D("0.01")

    def unavailable(p):
        raise _Reject("EService:Unavailable")

    venue._p_CancelOrder = unavailable
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    kinds = [(p["type"], p["ordertype"], p.get("timeinforce")) for p in _real_orders(venue)]
    assert kinds == [("buy", "limit", "IOC"), ("sell", "stop-loss-limit", "GTC")]  # nothing after the unconfirmed cancel
    assert any(c["check"].startswith("cleanup: every dispatched run order confirmed terminal") and not c["ok"] for c in report.checks)
    assert "manual_action_required" in report.observations and not report.ok
    venue.set_price("XBTUSD", "34567.5")  # the stop the tool could not cancel now executes
    assert venue.balances["XXBT"] >= D("0.01")  # it was sized to the run's own inventory: pre-existing BTC untouched


async def test_max_fee_rate_below_the_accounts_fees_blocks_the_live_phase(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS, "--max-fee-rate", "0.001"))
    assert any(c["check"].startswith("--max-fee-rate covers the account's fees") and not c["ok"] for c in report.checks)
    assert not _real_orders(venue)


async def test_the_buys_worst_case_includes_its_exit(venue):
    # buy alone ~0.03 worst case; with the exit at the lowest cleanup floor ~0.08: a 0.05 limit refuses it
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.05", "--max-slippage", "0.01"))
    assert not _real_orders(venue) and any("projected loss" in str(c.get("reasons")) for c in report.checks)


async def test_the_stops_worst_case_fill_counts_against_max_loss(venue):
    # the buy fits; a stop filling at its limit (~20% below) would realize ~0.45 > 0.3
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "50", "--max-session-notional", "200",
                              "--max-orders", "6", "--max-loss", "0.3", "--max-slippage", "0.005"))
    refused = [c for c in report.checks if c["check"] == "budget admits stop-loss-limit far below"]
    assert refused and not refused[0]["ok"] and "projected loss" in str(refused[0]["reasons"])
    assert ("sell", "stop-loss-limit") not in [(p["type"], p["ordertype"]) for p in _real_orders(venue)]


def test_realized_if_sold_marks_the_unsold_remainder():
    book = kc.RunBook("BTC", "USD")
    book.trades = {"t": type("T", (), {"side": kc.OrderSide.BUY, "quantity": D("2"), "cost": D("200"), "fee": D("0"), "fee_asset": "USD", "client_order_id": "c"})()}
    assert kc._realized_if_sold(book, D("1"), D("100"), D("0")) == 0  # sell 1 of 2 at cost: no loss, the other marked at 100
    assert kc._realized_if_sold(book, D("1"), D("90"), D("0")) == D("20")
    assert kc._loss_floor(book, D("1"), D("20"), D("0")) == D("90")


async def test_a_real_task_cancellation_mid_run_still_cleans_up(venue):
    """Cancel the actual task (as asyncio.run does on Ctrl-C), at the stop's send."""
    import asyncio

    args = _args(venue, "--live", "--confirm-live", *LIMITS)
    report, _, _ = kc.new_report(args)
    task = asyncio.create_task(kc.run(args, report))
    sends = {"n": 0}

    def on_add():
        sends["n"] += 1
        if sends["n"] == 2:  # the stop
            asyncio.get_running_loop().call_soon(task.cancel)

    original = venue._p_AddOrder

    def counting(p):
        if p.get("validate") != "true":
            on_add()
        return original(p)

    venue._p_AddOrder = counting
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not report.completed and not report.ok
    assert not [o for o in venue.orders.values() if o["status"] == "open"] and D("0") <= venue.balances["XXBT"] < DUST


async def test_sigterm_is_handled_like_ctrl_c():
    import asyncio
    import os
    import signal

    cleaned = {"done": False}

    async def run_forever():
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cleaned["done"] = True  # the live phase's cleanup path
            raise

    asyncio.get_running_loop().call_later(0.1, os.kill, os.getpid(), signal.SIGTERM)
    with pytest.raises(asyncio.CancelledError):
        await kc._with_termination_signals(run_forever())
    assert cleaned["done"]


# ------------------------------------------------------------ Rev.2.5.2: K251-02 / -05 / -06 / -10
def test_cleanup_can_never_exceed_its_reservation():
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]))
    report = kc.Report("BTCUSD", "SIMULATED", "", "", {})
    assert budget.admit("buy", D("4"), report, acquires=D("4"))
    q = {"sell_quantity": D("0.001"), "available_inventory": D("1")}
    assert budget.admit_cleanup("sell 1", D("2"), D("1"), report, **q)
    budget.release("sell 1")
    assert budget.admit_cleanup("sell 2", D("2"), D("1"), report, **q)
    budget.release("sell 2")
    assert budget.admit_cleanup("sell 3", D("0.1"), D("1"), report, **q) is None  # slots exhausted
    capped = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]))
    capped.admit("buy", D("2"), report, acquires=D("2"))  # reserve: fee-inclusive 2.008
    assert capped.admit_cleanup("sell 1", D("1.5"), D("1"), report, **q)
    capped.release("sell 1")
    assert capped.admit_cleanup("sell 2", D("1"), D("1"), report, **q) is None  # together beyond the reserve
    assert capped.admit_cleanup("sell 2", D("60"), D("1"), report, **q) is None  # beyond the per-order cap


def test_no_cleanup_sell_while_an_earlier_one_is_unresolved():
    """K252-EXT-01: one cleanup obligation at a time, and never more inventory than the run holds."""
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]))
    report = kc.Report("BTCUSD", "SIMULATED", "", "", {})
    assert budget.admit("buy", D("10"), report, acquires=D("10"))
    q = {"sell_quantity": D("0.001"), "available_inventory": D("0.002")}
    assert budget.admit_cleanup("sell 1", D("1"), D("1"), report, **q)
    # sell 1 unresolved: refused even though plenty of inventory would remain
    assert budget.admit_cleanup("sell 2", D("1"), D("1"), report, sell_quantity=D("0.0001"), available_inventory=D("1")) is None
    budget.release("sell 1")
    assert budget.admit_cleanup("sell 2", D("1"), D("1"), report, sell_quantity=D("0.002"), available_inventory=D("0.002")) is None  # + fee > held
    assert budget.admit_cleanup("sell 2", D("1"), D("1"), report, sell_quantity=D("0.0019"), available_inventory=D("0.002"))


def test_sells_share_the_run_inventory():
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]))
    report = kc.Report("BTCUSD", "SIMULATED", "", "", {})
    first = budget.admit("stop", D("1"), report, sell_quantity=D("0.001"), available_inventory=D("0.0015"))
    assert first and D(first.max_quantity) == D("0.001004")
    assert budget.admit("stop 2", D("1"), report, sell_quantity=D("0.001"), available_inventory=D("0.0015")) is None  # 0.001004 already promised


def test_an_admission_is_a_reservation_that_binds_the_order():
    budget = kc.Budget(kc.parse_args(["--live", "--confirm-live", *LIMITS, *LEDGER]))
    reservation = budget.admit("buy", D("2.5"), kc.Report("BTCUSD", "SIMULATED", "", "", {}))
    # fee-inclusive cash (K252-EXT-06): 2.5 notional + 0.4% fee
    assert isinstance(reservation, kc.Reservation) and D(reservation.max_notional) == D("2.51") and D(reservation.max_fee_rate) == D("0.004")


@pytest.mark.parametrize("missing", ["confirm_live", "ledger", "account", "max_order_notional"])
async def test_the_execution_boundary_enforces_the_policy_whatever_the_caller(venue, missing):
    """K251-02 (the auditor's repro): run() reached directly, without --confirm-live."""
    args = _args(venue, "--live", "--confirm-live", *LIMITS)
    setattr(args, missing, {"confirm_live": False, "ledger": None, "account": "bad label!", "max_order_notional": D("0")}[missing])
    args.refused = None  # a caller that ignores the CLI's refusal
    report = await kc.run(args)
    assert not report.ok and not _real_orders(venue)
    assert any(c["check"].startswith("operator authorization and capital policy") and not c["ok"] for c in report.checks)
    with pytest.raises(kc.PolicyRefused):
        kc.Budget(args)


async def test_a_sell_executing_above_its_assumed_price_is_reported_as_a_breach(venue):
    """K251-05 (the auditor's repro): a sell limit is a floor; the market rises before the cleanup sell executes."""
    def rally(p):
        if p.get("type") == "sell" and p.get("timeinforce") == "IOC":
            venue.set_price("XBTUSD", "150000.0")
        return p

    venue.mutate_add = rally
    report = await _run(_args(venue, "--live", "--confirm-live", "--max-order-notional", "5", "--max-session-notional", "60",
                              "--max-orders", "6", "--max-loss", "5", "--max-slippage", "0.01"))
    breach = [c for c in report.checks if c["check"].startswith("executed notional within --max-order-notional: cleanup")]
    assert breach and not breach[0]["ok"] and D(breach[0]["executed"]) > 5
    assert not report.ok


async def test_foreign_activity_stops_every_further_risk_increasing_order_at_once(venue):
    """K251-06 (the auditor's repro): an unrelated purchase lands while the stop is being cancelled."""
    venue.before["CancelOrder"] = lambda: venue._p_AddOrder({"pair": "XBTUSD", "type": "buy", "ordertype": "market", "volume": "0.0001", "cl_ord_id": "intruder"})
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    ours_after = [(p["type"], p["ordertype"]) for p in _real_orders(venue) if p.get("cl_ord_id") != "intruder"]
    assert ours_after[:2] == [("buy", "limit"), ("sell", "stop-loss-limit")]
    assert ("buy", "limit") not in ours_after[2:]  # no resting buy, no IOC buy after the foreign fill
    assert any(c["check"].startswith("account exclusively ours before the rest order") and not c["ok"] for c in report.checks)


async def test_a_live_ownership_lease_on_the_account_ledger_blocks_the_run(venue):
    """K251-06: the runtime (or another tool) holding the account's ledger lease excludes the run."""
    from datetime import datetime, timezone

    from execution.exchange.base import VenueCapabilities
    from execution.fencing import OwnershipManager
    from persistence.ledger import Ledger

    holder = Ledger(venue.ledger_path)
    caps = VenueCapabilities(venue="kraken", enforces_request_deadline=True, max_request_deadline_seconds=58.0, activity_audit=True,
                             history_visibility_seconds=10, history_retention_seconds=None, max_clock_skew_seconds=2.0)
    OwnershipManager(holder, caps, clock=lambda: datetime.now(timezone.utc)).acquire()
    try:
        report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    finally:
        holder.close()
    assert not _real_orders(venue) and report.observations.get("live_phase") == "not entered"
    assert any(c["check"].startswith(("account ownership lease acquired", "account ledger opened")) and not c["ok"] for c in report.checks)


async def test_after_a_hard_kill_recover_cancels_live_orders_and_reports_inventory(venue, monkeypatch):
    """K251-10: the process dies after placing the stop - no cleanup, no post-run.
    The ledger's journal and run record survive; --recover finishes the job."""
    import asyncio

    original = venue._p_AddOrder
    placed = {"n": 0}

    def count(p):
        result = original(p)
        if p.get("validate") != "true":
            placed["n"] += 1
        return result

    venue._p_AddOrder = count

    async def killed_after_stop(*a, **kw):
        if placed["n"] >= 2:  # the stop is live at the venue
            raise asyncio.CancelledError  # stands in for SIGKILL: nothing after this point runs
        return await real_venue_state(*a, **kw)

    real_venue_state = kc._venue_state
    monkeypatch.setattr(kc, "_venue_state", killed_after_stop)

    async def no_cleanup(*a, **kw):  # a hard kill runs no cleanup and no post-run checks
        raise asyncio.CancelledError

    real_cleanup = kc._cleanup
    monkeypatch.setattr(kc, "_cleanup", no_cleanup)
    args = _args(venue, "--live", "--confirm-live", *LIMITS)
    report, _, _ = kc.new_report(args)
    with pytest.raises(asyncio.CancelledError):
        await kc.run(args, report)
    assert [o for o in venue.orders.values() if o["status"] == "open"]  # the stop is still live
    monkeypatch.setattr(kc, "_venue_state", real_venue_state)  # a fresh process: nothing patched
    monkeypatch.setattr(kc, "_cleanup", real_cleanup)
    recovery = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not [o for o in venue.orders.values() if o["status"] == "open"]  # recovery cancelled it through the journal
    assert recovery.observations["recovered_run_inventory"]["quantity"] != "0"  # the bought BTC is reported, not sold
    assert "manual_action_required" in recovery.observations and not recovery.ok
    # K252-EXT-02: the residual inventory is an open obligation - the run stays needs-recovery,
    # a new live run stays blocked and --recover stays available until it is resolved.
    assert _run_phase(venue)["phase"] == "needs-recovery" and _run_phase(venue)["residual_inventory"]["status"] == "open"
    blocked = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any(c["check"].startswith("no unfinished conformance run") and not c["ok"] for c in blocked.checks)
    again = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not any(c["check"].startswith("recovery: an unfinished conformance run") for c in again.checks) and not again.ok
    sold = await _run(_args(venue, "--recover", "--confirm-live", "--sell-residual", "--max-order-notional", "50", "--max-slippage", "0.01"))
    assert sold.ok, _failed(sold)
    assert _run_phase(venue)["phase"] == "recovered" and _run_phase(venue)["residual_inventory"]["status"] in ("zero", "dust")
    final = await _run(_args(venue, "--recover", "--confirm-live"))
    assert any(c["check"].startswith("recovery: an unfinished conformance run") and not c["ok"] for c in final.checks)


async def test_an_unfinished_run_in_the_ledger_blocks_a_new_live_run(venue):
    from persistence.ledger import Ledger

    ledger = Ledger(venue.ledger_path)
    ledger.set_meta(kc.RUN_STATE_KEY, '{"run_id": "x", "phase": "live", "orders": {}, "started": "2026-01-01T00:00:00+00:00", "symbol": "BTCUSD"}')
    ledger.close()
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not _real_orders(venue) and any(c["check"].startswith("no unfinished conformance run") and not c["ok"] for c in report.checks)


def test_the_report_is_on_disk_after_every_check(tmp_path):
    report = kc.Report("BTCUSD", "SIMULATED", "", "", {})
    report.autosave = tmp_path / "r.json"
    report.check("first", True)
    assert json.loads(report.autosave.read_text())["checks"][0]["check"] == "first"
    report.check("second", False)
    assert len(json.loads(report.autosave.read_text())["checks"]) == 2


# ----------------------------------------------------- Rev.2.5.2 review findings
def _seed_unfinished_run(venue, *, authorised: bool, legacy: bool = False, expires_in: float = -30.0) -> str:
    """A run record left by a killed process: one submit journaled, and (if
    ``authorised``) the adapter's durable send authorisation for it."""
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal as D

    from core.constants import OrderSide, OrderType, TimeInForce
    from execution.exchange.base import VenueCapabilities
    from execution.fencing import OwnershipManager
    from execution.order_state import ManagedOrder
    from persistence.ledger import Ledger

    cid = "conf-unresolved-1"
    ledger = Ledger(venue.ledger_path)
    caps = VenueCapabilities(venue="kraken", enforces_request_deadline=True, max_request_deadline_seconds=58.0, activity_audit=True,
                             history_visibility_seconds=10, history_retention_seconds=None, max_clock_skew_seconds=2.0)
    fence = OwnershipManager(ledger, caps, clock=lambda: datetime.now(timezone.utc))
    fence.acquire()
    order = ManagedOrder(cid, "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("0.0001"), "conformance:r1:rest", limit_price=D("1000"),
                         time_in_force=TimeInForce.GTC)
    dispatch = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=datetime.now(timezone.utc) + timedelta(seconds=expires_in),
                                     detail={} if legacy else {"send_authorization": "ledger"})
    if authorised:
        ledger.authorize_dispatch_send(dispatch)
    names = {"ZUSD": "USD", "XXBT": "BTC", "XETH": "ETH"}  # the fake's Kraken asset ids, as the client reports them
    start_balances = {names.get(a, a): str(v) for a, v in venue.balances.items() if v}
    ledger.set_meta(kc.RUN_STATE_KEY, json.dumps({"run_id": "r1", "phase": "live", "orders": {"rest": cid}, "start_balances": start_balances,
                                                   "started": (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat(), "symbol": "BTCUSD"}))
    fence.release()
    ledger.close()
    return cid


def _run_phase(venue):
    from persistence.ledger import Ledger

    ledger = Ledger(venue.ledger_path)
    try:
        return json.loads(ledger.get_meta(kc.RUN_STATE_KEY))
    finally:
        ledger.close()


async def test_recovery_never_marks_a_run_recovered_while_an_order_is_unresolved(venue):
    """Review finding 4: the request was authorised (it may have reached Kraken) but the venue
    has no record of it: UNKNOWN. The run stays needs-recovery and --recover stays usable."""
    _seed_unfinished_run(venue, authorised=True)
    first = await _run(_args(venue, "--recover", "--confirm-live"))
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and any(p.startswith("rest not terminal") for p in state["unresolved"]) and not first.ok
    assert "recovery_incomplete" in first.observations
    second = await _run(_args(venue, "--recover", "--confirm-live"))  # re-runnable, not refused
    assert not any(c["check"].startswith("recovery: an unfinished conformance run") and not c["ok"] for c in second.checks)
    assert _run_phase(venue)["recovery_attempts"] == 2
    blocked = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not _real_orders(venue) and any(c["check"].startswith("no unfinished conformance run") and not c["ok"] for c in blocked.checks)


async def test_recovery_proves_a_never_authorised_request_never_left(venue):
    """The durable send authorisation is written before signing: without it, the current
    owner knows the request was never signed - recovery concludes it (order REJECTED,
    dispatch sent=False), so the account ledger is clean and a new run is not blocked
    (review N1: it used to stay pending with an open dispatch - a new dead end)."""
    from persistence.ledger import Ledger

    cid = _seed_unfinished_run(venue, authorised=False)
    report = await _run(_args(venue, "--recover", "--confirm-live"))
    assert any(c["check"].startswith("recovery: rest order never left this host") and c["ok"] for c in report.checks)
    state = _run_phase(venue)
    assert state["phase"] == "recovered" and state["residual_inventory"]["quantity"] == "0"
    assert "CancelOrder" not in [m for m, _ in venue.requests]
    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.open_dispatches() == []
        assert {o.client_order_id: o for o in ledger.load_orders()}[cid].status.value == "rejected"
    finally:
        ledger.close()
    following = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert following.ok, _failed(following)


async def test_recovery_concludes_an_unsent_request_whose_deadline_had_not_passed_at_takeover(venue):
    """The takeover reconciliation cannot conclude it yet (deadline ahead); recovery waits the
    deadline out and then concludes it with the same journal proof."""
    cid = _seed_unfinished_run(venue, authorised=False, expires_in=1.0)
    report = await _run(_args(venue, "--recover", "--confirm-live"))
    assert report.ok, _failed(report)
    assert _run_phase(venue)["phase"] == "recovered"
    from persistence.ledger import Ledger

    ledger = Ledger(venue.ledger_path)
    try:
        assert ledger.open_dispatches() == [] and {o.client_order_id: o for o in ledger.load_orders()}[cid].status.value == "rejected"
    finally:
        ledger.close()


async def test_recovery_never_trusts_absence_for_a_legacy_dispatch(venue):
    """A dispatch journaled without the ledger-authorisation marker (an older build, or an
    adapter that does not record authorisations) proves nothing by absence: possibly live."""
    _seed_unfinished_run(venue, authorised=False, legacy=True)
    report = await _run(_args(venue, "--recover", "--confirm-live"))
    assert "legacy" in report.observations["recovery_rest_not_proven_unsent"]
    assert _run_phase(venue)["phase"] == "needs-recovery"


async def test_recovery_with_incomplete_activity_stays_needs_recovery(venue, monkeypatch):
    """Kills the mutation that drops 'or not activity.complete'."""
    from execution.exchange.kraken import KrakenSpotClient

    _seed_unfinished_run(venue, authorised=False)
    real = KrakenSpotClient.account_activity

    async def incomplete(self, start, end):
        from dataclasses import replace

        return replace(await real(self, start, end), complete=False, incomplete_reason="probe: history unreadable")

    monkeypatch.setattr(KrakenSpotClient, "account_activity", incomplete)
    await _run(_args(venue, "--recover", "--confirm-live"))
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and any("probe: history unreadable" in p for p in state["unresolved"])


async def test_a_session_that_fails_to_open_releases_the_account(venue, monkeypatch):
    """Review N6: the lock, lease and ledger are released if restore/reconciliation fails."""
    from execution.order_manager import OrderManager

    def broken(self):
        raise RuntimeError("probe: unreadable journal")

    real_restore = OrderManager.restore
    monkeypatch.setattr(OrderManager, "restore", broken)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert any(c["check"] == "account ledger restored and journal reconciled" and not c["ok"] for c in report.checks)
    monkeypatch.setattr(OrderManager, "restore", real_restore)  # (undo() would also drop the fixture's credentials)
    from execution.account_lock import AccountLock

    AccountLock("kraken:" + SIM_ACCOUNT).acquire().release()  # free again
    assert (await _run(_args(venue, "--live", "--confirm-live", *LIMITS))).ok


async def test_a_dead_lease_renewer_stops_every_further_risk_order(venue, monkeypatch):
    """Review finding 10: a renewer failure is recorded and stops dispatch; it is never silent.
    (Cleanup still runs while the current lease is valid - assert_owner is checked per request.)"""
    from execution.fencing import OwnershipManager

    def broken(self):
        raise RuntimeError("ledger unwritable")

    monkeypatch.setattr(kc, "LEASE_RENEW_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(OwnershipManager, "renew_if_due", broken)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert not [o for o in _real_orders(venue) if o["ordertype"].startswith("stop") or o.get("timeinforce") == "GTC"]  # no stop, no resting order
    assert any("ownership lease healthy before dispatch" in c["check"] and not c["ok"] and "ledger unwritable" in c["error"] for c in report.checks)
    assert not report.ok


async def test_another_holder_of_the_venue_account_blocks_the_run(venue, tmp_path):
    """Review finding 3: exclusivity is per venue account - a different ledger file does not help."""

    from execution.account_lock import AccountLock

    lock = AccountLock("kraken:" + SIM_ACCOUNT).acquire()  # e.g. another key of the same account, another ledger
    try:
        report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    finally:
        lock.release()
    assert not _real_orders(venue)
    assert any(c["check"].startswith("venue account held exclusively") and not c["ok"] for c in report.checks)


async def test_session_turnover_is_checked_against_the_session_cap(venue):
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    turnover = [c for c in report.checks if c["check"].startswith("session turnover within --max-session-notional")]
    assert turnover and all(c["ok"] for c in turnover)
