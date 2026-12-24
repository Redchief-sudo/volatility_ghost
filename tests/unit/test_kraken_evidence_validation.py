"""Rev.2.5 remediation: Kraken venue-evidence validation (audit K25-03, -06,
-07, -12, -15). Malformed, incomplete or contradictory venue answers are never
turned into authoritative state. Evidence class: SIMULATED."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

import aiohttp
import pytest

from core.constants import OrderSide, OrderStatus
from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient, MalformedVenueData
from execution.order_state import Fill
from portfolio.accounting import Instrument, Portfolio
from tests.fixtures.fake_kraken import API_KEY, SECRET, FakeKraken, ALLOW_ALL, SIM_RATE

GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
async def venue():
    fake = FakeKraken()
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


@pytest.fixture
async def client(venue):
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        yield KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS, request_timeout=2), venue.base, dispatch_authority=ALLOW_ALL)


def deadline(seconds: float = 20) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


def window():
    return datetime.now(timezone.utc) - timedelta(seconds=1)


# ------------------------------------------------------------- K25-03
@pytest.mark.parametrize("result", [
    {"ZUSD": {"balance": "abc", "hold_trade": "x"}},
    {"ZUSD": {"balance": "100"}},
    {"ZUSD": {"hold_trade": "0"}},
    {"ZUSD": {"balance": "NaN", "hold_trade": "0"}},
    {"ZUSD": {"balance": "Infinity", "hold_trade": "0"}},
    {"ZUSD": {"balance": "-1", "hold_trade": "0"}},
    {"ZUSD": {"balance": "10", "hold_trade": "11"}},
    {"ZUSD": {"balance": True, "hold_trade": "0"}},
    {"ZUSD": {"balance": None, "hold_trade": "0"}},
    {"ZUSD": "100"},
    {"XXBT": {"balance": "1", "hold_trade": "0"}, "XBT": {"balance": "1", "hold_trade": "0"}},
    [],
])
async def test_malformed_balances_are_rejected_never_zeroed(client, result):
    with pytest.raises(MalformedVenueData):
        client._balances(result)


async def test_malformed_balances_fail_the_balance_call_and_make_activity_incomplete(venue, client):
    venue.rewrite["BalanceEx"] = lambda r: {"error": [], "result": {"ZUSD": {"balance": "100"}}}
    with pytest.raises(MalformedVenueData):
        await client.get_balance_detail()
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete and "BalanceEx" in activity.incomplete_reason and activity.balances == {}


async def test_well_formed_balances_still_parse(client):
    parsed = client._balances({"ZUSD": {"balance": "100.5", "hold_trade": "0.5"}, "XXBT.F": {"balance": "bad"}, "XETH": {"balance": "0", "hold_trade": "0"}})
    assert parsed == {"USD": parsed["USD"]} and (parsed["USD"].free, parsed["USD"].locked) == (D("100.0"), D("0.5"))


# ------------------------------------------------------------- K25-06
@pytest.mark.parametrize("payload", [
    {"error": ["EOrder:Insufficient funds"], "result": {"txid": ["OABC"]}},  # error with acceptance evidence
    {"error": ["EOrder:Duplicate cl_ord_id"]},  # undocumented: a prior order may exist
    {"error": ["EOrder:Insufficient funds", "EGeneral:Something new"]},
    {"error": ["EOrder:Insufficient funds"], "unexpected": 1},
    {"error": [], "result": {"txid": ["O1", "O2"]}},
    {"error": [], "result": {"txid": "O1"}},
    {"error": [], "result": {}},
])
async def test_contradictory_or_unrecognised_submit_answers_are_unknown(venue, client, payload):
    venue.rewrite["AddOrder"] = lambda r: payload
    result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-x", expires_at=deadline())
    assert result.status is OrderStatus.UNKNOWN, result


@pytest.mark.parametrize("error", ["EOrder:Insufficient funds", "EOrder:Order minimum not met", "EGeneral:Invalid arguments:volume", "EAPI:Invalid nonce"])
async def test_documented_pre_acceptance_errors_alone_are_definitive(venue, client, error):
    venue.rewrite["AddOrder"] = lambda r: {"error": [error]}
    assert (await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-r", expires_at=deadline())).status is OrderStatus.REJECTED


# ------------------------------------------------------------- K25-07
@pytest.mark.parametrize("method", ["TradesHistory", "Ledgers", "ClosedOrders"])
@pytest.mark.parametrize("answer", [
    lambda key: {"error": [], "result": {key: {}}},  # no completeness metadata at all
    lambda key: {"error": [], "result": {key: {}, "count": 3}},  # counted records missing
    lambda key: {"error": [], "result": {key: {}, "count": "0"}},  # count of the wrong type
    lambda key: {"error": [], "result": {key: {}, "count": 0, "cursor": "next"}},  # malformed cursor
])
async def test_history_without_completeness_evidence_is_incomplete(venue, client, method, answer):
    key = {"TradesHistory": "trades", "Ledgers": "ledger", "ClosedOrders": "closed"}[method]
    venue.rewrite[method] = lambda r: answer(key)
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete and method in activity.incomplete_reason and not activity.trades and not activity.order_history


@pytest.mark.parametrize("delta", [1, -1])
async def test_cursor_pages_must_hold_exactly_the_counted_records(venue, client, delta):
    """Documented: count only comes without with_cursor. A record that appears
    or vanishes between the counted request and the cursor pages (visibility
    lag, venue fault) is incompleteness, in either direction."""
    start = window()
    for i in range(55):
        await client.place_market_order("BTCUSD", "BUY" if i % 2 == 0 else "SELL", "0.0001", f"c{i}", expires_at=deadline())

    def counted(r):
        return {"error": [], "result": {**r, "count": r["count"] + delta}} if r.get("count") else {"error": [], "result": r}

    venue.rewrite["TradesHistory"] = counted
    activity = await client.account_activity(start, datetime.now(timezone.utc))
    assert not activity.complete and "TradesHistory" in activity.incomplete_reason


@pytest.mark.parametrize("method", ["TradesHistory", "Ledgers", "ClosedOrders"])
async def test_documented_cursor_mode_count_is_never_used_as_completeness(venue, client, method):
    """Kraken returns count 0 (Ledgers: null) whenever with_cursor is set; a
    non-empty history must still be complete via the counted request."""
    start = window()
    for i in range(3):
        await client.place_market_order("BTCUSD", "BUY" if i % 2 == 0 else "SELL", "0.0001", f"d{i}", expires_at=deadline())
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert activity.complete, activity.incomplete_reason
    cursor_pages = [p for m, p in venue.requests if m == method and p.get("with_cursor") == "true"]
    assert cursor_pages and len(activity.trades) == 3


async def test_unlimited_open_orders_must_be_one_complete_object(venue, client):
    venue.rewrite["OpenOrders"] = lambda r: {"error": [], "result": {"orders": {}}}
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete and "OpenOrders" in activity.incomplete_reason


# ------------------------------------------------------------- K25-12
def test_rebate_fill_is_accepted_and_credits_the_fee_asset():
    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rebate = Fill("f", "c", "BTCUSD", OrderSide.BUY, D("1"), D("100"), D("-0.02"), "USD", "maker", t0, cost=D("100"))
    book = Portfolio([Instrument.parse("BTCUSD", {"BTCUSD": ("BTC", "USD")})])
    book.deposit("USD", D("200"))
    book.apply_fill(rebate)
    assert book.balances["USD"] == D("100.02") and book.balances["BTC"] == D("1")
    with pytest.raises(ValueError):
        Fill("f", "c", "BTCUSD", OrderSide.BUY, D("1"), D("100"), D("NaN"), "USD", "maker", t0)


async def test_rebated_trade_is_kept_with_its_ledger_credit(venue, client):
    start = window()
    await client.place_market_order("BTCUSD", "BUY", "0.001", "c-reb", expires_at=deadline())
    trade_id, trade = next(iter(venue.trades.items()))
    fee = D(trade["fee"])
    trade["fee"] = str(-fee)
    for entry in venue.ledger.values():
        if entry["refid"] == trade_id and D(entry["fee"]) != 0:
            entry["fee"] = str(-fee)
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert activity.complete, activity.incomplete_reason
    assert activity.trades[0].fee == -fee and any(m.kind == "fee" and m.amount == fee for m in activity.movements)


# ------------------------------------------------------------- K25-15
async def test_normalised_order_keeps_the_raw_venue_record(client):
    result = await client.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-raw", expires_at=deadline())
    assert result.raw["venue"] == "kraken" and result.raw["txid"] == result.exchange_order_id
    assert result.raw["order"]["status"] == "open" and result.raw["order"]["cl_ord_id"]


# ------------------------------------------- K25-03 class: order / trade / ledger records
@pytest.mark.parametrize("mutate", [
    lambda o: o.update(cost="garbage"),
    lambda o: o.update(vol_exec="1"),  # more than vol
    lambda o: o.update(fee="NaN"),
    lambda o: o.update(fee="-1E+9"),  # a "rebate" larger than the cost
    lambda o: o.update(cost="0"),  # executed with no cost
    lambda o: o.update(status="mystery"),
    lambda o: o.pop("vol_exec"),
    lambda o: o.pop("closetm"),
    lambda o: o["descr"].update(type="borrow"),
])
async def test_malformed_order_record_is_unknown_with_no_economic_fields(venue, client, mutate):
    placed = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-o", expires_at=deadline())
    assert placed.status is OrderStatus.FILLED
    mutate(venue.orders[placed.exchange_order_id])
    state = await client.get_order("BTCUSD", "c-o")
    assert state.status is OrderStatus.UNKNOWN and "malformed" in state.reason
    assert state.average_price is None and state.cumulative_fee is None and not state.filled_quantity
    assert state.raw["order"]  # the bad record is preserved for forensics


@pytest.mark.parametrize("method,mutate", [
    ("TradesHistory", lambda r: r[0][1].update(cost="Infinity")),
    ("TradesHistory", lambda r: r[0][1].update(fee="-1E+9")),
    ("TradesHistory", lambda r: r[0][1].update(cost="999")),  # not the rounding of vol x price
    ("TradesHistory", lambda r: r[0][1].update(price="NaN")),
    ("Ledgers", lambda r: r[0][1].update(amount="Infinity")),
    ("Ledgers", lambda r: r[0][1].pop("fee")),
])
async def test_malformed_trade_or_ledger_record_makes_activity_incomplete(venue, client, method, mutate):
    start = window()
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-t", expires_at=deadline())
    venue.corrupt[method] = mutate
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "could not be parsed" in activity.incomplete_reason


async def test_documented_market_mode_rejections_are_definitive(venue, client):
    venue.rewrite["AddOrder"] = lambda r: {"error": ["EService:Market in cancel_only mode"]}
    assert (await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-m", expires_at=deadline())).status is OrderStatus.REJECTED


# ------------------------------------------- completeness sub-checks (round-2 review: untested)
async def test_counted_record_missing_from_the_cursor_pages_is_incomplete(venue, client):
    start = window()
    for i in range(3):
        await client.place_market_order("BTCUSD", "BUY" if i % 2 == 0 else "SELL", "0.0001", f"m{i}", expires_at=deadline())

    def swap(r):
        if r.get("count"):  # the counted request: replace one record id, same count
            first = next(iter(r["trades"]))
            r["trades"]["TPHANTOM"] = r["trades"].pop(first)
        return {"error": [], "result": r}

    venue.rewrite["TradesHistory"] = swap
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "absent from the cursor pages" in activity.incomplete_reason


@pytest.mark.parametrize("cursor", [{"next": "abc"}, {"next": None}, "abc"])
async def test_open_orders_answer_with_any_cursor_is_incomplete(venue, client, cursor):
    venue.rewrite["OpenOrders"] = lambda r: {"error": [], "result": {**r, "cursor": cursor}}
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete and "OpenOrders" in activity.incomplete_reason


@pytest.mark.parametrize("cursor", ["abc", 5])
async def test_malformed_history_cursor_is_incomplete_not_a_crash(venue, client, cursor):
    venue.rewrite["Ledgers"] = lambda r: {"error": [], "result": {**r, "cursor": cursor}} if r.get("count") is None else {"error": [], "result": r}
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete


# ------------------------------------------- contradictory records (round-2 review)
async def test_limit_order_executed_through_its_limit_is_malformed(venue, client):
    placed = await client.place_limit_order("BTCUSD", "BUY", "0.001", "43300.0", "c-thru", "IOC", expires_at=deadline())
    assert placed.status is OrderStatus.FILLED
    venue.orders[placed.exchange_order_id]["cost"] = "400"  # 0.001 at 400000 > limit 43300
    assert (await client.get_order("BTCUSD", "c-thru")).status is OrderStatus.UNKNOWN


async def test_trade_contradicting_its_order_side_is_not_evidence(venue, client):
    start = window()
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-side", expires_at=deadline())
    venue.corrupt["TradesHistory"] = lambda records: records[0][1].update(type="sell")
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "could not be parsed" in activity.incomplete_reason


def test_consolidated_low_price_trade_within_price_rounding_is_accepted(client):
    from execution.exchange.kraken import KrakenPair

    shib = KrakenPair("SHIBUSD", "SHIBUSD", "SHIBUSD", "SHIB/USD", "SHIB", "ZUSD", "SHIB", "USD", "online", 8, 0, 5)
    client.instruments.pairs["SHIBUSD"] = shib
    client.instruments.by_name["SHIBUSD"] = shib
    trade = {"pair": "SHIBUSD", "type": "buy", "maker": False, "cost": "30.05", "vol": "3000000", "price": "0.00001002", "fee": "0.12", "time": 1.7e9, "ordertxid": "O"}
    assert client._trade("T", trade, {}) is not None


async def test_trade_on_a_different_pair_than_its_order_is_not_evidence(venue, client):
    start = window()
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-pair", expires_at=deadline())
    venue.corrupt["TradesHistory"] = lambda records: records[0][1].update(pair="XETHZUSD")
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "could not be parsed" in activity.incomplete_reason


# ------------------------------------------------ Rev.2.5.2: K251-03 / -04 / -08
async def test_a_record_that_changes_between_reads_is_contradictory(venue, client):
    """K251-03: same trade id, different price, between the counted read and the cursor pages."""
    start = window()
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-k3", expires_at=deadline())

    def mutate_counted(r):
        if r.get("count"):
            first = next(iter(r["trades"]))
            r["trades"][first] = {**r["trades"][first], "price": "200"}
        return {"error": [], "result": r}

    venue.rewrite["TradesHistory"] = mutate_counted
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "changed between reads" in activity.incomplete_reason


@pytest.mark.parametrize("payload", [
    {"result": {"txid": ["OABC"]}},  # no error field at all
    {"error": "EOrder:Insufficient funds"},  # error not a list
    {"error": [1], "result": {}},  # error entries not strings
    {"error": None, "result": {"txid": ["OABC"]}},
])
async def test_a_malformed_envelope_is_never_read_as_no_errors(venue, client, payload):
    """K251-08."""
    venue.rewrite["AddOrder"] = lambda r: payload
    result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-env", expires_at=deadline())
    assert result.status is OrderStatus.UNKNOWN
    venue.rewrite["BalanceEx"] = lambda r: {"result": r}
    with pytest.raises(ConnectionError):
        await client.get_balance_detail()
    venue.rewrite["Ledgers"] = lambda r: {"result": r}
    activity = await client.account_activity(window(), datetime.now(timezone.utc))
    assert not activity.complete


async def test_signed_requests_never_follow_a_redirect(venue):
    """K251-04 (the auditor's repro): a 307 to a second server must not carry the key,
    signature or body anywhere."""
    from aiohttp import web

    from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
    from tests.fixtures.fake_kraken import ALLOW_ALL, API_KEY, SECRET, SIM_RATE

    received = []

    async def capture(request):
        received.append((dict(request.headers), await request.text()))
        return web.json_response({"error": [], "result": {"txid": ["OEVIL"]}})

    target = web.Application()
    target.router.add_route("*", "/{tail:.*}", capture)
    target_runner = web.AppRunner(target)
    await target_runner.setup()
    target_site = web.TCPSite(target_runner, "127.0.0.1", 0)
    await target_site.start()
    target_port = target_site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

    async def redirect(request):
        raise web.HTTPTemporaryRedirect(f"http://127.0.0.1:{target_port}{request.path}")

    venue.app.router._frozen = False  # type: ignore[attr-defined]
    original = venue._private

    async def maybe_redirect(request):
        if request.match_info["method"] in ("AddOrder", "BalanceEx"):
            return await redirect(request)
        return await original(request)

    venue._private = maybe_redirect  # type: ignore[method-assign]
    for route in venue.app.router.routes():
        if getattr(route.resource, "canonical", "") == "/0/private/{method}":
            route._handler = maybe_redirect  # type: ignore[attr-defined]
    try:
        async with aiohttp.ClientSession() as session:
            instruments = await KrakenInstrumentMap.fetch(session, venue.base)
            client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base,
                                      dispatch_authority=ALLOW_ALL)
            result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-redir", expires_at=deadline())
            with pytest.raises(ConnectionError):
                await client.get_balance_detail()
        assert result.status is OrderStatus.UNKNOWN and "redirect" in result.reason
        assert received == []  # nothing - no key, no signature, no body - reached the redirect target
    finally:
        await target_runner.cleanup()


@pytest.mark.parametrize("url", ["https://kraken.example.com", "https://api.kraken.com.evil.com", "http://user:pw@127.0.0.1:1",
                                 "https://api.kraken.com/proxy", "ftp://127.0.0.1", "http://10.0.0.5:8080"])
async def test_credentials_are_only_ever_bound_to_kraken_or_loopback(url):
    from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
    from tests.fixtures.fake_kraken import API_KEY, SECRET

    async with aiohttp.ClientSession() as session:
        with pytest.raises(ValueError, match="neither"):
            KrakenSpotClient(session, API_KEY, SECRET, KrakenInstrumentMap({}), KrakenSettings(account_history_start=GENESIS), url)
