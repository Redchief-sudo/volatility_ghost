"""Rev.2.5.2 independent-review findings on the execution-authority boundary.

* Reservations: a market or stop-market buy has no venue-enforced price
  limit and is never covered; a sell is bounded by reserved quantity.
* The verdict is on the exact signed body: plain decimals only (a "+" price
  is a Kraken offset), canonical keys only, fixed keys win over parameters.
* One send per journaled dispatch, durable in the ledger across clients.
* Account-level exclusivity (not per ledger file).
* Unsent requests are journaled ``sent=False``.
* The signed transport reaches allowlisted endpoints only.
* Each authority check has its own test (token, concluded, cancel venue/account).

Evidence class: SIMULATED (loopback fake venue)."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

import aiohttp
import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.account_lock import AccountLocked
from execution.exchange.kraken import (
    JournalAuthority,
    KrakenInstrumentMap,
    KrakenSettings,
    KrakenSpotClient,
    _Response,
    check_order_body,
)
from execution.intent import OrderIntent, Reservation
from execution.order_manager import OrderManager
from execution.order_state import ManagedOrder
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import API_KEY, SECRET, SIM_RATE, FakeKraken
from tests.fixtures.fencing import owned

FEE = D("0.004")  # the fake account's TradeVolume rate (taker; maker 0.0025)
GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)
now = lambda: datetime.now(timezone.utc)  # noqa: E731


@pytest.fixture
async def venue():
    fake = FakeKraken()
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


@pytest.fixture
async def http():
    async with aiohttp.ClientSession() as session:
        yield session


async def _client(http, venue) -> KrakenSpotClient:
    instruments = await KrakenInstrumentMap.fetch(http, venue.base)
    return KrakenSpotClient(http, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)


@pytest.fixture
async def setup(venue, http, tmp_path):
    client = await _client(http, venue)
    ledger = Ledger(tmp_path / "l.db")
    fence = owned(ledger, client, now)
    manager = OrderManager(client, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    yield client, ledger, fence, manager
    client.release_account()
    ledger.close()


def _journal(ledger, fence, client, *, cid="c-1", qty="0.0001", limit="40000", trigger=None, side="buy", order_type="limit",
             tif="GTC", reservation=None):
    exp = now() + timedelta(seconds=20)
    order = ManagedOrder(cid, "BTCUSD", OrderSide(side), OrderType(order_type), D(qty), "t",
                         limit_price=D(limit) if limit else None, trigger_price=D(trigger) if trigger else None, time_in_force=TimeInForce(tif))
    intent = OrderIntent.build(venue="kraken", account=client.account_id(), symbol="BTCUSD", side=side, order_type=order_type, quantity=D(qty),
                               limit_price=D(limit) if limit else None, trigger_price=D(trigger) if trigger else None, time_in_force=tif,
                               client_order_id=cid, expires_at=exp)
    reservation = reservation or Reservation.build("t", D("10"), max_fee_rate=FEE, max_quantity=D(qty) * (1 + FEE) if side == "sell" else None)
    dispatch_id = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=exp,
                                        detail={"order_intent": intent.canonical(), "reservation": reservation.canonical()})
    return exp, dispatch_id


def _sent(venue):
    return [p for m, p in venue.requests if m == "AddOrder" and p.get("validate") != "true"]


def _sent_flags(ledger):
    rows = ledger._conn.execute("SELECT detail FROM dispatch_events WHERE phase='end' ORDER BY id").fetchall()
    return [json.loads(r["detail"])["sent"] for r in rows]


# ------------------------------------------------------------ reservations
@pytest.mark.parametrize("order_type,trigger,limit", [("market", None, None), ("stop_market", "45000", None)])
async def test_a_buy_without_a_venue_enforced_limit_is_never_covered(venue, setup, order_type, trigger, limit):
    """Review finding 1: the auditor's repro covered a market buy with a $0.01 'price bound'."""
    client, ledger, fence, manager = setup
    tif = "GTC"
    exp, _ = _journal(ledger, fence, client, order_type=order_type, trigger=trigger, limit=limit, tif=tif,
                      reservation=Reservation.build("t", D("1000000"), max_fee_rate=FEE, price_bound=D("0.01")))
    if order_type == "market":
        result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-1", expires_at=exp)
    else:
        result = await client.place_stop_order("BTCUSD", "BUY", "0.0001", trigger, "c-1", expires_at=exp)
    assert result.status is OrderStatus.REJECTED and result.not_sent and "unbounded" in result.reason
    assert not _sent(venue)


async def test_order_manager_refuses_an_uncovered_order_before_journaling(setup):
    client, ledger, fence, manager = setup
    with pytest.raises(ValueError, match="unbounded"):
        await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.MARKET, intent="t",
                             reservation=Reservation.build("t", D("5"), max_fee_rate=FEE, price_bound=D("0.01")))
    assert ledger.open_dispatches() == [] and not manager.orders


async def test_a_sell_is_bounded_by_its_reserved_quantity(venue, setup):
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client, side="sell", qty="0.0002", reservation=Reservation.build("t", D("10"), max_fee_rate=FEE, max_quantity=D("0.0001")))
    result = await client.place_limit_order("BTCUSD", "SELL", "0.0002", "40000", "c-1", "GTC", expires_at=exp)
    assert result.not_sent and "exceeds the reserved 0.0001" in result.reason and not _sent(venue)
    exp, _ = _journal(ledger, fence, client, cid="c-2", side="sell", qty="0.0001")
    ok = await client.place_limit_order("BTCUSD", "SELL", "0.0001", "40000", "c-2", "GTC", expires_at=exp)
    assert not ok.not_sent and len(_sent(venue)) == 1  # sent (the fake account then answers on its funds)


def test_reservation_coverage_rules():
    base = dict(venue="kraken", account="a", symbol="BTCUSD", client_order_id="c", expires_at=GENESIS, time_in_force="GTC")
    buy_limit = OrderIntent.build(**base, side="buy", order_type="limit", quantity="2", limit_price="3", trigger_price=None)
    stop_limit_buy = OrderIntent.build(**base, side="buy", order_type="stop_limit", quantity="2", limit_price="3", trigger_price="2")
    assert Reservation.build("t", D("6"), max_fee_rate=D("0")).covers(buy_limit) is None
    assert "exceeds" in Reservation.build("t", D("5.99"), max_fee_rate=D("0")).covers(buy_limit)
    assert Reservation.build("t", D("6"), max_fee_rate=D("0")).covers(stop_limit_buy) is None
    sell = OrderIntent.build(**base, side="sell", order_type="market", quantity="2", limit_price=None, trigger_price=None)
    assert "reserved by quantity" in Reservation.build("t", D("6"), max_fee_rate=D("0")).covers(sell)
    assert Reservation.build("t", D("6"), max_fee_rate=D("0"), max_quantity=D("2")).covers(sell) is None
    # K252-EXT-06: fee-inclusive. A buy of notional 6 at a 0.4% fee can consume 6.024 cash;
    # a sell of 2 can consume 2.008 base if the fee is charged in base.
    assert "worst-case cash 6.024" in Reservation.build("t", D("6"), max_fee_rate=D("0.004")).covers(buy_limit)
    assert Reservation.build("t", D("6.024"), max_fee_rate=D("0.004")).covers(buy_limit) is None
    assert "exceeds the reserved 2" in Reservation.build("t", D("6"), max_fee_rate=D("0.004"), max_quantity=D("2")).covers(sell)
    assert Reservation.build("t", D("6"), max_fee_rate=D("0.004"), max_quantity=D("2.008")).covers(sell) is None
    assert "no max_fee_rate" in Reservation("t", "6").covers(buy_limit)  # a journaled reservation without a fee rate covers nothing


# ----------------------------------------------------------- exact body
@pytest.mark.parametrize("params,needle", [
    ({"price": "+40000"}, "plain positive decimal"),  # Kraken: offset from the last trade
    ({"price": "-1"}, "plain positive decimal"),
    ({"price": "4e4"}, "plain positive decimal"),
    ({"volume": "0.0001 "}, "plain positive decimal"),
    ({"price": "0"}, "plain positive decimal"),
    ({"leverage": "5"}, "unexpected ['leverage']"),
    ({"close[ordertype]": "limit"}, "unexpected ['close[ordertype]']"),
    ({"reduce_only": "true"}, "unexpected ['reduce_only']"),
    ({"timeinforce": "GTD"}, "time in force"),
])
async def test_a_non_canonical_body_is_never_signed(venue, setup, params, needle):
    """Review finding 2: the authority must judge the exact request, not a projection of it."""
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    body = {"type": "buy", "ordertype": "limit", "volume": "0.0001", "price": "40000", "timeinforce": "GTC", **params}
    result = await client._add("BTCUSD", "c-1", body, exp)
    assert result.status is OrderStatus.REJECTED and result.not_sent and needle in result.reason
    assert not _sent(venue)


async def test_fixed_keys_win_over_caller_parameters(venue, setup):
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    body = {"type": "buy", "ordertype": "limit", "volume": "0.0001", "price": "40000", "timeinforce": "GTC",
            "pair": "ETHUSD", "cl_ord_id": "someone-elses", "oflags": "post"}
    result = await client._add("BTCUSD", "c-1", body, exp)
    assert result.status is OrderStatus.ACCEPTED
    (sent,) = _sent(venue)
    assert sent["pair"] == "XBTUSD" and sent["oflags"] == "fciq" and sent["cl_ord_id"] != "someone-elses"


async def test_the_signed_body_is_the_canonical_rendering_of_the_journaled_intent(venue, setup):
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    result = await client.place_limit_order("BTCUSD", "BUY", "0.00010", "40000.00", "c-1", "GTC", expires_at=exp)
    assert result.status is OrderStatus.ACCEPTED
    (sent,) = _sent(venue)
    assert sent["volume"] == "0.0001" and sent["price"] == "40000"


async def test_the_verdict_is_taken_on_the_bytes_actually_encoded(venue, setup):
    """Even a body altered after construction (the transport's own copy) is re-judged."""
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    authority = client.dispatch_authority
    body = client._order_body("BTCUSD", "c-1", {"type": "buy", "ordertype": "limit", "volume": "0.0001", "price": "40000", "timeinforce": "GTC"}, exp)
    assert isinstance(body, dict)
    tampered = {**body, "price": "+40000"}

    def approve(sent):
        try:
            intent = client._intent_from_body("c-1", sent)
        except ValueError as exc:
            return str(exc)
        return authority.authorize_submit(intent)

    response = await client._private("/0/private/AddOrder", tampered, authorize=approve)
    assert response.not_sent and not _sent(venue)


def test_check_order_body_accepts_only_the_adapters_own_shapes():
    good = {"type": "buy", "ordertype": "stop-loss-limit", "volume": "1", "price": "2", "price2": "1.5", "trigger": "last", "timeinforce": "GTC",
            "pair": "XBTUSD", "cl_ord_id": "x", "oflags": "fciq", "deadline": "2026-01-01T00:00:00.000Z"}
    assert check_order_body(good) is None
    assert "trigger" in check_order_body({**good, "trigger": "index"})
    assert "oflags" in check_order_body({**good, "oflags": "fciq,post"})
    assert "IOC" in check_order_body({**good, "timeinforce": "IOC"})
    assert "missing ['price2']" in check_order_body({k: v for k, v in good.items() if k != "price2"})
    assert "order type" in check_order_body({**good, "ordertype": "take-profit"})


# ------------------------------------------------------ transport allowlist
@pytest.mark.parametrize("path,params,needle", [
    ("/0/private/CancelOrder", {"cl_ord_id": "x"}, "needs an execution-authority verdict"),
    ("/0/private/CancelAll", {}, "not an endpoint"),
    ("/0/private/Withdraw", {"asset": "XBT"}, "not an endpoint"),
    ("/0/private/AddOrder", {"type": "buy", "ordertype": "market", "volume": "1", "pair": "XBTUSD"}, "needs an execution-authority verdict"),
    ("/0/private/AddOrder", {"type": "buy", "ordertype": "market", "volume": "1", "pair": "XBTUSD", "validate": "true", "leverage": "3"}, "not canonical"),
])
async def test_the_signed_transport_reaches_only_allowlisted_endpoints(venue, http, path, params, needle):
    """Review finding 9: a raw ``_private`` call cannot cancel, withdraw or place."""
    client = await _client(http, venue)
    response = await client._private(path, params)
    assert response.not_sent and needle in response.describe()
    assert venue.requests == [] or all(m in ("AssetPairs",) for m, _ in venue.requests)


async def test_a_canonical_validate_only_body_may_be_sent_without_an_authority(venue, http):
    client = await _client(http, venue)
    ok, answer = await client.validate_order("BTCUSD", "v-1", {"type": "buy", "ordertype": "limit", "volume": "0.0001", "price": "40000",
                                                               "timeinforce": "GTC"}, now() + timedelta(seconds=20))
    assert ok, answer
    ok, answer = await client.validate_order("BTCUSD", "v-2", {"type": "buy", "ordertype": "limit", "volume": "0.0001", "price": "+40000",
                                                               "timeinforce": "GTC"}, now() + timedelta(seconds=20))
    assert not ok and "plain positive decimal" in answer


# ------------------------------------------------------ authority checks
async def test_a_dispatch_journaled_under_another_token_is_refused(venue, setup):
    """Kills the mutation that drops the token comparison (kraken.py JournalAuthority._record)."""
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    fence.acquire()  # same process re-acquires: a newer token, the old journal record remains open
    fence.mark_reconciled()
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
    assert result.not_sent and "journaled under fencing token" in result.reason and not _sent(venue)


async def test_a_concluded_dispatch_authorises_nothing(venue, setup):
    """Kills the mutation that drops the open-dispatch check."""
    client, ledger, fence, manager = setup
    exp, dispatch_id = _journal(ledger, fence, client)
    ledger.end_dispatch(dispatch_id, "c-1", "submit", {"sent": False})
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
    assert result.not_sent and "the journaled submit is already concluded" in result.reason and not _sent(venue)


def test_the_ledger_records_at_most_one_send_authorisation_per_dispatch(tmp_path):
    """Second, independent layer: the ledger itself refuses a duplicate, a concluded
    dispatch, and a dispatch journaled under another fencing token."""
    from execution.exchange.base import VenueCapabilities
    from execution.fencing import OwnershipManager
    from persistence.ledger import DispatchRefused, Fenced

    ledger = Ledger(tmp_path / "x.db")
    caps = VenueCapabilities(venue="kraken", enforces_request_deadline=True, max_request_deadline_seconds=58.0, activity_audit=True,
                             history_visibility_seconds=10, history_retention_seconds=None, max_clock_skew_seconds=2.0)
    fence = OwnershipManager(ledger, caps, clock=now)
    fence.acquire()
    order = ManagedOrder("a", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("1"), "t", limit_price=D("1"))
    first = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now(), detail={})
    ledger.authorize_dispatch_send(first)
    with pytest.raises(DispatchRefused, match="already authorised"):
        ledger.authorize_dispatch_send(first)
    second = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now(), detail={})
    ledger.end_dispatch(second, "a", "submit", {"sent": False})
    with pytest.raises(DispatchRefused, match="concluded"):
        ledger.authorize_dispatch_send(second)
    third = ledger.begin_dispatch("submit", order, token=fence.token, expires_at=now(), detail={})
    fence.acquire()
    with pytest.raises(Fenced):
        ledger.authorize_dispatch_send(third)
    assert not ledger.verify_chain()["problems"]  # authorisation rows are hash-chained
    ledger.close()


@pytest.mark.parametrize("detail", [{"venue": "binance", "account": None}, {"venue": "kraken", "account": "kraken:someone-else"}])
async def test_a_cancel_journaled_for_another_venue_or_account_is_refused(venue, setup, detail):
    """Kills the mutation that drops the cancel venue/account comparison."""
    client, ledger, fence, manager = setup
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    account = detail["account"] or client.account_id()
    ledger.begin_dispatch("cancel", order, token=fence.token, expires_at=None, detail={"venue": detail["venue"], "account": account})
    result = await client.cancel_order("BTCUSD", order.client_order_id)
    assert result.not_sent and "different venue or account" in result.reason
    assert "CancelOrder" not in [m for m, _ in venue.requests]


async def test_one_send_is_durable_across_client_instances(venue, http, setup):
    """Review finding 8: a second client on the same journal cannot re-send the dispatch."""
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    assert (await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)).status is OrderStatus.ACCEPTED
    second = await _client(http, venue)
    second.dispatch_authority = JournalAuthority(ledger, fence)  # a fresh in-memory authority on the same journal
    again = await second.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
    assert again.not_sent and "already authorised a send" in again.reason and len(_sent(venue)) == 1


# ------------------------------------------------------ journal accuracy
async def test_unsent_requests_are_journaled_as_not_sent(venue, setup):
    """Review finding 7."""
    client, ledger, fence, manager = setup
    venue_down = await client._private("/0/private/CancelAll", {})
    assert venue_down.not_sent
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000"), time_in_force=TimeInForce.GTC)  # no reservation: the adapter refuses
    assert order.status is OrderStatus.REJECTED
    sent = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    assert sent.status is OrderStatus.ACCEPTED
    assert _sent_flags(ledger) == [False, True]
    assert not ledger.dispatch_send_authorized(order.client_order_id) and ledger.dispatch_send_authorized(sent.client_order_id)


# ------------------------------------------------------ account exclusivity
async def test_a_second_ledger_cannot_take_the_same_venue_account(venue, http, setup, tmp_path):
    """Review finding 3: a second ledger file for the same account used to get its own token 1."""
    client, ledger, fence, manager = setup
    other_client = await _client(http, venue)
    other = Ledger(tmp_path / "other.db")
    other_fence = owned(other, other_client, now)
    with pytest.raises(AccountLocked, match="held by another process"):
        OrderManager(other_client, other, fence=other_fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    assert other_client.dispatch_authority is None
    other.close()


async def test_a_ledger_serves_exactly_one_venue_account(venue, http, setup):
    client, ledger, fence, manager = setup
    client.release_account()
    stranger = KrakenSpotClient(http, "another-key", SECRET, client.instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
    with pytest.raises(AccountLocked, match="bound to venue account"):
        stranger.bind_dispatch_authority(ledger, fence)
    assert stranger.dispatch_authority is None


# ------------------------------------------------------ envelope
@pytest.mark.parametrize("status,payload,ok", [
    (200, {"error": [], "result": {}}, True),
    (201, {"error": [], "result": {}}, False),  # only HTTP 200 is a success
    (200, {"error": [], "result": {}, "extra": 1}, False),  # envelope must be exactly {error, result}
    (200, {"error": []}, False),
])
def test_ok_requires_http_200_and_the_exact_envelope(status, payload, ok):
    """Kills the mutations that drop the HTTP-200 / extra-key requirements of ``_Response.ok``."""
    assert _Response(status, payload, None).ok is ok


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_a_redirect_answer_is_uncertain_never_read(status):
    """Kills the mutation that drops the 3xx branch of ``_Response.uncertain``."""
    response = _Response(status, {"error": [], "result": {"txid": ["OFAKE"]}}, None)
    assert response.uncertain and not response.ok


# ------------------------------------------------------ public data integrity
@pytest.mark.parametrize("status,payload,needle", [
    (302, {"error": [], "result": {}}, "HTTP 302"),
    (200, {"error": [], "result": {}, "x": 1}, "exactly"),
    (200, {"result": {}}, "exactly"),
    (200, {"error": "EGeneral", "result": {}}, "malformed error"),
    (200, {"error": ["EQuery:Unknown asset pair"], "result": {}}, "Unknown asset pair"),
    (200, {"error": [], "result": []}, "not an object"),
    (200, None, "exactly"),
])
def test_public_answers_are_read_only_from_a_strict_envelope(status, payload, needle):
    from data.feeds.live.kraken import kraken_public_result

    with pytest.raises(ValueError, match=needle.replace("[", r"\[")):
        kraken_public_result(status, payload, "Ticker")


async def _redirecting_pair(handler):
    """(origin base URL, target hits, cleanup): the origin 302s everything to a
    target that would answer with forged data."""
    from aiohttp import web

    hits: list[str] = []

    async def target(request):
        hits.append(request.path)
        return await handler(request)

    runners = []
    async def serve(route):
        app = web.Application()
        app.router.add_route("*", "/{tail:.*}", route)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        runners.append(runner)
        return f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"  # type: ignore[union-attr]

    target_base = await serve(target)

    async def origin(request):
        raise web.HTTPFound(f"{target_base}{request.path_qs}")

    origin_base = await serve(origin)

    async def cleanup():
        for r in runners:
            await r.cleanup()

    return origin_base, hits, cleanup


async def test_order_sizing_prices_never_follow_a_redirect(http):
    """Review finding 6: the conformance tool's Ticker read (it sizes and bounds orders)."""
    from aiohttp import web

    from scripts.kraken_conformance import _best

    async def forged(request):
        return web.json_response({"error": [], "result": {"XXBTZUSD": {"b": ["1.0", "1", "1"], "a": ["1.1", "1", "1"]}}})

    base, hits, cleanup = await _redirecting_pair(forged)
    try:
        with pytest.raises(ValueError, match="HTTP 302"):
            await _best(http, base, "XBTUSD")
    finally:
        await cleanup()
    assert hits == []


async def test_ohlc_and_asset_pairs_never_follow_a_redirect(http):
    from aiohttp import web

    from data.feeds.live.kraken import fetch_ohlc
    from execution.venue_rules import fetch_public_rules

    async def forged(request):
        return web.json_response({"error": [], "result": {}})

    base, hits, cleanup = await _redirecting_pair(forged)
    try:
        with pytest.raises(ValueError, match="HTTP 302"):
            await fetch_ohlc(http, "BTCUSD", "1m", rest_base=base, pair="XBTUSD")
        with pytest.raises(ValueError, match="HTTP 302"):
            await KrakenInstrumentMap.fetch(http, base)
        with pytest.raises(ValueError, match="HTTP 302"):
            await fetch_public_rules(http, "kraken", ["BTCUSD"], base)
    finally:
        await cleanup()
    assert hits == []


async def test_a_redirected_market_data_websocket_is_refused_before_any_message(http):
    """aiohttp's ws_connect follows redirects unconditionally: the handshake is verified
    after the fact and closed before the adapter reads a single frame."""
    import asyncio

    from aiohttp import web

    from data.feeds.live.adapters import run_adapter
    from data.feeds.live.kraken import KrakenSpotAdapter

    async def forged_feed(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_str('{"channel": "heartbeat"}')
        await asyncio.sleep(0.5)
        await ws.close()
        return ws

    base, hits, cleanup = await _redirecting_pair(forged_feed)
    events: list = []

    async def emit(event):
        events.append(event)

    adapter = KrakenSpotAdapter(["BTCUSD"], "1m", emit, ws_url=base.replace("http", "ws") + "/v2")
    stop = asyncio.Event()
    task = asyncio.create_task(run_adapter(http, adapter, stop, receive_timeout=2))
    await asyncio.sleep(0.6)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    await cleanup()
    assert adapter.message_count == 0
    assert not [e for e in events if getattr(e, "status", None) == "connected"]


# ------------------------------------------------------ second review round
def _labelled(http, venue, key, instruments, label="acct-1"):
    return KrakenSpotClient(http, key, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS, account_label=label), venue.base)


async def test_two_api_keys_of_one_account_share_one_lock(venue, http, tmp_path):
    """Review N2 / finding 3: Kraken accounts hold many keys; exclusivity follows the account label."""
    instruments = await KrakenInstrumentMap.fetch(http, venue.base)
    first, second = _labelled(http, venue, API_KEY, instruments), _labelled(http, venue, "another-key-same-account", instruments)
    assert first.account_id() == second.account_id() == "kraken:acct-1"
    a, b = Ledger(tmp_path / "a.db"), Ledger(tmp_path / "b.db")
    OrderManager(first, a, fence=owned(a, first, now), clock=now, fee_asset_resolver=lambda s, side: "USD")
    with pytest.raises(AccountLocked, match="held by another process"):
        OrderManager(second, b, fence=owned(b, second, now), clock=now, fee_asset_resolver=lambda s, side: "USD")
    first.release_account()
    a.close()
    b.close()


async def test_a_key_rotation_keeps_the_ledger_and_can_cancel_its_orders(venue, http, tmp_path):
    """Review N2: the identity is the account, so a rotated key reopens the ledger and
    cancels the orders the old key placed."""
    instruments = await KrakenInstrumentMap.fetch(http, venue.base)
    old = _labelled(http, venue, API_KEY, instruments)
    ledger = Ledger(tmp_path / "l.db")
    fence = owned(ledger, old, now)
    manager = OrderManager(old, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    old.release_account()
    rotated = _labelled(http, venue, API_KEY, instruments)  # the fake venue authenticates one key; the label is what matters
    rotated.api_key = "rotated-key"  # identity no longer depends on the key
    assert rotated.account_id() == old.account_id()
    rotated.api_key = API_KEY
    manager2 = OrderManager(rotated, ledger, fence=fence, clock=now, fee_asset_resolver=lambda s, side: "USD")
    manager2.restore()
    await manager2.cancel(order.client_order_id)
    assert [m for m, _ in venue.requests].count("CancelOrder") == 1
    rotated.release_account()
    ledger.close()


def test_an_account_label_must_be_a_plain_name():
    with pytest.raises(ValueError, match="account_label"):
        KrakenSettings(account_history_start=GENESIS, account_label="../../etc")


async def test_release_account_unbinds_the_authority(venue, setup):
    """Review N5: after release the client sends nothing until re-bound (which re-takes the lock)."""
    from execution.account_lock import AccountLock

    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    client.release_account()
    holder = AccountLock(client.account_id()).acquire()
    try:
        result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
        assert result.not_sent and "no execution authority" in result.reason and not _sent(venue)
        with pytest.raises(AccountLocked):
            client.bind_dispatch_authority(ledger, fence)
    finally:
        holder.release()


async def test_a_local_rate_ban_consumes_no_send_authorisation(venue, setup):
    """Review N4: an authorisation row is written only for a request that is then signed."""
    import time

    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    client._banned_until = time.monotonic() + 60
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
    assert result.not_sent and not ledger.dispatch_send_authorized("c-1")
    client._banned_until = 0.0
    assert (await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)).status is OrderStatus.ACCEPTED


async def test_a_body_that_is_not_byte_canonical_is_refused_at_the_boundary(venue, setup, monkeypatch):
    """The final check compares encodings: '0.00010' equals the intent in value but is not its
    canonical rendering - refused (kills removal of the urlencode equality in ``approve``)."""
    client, ledger, fence, manager = setup
    exp, _ = _journal(ledger, fence, client)
    real = client._order_body

    def padded(*a, **kw):
        body = real(*a, **kw)
        return {**body, "volume": "0.00010"} if isinstance(body, dict) else body

    monkeypatch.setattr(client, "_order_body", padded)
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000", "c-1", "GTC", expires_at=exp)
    assert result.not_sent and "canonical rendering" in result.reason and not _sent(venue)
