"""Kraken Spot client on the Phase I-A venue contract, against the
protocol-level fake venue. Evidence class: SIMULATED."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

import aiohttp
import pytest

from core.constants import OrderSide, OrderStatus, OrderType
from execution.exchange.base import CapabilityUnavailable
from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient, kraken_client_id, sign
from tests.fixtures.fake_kraken import API_KEY, SECRET, FakeKraken, ALLOW_ALL, SIM_RATE

GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_signature_matches_krakens_published_example():
    secret = "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg=="
    postdata = "nonce=1616492376594&ordertype=limit&pair=XBTUSD&price=37500&type=buy&volume=1.25"
    assert sign("/0/private/AddOrder", "1616492376594", postdata, secret) == (
        "4/dpxb3iT4tp/ZCVEwSnEsLxx0bqyhLpdfOpc6fn7OR8+UClSV5n9E6aSS8MPtnRfp32bAb0nmbRn6H8ndwLUQ=="
    )


def test_client_id_is_a_deterministic_uuid_within_krakens_format():
    a = kraken_client_id("vg-open_long-BTCUSD-20261124T101500-0001")
    assert a == kraken_client_id("vg-open_long-BTCUSD-20261124T101500-0001") != kraken_client_id("other")
    assert len(a) == 36 and a.count("-") == 4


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


async def test_instruments_are_canonical(client):
    pair = client.instruments.pair("BTCUSD")
    assert (pair.symbol, pair.base, pair.quote, pair.pair_id, pair.altname) == ("BTCUSD", "BTC", "USD", "XXBTZUSD", "XBTUSD")
    assert client.instruments.pair("XBTUSD") is pair and client.instruments.asset("XXBT") == "BTC" and client.instruments.asset("ZUSD") == "USD"


async def test_capabilities_declare_deadline_and_audits(client):
    caps = client.capabilities()
    assert caps.venue == "kraken" and caps.enforces_request_deadline and caps.max_request_deadline_seconds == 58  # Kraken max 60 s less the 2 s skew margin
    assert caps.activity_audit and caps.order_history_audit


async def test_market_buy_reports_terms_and_venue_cost(venue, client):
    result = await client.place_market_order("BTCUSD", "BUY", "0.00012345", "c-mkt", expires_at=deadline())
    assert result.status is OrderStatus.FILLED and result.client_order_id == "c-mkt"
    assert (result.side, result.order_type, result.quantity, result.filled_quantity) == ("buy", OrderType.MARKET.value, D("0.00012345"), D("0.00012345"))
    assert result.fee_asset == "USD" and result.cumulative_fee > 0 and result.created_at and result.updated_at
    method, params = [r for r in venue.requests if r[0] == "AddOrder"][0]
    assert params["oflags"] == "fciq" and params["cl_ord_id"] == kraken_client_id("c-mkt") and params["deadline"].endswith("Z")
    assert venue.signature_failures == 0


@pytest.mark.parametrize("seconds", [1.0, 3.0, 59.0, 90.0])
async def test_deadline_outside_krakens_window_is_refused_locally(venue, client, seconds):
    result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-dl", expires_at=deadline(seconds))
    assert result.status is OrderStatus.REJECTED and "not sent" in result.reason
    assert not [r for r in venue.requests if r[0] == "AddOrder"]


async def test_elapsed_deadline_at_the_venue_is_unknown_not_rejected(venue, client):
    venue.clock_offset = 30.0  # venue clock ahead: our deadline has already passed there
    result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-late", expires_at=deadline(20))
    assert result.status is OrderStatus.UNKNOWN  # Kraken: the order may have been placed despite the timeout


async def test_resting_limit_then_partial_then_cancel(venue, client):
    result = await client.place_limit_order("BTCUSD", "BUY", "0.001", "43000.0", "c-lim", expires_at=deadline())
    assert result.status is OrderStatus.ACCEPTED and result.limit_price == D("43000.0") and result.time_in_force == "GTC"
    balances = await client.get_balance_detail()
    assert balances["USD"].locked > 0 and balances["USD"].free + balances["USD"].locked == D("10000")
    assert "BTC" not in balances or balances["BTC"].total == 0  # XXBT.F earn balance is ignored
    venue.fill_partially(result.exchange_order_id, "0.0004")
    state = await client.get_order("BTCUSD", "c-lim")
    assert state.status is OrderStatus.PARTIALLY_FILLED and state.filled_quantity == D("0.0004")
    canceled = await client.cancel_order("BTCUSD", "c-lim")
    assert canceled.status is OrderStatus.CANCELED and canceled.filled_quantity == D("0.0004")
    assert [p for m, p in venue.requests if m == "CancelOrder"][0] == {"nonce": [p for m, p in venue.requests if m == "CancelOrder"][0]["nonce"], "cl_ord_id": kraken_client_id("c-lim")}


async def test_unfilled_ioc_is_terminal_without_fill(client):
    result = await client.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-ioc", "IOC", expires_at=deadline())
    assert result.status in (OrderStatus.CANCELED, OrderStatus.EXPIRED) and result.filled_quantity == 0


async def test_stop_loss_limit_terms_and_trigger(venue, client):
    await client.place_market_order("BTCUSD", "BUY", "0.001", "c-entry", expires_at=deadline())
    stop = await client.place_stop_order("BTCUSD", "SELL", "0.001", "42000.0", "c-stop", limit_price="41900.0", expires_at=deadline())
    assert stop.status is OrderStatus.ACCEPTED and stop.order_type == OrderType.STOP_LIMIT.value
    assert (stop.trigger_price, stop.limit_price) == (D("42000.0"), D("41900.0"))
    venue.set_price("XBTUSD", "41950.0")
    assert (await client.get_order("BTCUSD", "c-stop")).status is OrderStatus.FILLED


async def test_venue_rejections_are_definite(client):
    small = await client.place_market_order("BTCUSD", "BUY", "0.00001", "c-min", expires_at=deadline())
    rich = await client.place_market_order("BTCUSD", "BUY", "5", "c-rich", expires_at=deadline())
    assert (small.status, rich.status) == (OrderStatus.REJECTED, OrderStatus.REJECTED)
    assert "minimum" in small.reason and "Insufficient funds" in rich.reason


@pytest.mark.parametrize("fault", ["fail_after_processing", "drop_after_processing", "cloudflare"])
async def test_ambiguous_submission_is_unknown_and_resolves_by_lookup(venue, client, fault):
    setattr(venue, fault, 1)
    result = await client.place_market_order("BTCUSD", "BUY", "0.0001", f"c-{fault}", expires_at=deadline())
    assert result.status is OrderStatus.UNKNOWN
    resolved = await client.get_order("BTCUSD", f"c-{fault}")
    if fault == "cloudflare":
        assert resolved.reason == "order_not_found"  # the request never reached the engine
    else:
        assert resolved.status is OrderStatus.FILLED and resolved.client_order_id == f"c-{fault}"
    assert len([m for m, _ in venue.requests if m == "AddOrder"]) == 1  # never blindly resubmitted


async def test_unavailable_before_processing_is_still_unknown(venue, client):
    venue.unavailable_before_processing = 1
    assert (await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-u", expires_at=deadline())).status is OrderStatus.UNKNOWN
    assert (await client.get_order("BTCUSD", "c-u")).reason == "order_not_found"


async def _trade_many(client, n):
    for i in range(n):
        side = "BUY" if i % 2 == 0 else "SELL"
        result = await client.place_market_order("BTCUSD", side, "0.0001", f"c{i}", expires_at=deadline())
        assert result.status is OrderStatus.FILLED, result


async def test_account_activity_is_complete_paginated_and_attributed(venue, client):
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await _trade_many(client, 60)  # > one page of trades, ledger entries and closed orders
    await client.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-rest", expires_at=deadline())
    end = datetime.now(timezone.utc) + timedelta(seconds=1)
    activity = await client.account_activity(start, end)
    assert activity.complete, activity.incomplete_reason
    assert len(activity.trades) == 60 and {t.client_order_id for t in activity.trades} == {f"c{i}" for i in range(60)}
    assert all(t.cost is not None and t.fee_asset == "USD" for t in activity.trades)
    assert len(activity.order_history) == 61 and [o.client_order_id for o in activity.open_orders] == ["c-rest"]
    paged = [p for m, p in venue.requests if m == "TradesHistory"]
    # documented completeness: one counted request (no with_cursor), then two cursor pages
    assert len(paged) == 3 and "with_cursor" not in paged[0] and paged[1]["with_cursor"] == "true" and paged[2]["cursor"]
    # Ledger: per trade a base and a quote movement plus the quote fee; they reproduce the balances.
    net: dict[str, D] = {}
    for m in activity.movements:
        net[m.asset] = net.get(m.asset, D("0")) + m.amount
    assert net["USD"] == venue.balances["ZUSD"] - D("10000") and net["BTC"] == venue.balances["XXBT"]
    # Balances move by venue cost (not qty x price) plus fee.
    cash = sum((-t.cost if t.side is OrderSide.BUY else t.cost) - t.fee for t in activity.trades)
    assert cash == net["USD"]


async def test_unregistered_client_id_stays_unattributed(venue, client):
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-ours", expires_at=deadline())
    fresh = KrakenSpotClient(client.session, API_KEY, SECRET, client.instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base, dispatch_authority=ALLOW_ALL)
    activity = await fresh.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert activity.complete and activity.trades[0].client_order_id is None  # fail closed: not ours until registered
    fresh.register_client_ids(["c-ours"])
    again = await fresh.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert again.trades[0].client_order_id == "c-ours"


@pytest.mark.parametrize("fault", ["page_error", "repeat_cursor", "max_pages", "ignored_cursor"])
async def test_any_pagination_problem_makes_activity_incomplete(venue, client, fault):
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await _trade_many(client, 105 if fault == "repeat_cursor" else 55)  # 3 pages: the fake can only repeat a cursor it was given
    if fault == "page_error":
        venue.page_errors["Ledgers"] = 1
    elif fault == "repeat_cursor":
        venue.repeat_cursor["TradesHistory"] = 1
    elif fault == "ignored_cursor":
        venue.ignore_cursor.add("ClosedOrders")
    else:
        client.settings.max_pages = 1
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and activity.incomplete_reason and not activity.trades and not activity.order_history_complete


async def test_trade_whose_order_opened_before_the_window_is_attributed_via_query_orders(venue, client):
    rest = await client.place_limit_order("BTCUSD", "BUY", "0.001", "43000.0", "c-old", expires_at=deadline())
    assert rest.status is OrderStatus.ACCEPTED
    start = datetime.now(timezone.utc)
    venue.set_price("XBTUSD", "42990.0")  # fills now, as maker
    venue.orders[rest.exchange_order_id]["closetm"] = venue.orders[rest.exchange_order_id]["opentm"]  # close stamp outside the window
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert activity.complete and activity.trades[0].client_order_id == "c-old" and activity.trades[0].liquidity == "maker"
    assert any(m == "QueryOrders" for m, _ in venue.requests)


async def test_window_before_account_history_is_refused(client):
    with pytest.raises(CapabilityUnavailable):
        await client.account_activity(GENESIS - timedelta(days=1), GENESIS)


async def test_nonces_strictly_increase_under_concurrency(venue, client):
    import asyncio

    await asyncio.gather(*(client.get_balance_detail() for _ in range(20)))
    nonces = [int(p["nonce"]) for _, p in venue.requests]
    assert nonces == sorted(nonces) and len(set(nonces)) == len(nonces) and venue.signature_failures == 0


@pytest.mark.parametrize("method,field", [("TradesHistory", "time"), ("Ledgers", "time"), ("Ledgers", "amount")])
async def test_malformed_venue_record_makes_activity_incomplete(venue, client, method, field):
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-x", expires_at=deadline())
    venue.corrupt[method] = lambda records: records[0][1].pop(field)
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "could not be parsed" in activity.incomplete_reason


async def test_validate_only_checks_the_exact_body_and_places_nothing(venue, client):
    ok, detail = await client.validate_order("BTCUSD", "c-val", {"type": "buy", "ordertype": "limit", "volume": "0.001", "price": "40000.0", "timeinforce": "IOC"}, deadline())
    assert ok, detail
    params = [p for m, p in venue.requests if m == "AddOrder"][0]
    assert params["validate"] == "true" and params["cl_ord_id"] == kraken_client_id("c-val") and "deadline" in params
    assert not venue.orders
    refused, why = await client.validate_order("BTCUSD", "c-val", {"type": "buy", "ordertype": "market", "volume": "0.001"}, deadline(90))
    assert not refused and "not sent" in why


@pytest.mark.parametrize("race_before", ["OpenOrders", "ClosedOrders"])
async def test_order_closed_while_evidence_is_read_is_never_missing(venue, client, race_before):
    """Review finding 1: an order live in the window and closed during the
    reads must appear in the order history (else VOID could be authorised)."""
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    rest = await client.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-race", expires_at=deadline())
    end = datetime.now(timezone.utc)
    venue.before[race_before] = lambda: venue._close(rest.exchange_order_id, "canceled", "User requested")
    activity = await client.account_activity(start, end)
    assert activity.complete, activity.incomplete_reason
    assert [(o.client_order_id, o.status) for o in activity.order_history] == [("c-race", OrderStatus.CANCELED)]
    assert not activity.open_orders


async def test_fee_charged_in_base_is_booked_in_base(venue, client):
    """Review finding 4 / AGENTS §5: fciq is a request; book what Kraken charged."""
    venue.charge_fee_in_base = True
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await client.place_market_order("BTCUSD", "BUY", "0.001", "c-fee", expires_at=deadline())
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert activity.complete, activity.incomplete_reason
    (trade,) = activity.trades
    assert trade.fee_asset == "BTC" and trade.fee > 0
    assert trade.quantity - trade.fee == venue.balances["XXBT"]  # booked fee reproduces the venue balance


@pytest.mark.parametrize("method,mutate", [
    ("TradesHistory", lambda r: r[0][1].pop("maker")),
    ("TradesHistory", lambda r: r[0][1].update(cost="0")),
    ("ClosedOrders", lambda r: r[0][1].pop("vol")),
    ("ClosedOrders", lambda r: r[0][1].update(status="mystery")),
])
async def test_malformed_trade_or_order_record_makes_activity_incomplete(venue, client, method, mutate):
    start = datetime.now(timezone.utc) - timedelta(seconds=1)
    await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-m", expires_at=deadline())
    venue.corrupt[method] = mutate
    activity = await client.account_activity(start, datetime.now(timezone.utc) + timedelta(seconds=1))
    assert not activity.complete and "could not be parsed" in activity.incomplete_reason


async def test_closed_order_with_partial_volume_and_missing_vol_never_reads_filled(client):
    order = {"status": "closed", "vol_exec": "0", "descr": {"pair": "XBTUSD", "type": "buy", "ordertype": "limit", "price": "1"}, "opentm": 1}
    assert client._result(order, "O1").status is OrderStatus.UNKNOWN


async def test_backoff_holds_requests_already_queued(venue, client):
    import asyncio

    original = venue._p_BalanceEx
    calls = {"n": 0}

    def limited(p):
        calls["n"] += 1
        from tests.fixtures.fake_kraken import _Reject

        raise _Reject("EAuth:Too many requests")

    venue._p_BalanceEx = limited
    results = await asyncio.gather(*(client._private("/0/private/BalanceEx", {}) for _ in range(5)), return_exceptions=True)
    venue._p_BalanceEx = original
    assert calls["n"] == 1  # the first lockout answer stops the queued ones before they are sent
    assert all("not sent" in r.describe() for r in results[1:])
