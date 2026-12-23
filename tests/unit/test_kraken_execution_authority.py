"""Rev.2.5.2 execution-authority boundary (audit K251-01, -07): an order
reaches Kraken only if the request being signed equals, term for term, an
intent journaled under the current fencing token with a covering risk
reservation; cancels need a journaled cancel by the current owner for an order
this ledger submitted. Evidence class: SIMULATED."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D

import aiohttp
import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.exchange.kraken import JournalAuthority, KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
from execution.fencing import OwnershipManager
from execution.intent import OrderIntent, Reservation
from execution.order_manager import OrderManager
from execution.order_state import ManagedOrder
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import API_KEY, SECRET, SIM_RATE, FakeKraken
from tests.fixtures.fencing import owned

FEE = D("0.004")  # the fake account's TradeVolume rate (taker; maker 0.0025)
GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
async def venue():
    fake = FakeKraken()
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


@pytest.fixture
async def setup(venue, tmp_path):
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        ledger = Ledger(tmp_path / "l.db")
        fence = owned(ledger, client, lambda: datetime.now(timezone.utc))
        manager = OrderManager(client, ledger, fence=fence, clock=lambda: datetime.now(timezone.utc), fee_asset_resolver=lambda s, side: "USD")
        yield client, ledger, fence, manager
        client.release_account()
        ledger.close()


DEFAULT_RESERVATION = Reservation.build("test", D("10"), max_fee_rate=FEE)


def _journal(ledger, fence, client, *, cid="c-1", qty="0.0001", limit="40000.0", side="buy", reservation=DEFAULT_RESERVATION):
    exp = datetime.now(timezone.utc) + timedelta(seconds=20)
    order = ManagedOrder(cid, "BTCUSD", OrderSide(side), OrderType.LIMIT, D(qty), "open_long", limit_price=D(limit), time_in_force=TimeInForce.GTC)
    intent = OrderIntent.build(venue="kraken", account=client.account_id(), symbol="BTCUSD", side=side, order_type="limit", quantity=D(qty),
                               limit_price=D(limit), trigger_price=None, time_in_force="GTC", client_order_id=cid, expires_at=exp)
    ledger.begin_dispatch("submit", order, token=fence.token, expires_at=exp,
                          detail={"order_intent": intent.canonical(), "reservation": reservation.canonical() if reservation else None})
    return exp


def _sent(venue):
    return [p for m, p in venue.requests if m == "AddOrder" and p.get("validate") != "true"]


async def test_the_exact_journaled_order_is_sent(venue, setup):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client)
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)
    assert result.status is OrderStatus.ACCEPTED and len(_sent(venue)) == 1


@pytest.mark.parametrize("call,differs", [
    (lambda c, e: c.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-1", "GTC", expires_at=e), "quantity"),  # the auditor's 8.8x repro
    (lambda c, e: c.place_limit_order("BTCUSD", "BUY", "0.0001", "43000.0", "c-1", "GTC", expires_at=e), "limit_price"),
    (lambda c, e: c.place_limit_order("BTCUSD", "SELL", "0.0001", "40000.0", "c-1", "GTC", expires_at=e), "side"),
    (lambda c, e: c.place_limit_order("ETHUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=e), "symbol"),
    (lambda c, e: c.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "IOC", expires_at=e), "time_in_force"),
    (lambda c, e: c.place_market_order("BTCUSD", "BUY", "0.0001", "c-1", expires_at=e), "order_type"),
    (lambda c, e: c.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=e + timedelta(seconds=1)), "expires_at"),
])
async def test_any_difference_from_the_journaled_terms_is_refused_unsent(venue, setup, call, differs):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client)
    result = await call(client, exp)
    assert result.status is OrderStatus.REJECTED and "not sent" in result.reason and differs in result.reason
    assert not _sent(venue)


@pytest.mark.parametrize("reservation,needle", [
    (None, "no risk reservation"),
    (Reservation.build("test", D("3"), max_fee_rate=FEE), "exceeds the reserved"),  # 0.0001 x 40000 = 4 > 3
])
async def test_an_order_without_a_covering_reservation_is_refused(venue, setup, reservation, needle):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client, reservation=reservation)
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)
    assert result.status is OrderStatus.REJECTED and needle in result.reason and not _sent(venue)


async def test_a_sell_must_be_reserved_by_quantity_because_its_limit_is_a_floor(venue, setup):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client, side="sell", reservation=Reservation.build("test", D("10"), max_fee_rate=FEE))
    result = await client.place_limit_order("BTCUSD", "SELL", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)
    assert result.status is OrderStatus.REJECTED and result.not_sent and "reserved by quantity" in result.reason


async def test_one_send_per_journaled_intent(venue, setup):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client)
    assert (await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)).status is OrderStatus.ACCEPTED
    again = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)
    assert again.status is OrderStatus.REJECTED and "already authorised" in again.reason and len(_sent(venue)) == 1


async def test_a_stale_owner_sends_nothing(venue, setup, tmp_path):
    client, ledger, fence, manager = setup
    exp = _journal(ledger, fence, client)
    other = Ledger(tmp_path / "l.db")
    later = lambda: datetime.now(timezone.utc) + timedelta(days=1)  # noqa: E731
    other._now = later  # type: ignore[method-assign]
    OwnershipManager(other, client.capabilities(), clock=later).acquire()
    result = await client.place_limit_order("BTCUSD", "BUY", "0.0001", "40000.0", "c-1", "GTC", expires_at=exp)
    assert result.status is OrderStatus.REJECTED and "not the current owner" in result.reason and not _sent(venue)
    other.close()


async def test_orders_via_order_manager_are_sent_and_cancelled_through_the_authority(venue, setup):
    client, ledger, fence, manager = setup
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000.0"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    assert order.status is OrderStatus.ACCEPTED
    await manager.cancel(order.client_order_id)
    assert order.status is OrderStatus.CANCELED and [m for m, _ in venue.requests].count("CancelOrder") == 1


async def test_a_cancel_without_a_journaled_cancel_is_never_sent(venue, setup):
    """K251-07: a direct (unjournaled) cancel - e.g. by a stale process - cannot reach the venue."""
    client, ledger, fence, manager = setup
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000.0"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    result = await client.cancel_order("BTCUSD", order.client_order_id)
    assert "cancel not sent" in (result.reason or "") and result.status is OrderStatus.ACCEPTED
    assert "CancelOrder" not in [m for m, _ in venue.requests]


async def test_a_stale_owner_cannot_cancel(venue, setup, tmp_path):
    client, ledger, fence, manager = setup
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.0001"), order_type=OrderType.LIMIT, intent="t",
                                 limit_price=D("40000.0"), time_in_force=TimeInForce.GTC, reservation=Reservation.build("t", D("5"), max_fee_rate=FEE))
    ledger.begin_dispatch("cancel", order, token=fence.token, expires_at=None, detail={"venue": "kraken", "account": client.account_id()})
    other = Ledger(tmp_path / "l.db")
    later = lambda: datetime.now(timezone.utc) + timedelta(days=1)  # noqa: E731
    other._now = later  # type: ignore[method-assign]
    OwnershipManager(other, client.capabilities(), clock=later).acquire()
    result = await client.cancel_order("BTCUSD", order.client_order_id)
    assert "not the current owner" in (result.reason or "") and "CancelOrder" not in [m for m, _ in venue.requests]
    other.close()


async def test_cancelling_an_order_this_ledger_never_submitted_is_refused(venue, setup):
    client, ledger, fence, manager = setup
    foreign = ManagedOrder("not-ours", "BTCUSD", OrderSide.BUY, OrderType.LIMIT, D("0.0001"), "x", limit_price=D("40000.0"))
    ledger.upsert_order(foreign)
    ledger.begin_dispatch("cancel", foreign, token=fence.token, expires_at=None, detail={"venue": "kraken", "account": client.account_id()})
    result = await client.cancel_order("BTCUSD", "not-ours")
    assert "CancelOrder" not in [m for m, _ in venue.requests]
    assert result.not_sent and "never submitted" in (result.reason or "")


async def test_rebinding_keeps_the_authority_and_its_one_send_record(venue, setup):
    client, ledger, fence, manager = setup
    first = client.dispatch_authority
    client.bind_dispatch_authority(ledger, fence)
    assert client.dispatch_authority is first and isinstance(first, JournalAuthority)
    with pytest.raises(RuntimeError):
        client.bind_dispatch_authority(object(), fence)


def test_intent_digest_changes_with_every_term():
    base = dict(venue="kraken", account="a", symbol="BTCUSD", side="buy", order_type="limit", quantity="1", limit_price="2",
                trigger_price=None, time_in_force="GTC", client_order_id="c", expires_at=GENESIS)
    digest = OrderIntent.build(**base).digest()
    for key, value in (("account", "b"), ("symbol", "ETHUSD"), ("quantity", "1.1"), ("limit_price", "2.1"), ("time_in_force", "IOC"), ("client_order_id", "d")):
        assert OrderIntent.build(**{**base, key: value}).digest() != digest, key
    assert OrderIntent.build(**{**base, "quantity": "1.000"}).digest() == digest  # canonical form, not formatting
