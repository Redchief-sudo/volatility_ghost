"""Review finding 2: the Kraken client driven through the production order
path (OrderManager, fenced dispatch, ledger) across a process restart.
Evidence class: SIMULATED (protocol-level fake Kraken)."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal as D

import aiohttp
import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
from execution.intent import Reservation
from execution.order_manager import OrderManager
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import API_KEY, SECRET, FakeKraken, SIM_RATE
from tests.fixtures.fencing import owned

FEE = D("0.004")  # the fake account's TradeVolume rate (taker; maker 0.0025)
GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _clock():
    return datetime.now(timezone.utc)


@pytest.fixture
async def venue():
    fake = FakeKraken()
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


async def _process(session, venue, path):
    """One process lifetime: fresh client (empty id map), ledger, fence, order manager."""
    instruments = await KrakenInstrumentMap.fetch(session, venue.base)
    ledger = Ledger(path)
    client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS, history_visibility_seconds=0), venue.base)
    # no guard passed: OrderManager binds the production one (journal_guard on the fenced dispatch journal)
    manager = OrderManager(client, ledger, fence=owned(ledger, client, _clock), clock=_clock, fee_asset_resolver=lambda s, side: "USD")
    manager.restore()
    return client, ledger, manager


async def _resting_order(session, venue, path):
    client, ledger, manager = await _process(session, venue, path)
    order = await manager.submit(symbol="BTCUSD", side=OrderSide.BUY, quantity=D("0.001"), order_type=OrderType.LIMIT, intent="open_long",
                                 limit_price=D("43000.0"), time_in_force=TimeInForce.GTC,
                                 reservation=Reservation.build("test", D("50"), max_fee_rate=FEE))
    assert manager.orders[order.client_order_id].status is OrderStatus.ACCEPTED
    manager.fence.release()
    ledger.close()
    client.release_account()  # process exit: the account lock goes with it
    return order.client_order_id


async def test_cancel_after_restart_reaches_the_ledger(venue, tmp_path):
    async with aiohttp.ClientSession() as session:
        cid = await _resting_order(session, venue, tmp_path / "l.db")
        client, ledger, manager = await _process(session, venue, tmp_path / "l.db")  # restart
        await manager.cancel(cid)
        assert manager.orders[cid].status is OrderStatus.CANCELED
        assert [o.status for o in ledger.load_orders() if o.client_order_id == cid] == [OrderStatus.CANCELED]
        ledger.close()


async def test_fill_while_down_is_attributed_and_booked_after_restart(venue, tmp_path):
    async with aiohttp.ClientSession() as session:
        cid = await _resting_order(session, venue, tmp_path / "l.db")
        venue.set_price("XBTUSD", "42990.0")  # fills while no process is running
        client, ledger, manager = await _process(session, venue, tmp_path / "l.db")
        await manager.reconcile_open_orders()
        assert manager.orders[cid].status is OrderStatus.FILLED
        fills = [f for f in ledger.load_fills() if f.client_order_id == cid]
        trade = next(iter(venue.trades.values()))
        assert len(fills) == 1 and fills[0].cost == D(trade["cost"]) and fills[0].fee_asset == "USD" and fills[0].liquidity == "maker"
        ledger.close()
