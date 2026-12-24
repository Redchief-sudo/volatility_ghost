from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick
from execution.order_manager import OrderManager
from execution.orders import ExchangeRules
from tests.fixtures.fencing import owned
from execution.simulator import SimulatedExchange, SimulatorConfig
from persistence.ledger import Ledger
from portfolio.accounting import Instrument, Portfolio

D = Decimal
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
RULES = ExchangeRules(quantity_step=D("0.001"), minimum_quantity=D("0.001"), minimum_notional=D("5"), tick_size=D("0.01"))


class Clock:
    def __init__(self):
        self.now = T0

    def __call__(self):
        return self.now

    def advance(self, ms):
        self.now += timedelta(milliseconds=ms)


def book(ts, bids, asks, uid=1):
    return OrderBookSnapshot(
        "BTCUSDT", ts, tuple(OrderBookLevel(D(p), D(q)) for p, q in bids), tuple(OrderBookLevel(D(p), D(q)) for p, q in asks), "test", uid
    )


def make(latency=0, maker="10", taker="10", fee_mode="received", usdt="100000", btc="0"):
    clock = Clock()
    state = {"book": book(T0, [("99.00", "5")], [("100.00", "1"), ("101.00", "1"), ("102.00", "1")])}
    sim = SimulatedExchange(
        {"BTCUSDT": Instrument.parse("BTCUSDT")},
        {"BTCUSDT": RULES},
        {"USDT": D(usdt), "BTC": D(btc)},
        lambda s: state["book"],
        config=SimulatorConfig(maker_fee_bps=D(maker), taker_fee_bps=D(taker), latency_ms=latency, fee_mode=fee_mode),
        clock=clock,
    )
    fills = []

    async def sink(fill):
        fills.append(fill)

    sim.fill_sink = sink
    return sim, clock, state, fills


async def test_market_buy_walks_book_and_expires_remainder():
    sim, _, _, fills = make()
    result = await sim.place_market_order("BTCUSDT", "buy", "3.5", "c1")
    assert [(f.price, f.quantity) for f in fills] == [(D("100.00"), D("1")), (D("101.00"), D("1")), (D("102.00"), D("1"))]
    assert result.status is OrderStatus.EXPIRED and result.filled_quantity == D("3")
    assert result.average_price == D("101")
    assert result.fee_asset == "BTC" and result.cumulative_fee == D("0.003")  # 10 bps of base received
    balances = await sim.get_account_balances()
    assert balances["BTC"] == D("2.997")
    assert balances["USDT"] == D("100000") - D("303")
    assert sim.locked["USDT"] == 0


async def test_latency_defers_execution_to_later_book():
    sim, clock, state, fills = make(latency=50)
    result = await sim.place_market_order("BTCUSDT", "buy", "1", "c1")
    assert result.status is OrderStatus.ACCEPTED and not fills
    clock.advance(10)
    await sim.on_book(book(clock.now, [("99", "5")], [("100", "1")], uid=2))
    assert not fills
    clock.advance(60)
    await sim.on_book(book(clock.now, [("104", "5")], [("105", "2")], uid=3))
    assert fills[0].price == D("105")  # executes at the post-latency book, not the decision book


async def test_consumed_depth_is_not_reused_within_same_book():
    sim, _, _, fills = make()
    await sim.place_market_order("BTCUSDT", "buy", "1", "c1")
    await sim.place_market_order("BTCUSDT", "buy", "1", "c2")
    assert [f.price for f in fills] == [D("100.00"), D("101.00")]


async def test_limit_rests_with_queue_position_and_fills_as_maker():
    sim, clock, state, fills = make(maker="2", taker="10")
    result = await sim.place_limit_order("BTCUSDT", "buy", "1", "99.00", "c1", "GTC")
    assert result.status is OrderStatus.ACCEPTED and not fills
    assert sim.orders["c1"].queue_ahead == D("5")
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("99.00"), D("4"), "sell", "t"))
    assert not fills  # still 1 ahead of us
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("99.00"), D("1.5"), "sell", "t"))
    assert fills[-1].quantity == D("0.5") and fills[-1].liquidity == "maker"
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("99.50"), D("9"), "buy", "t"))
    assert len(fills) == 1  # buyer-aggressor print cannot fill a resting bid
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("98.90"), D("9"), "sell", "t"))
    assert sim.orders["c1"].status is OrderStatus.FILLED
    assert fills[-1].price == D("99.00") and fills[-1].fee == D("0.0001")  # 2 bps maker on 0.5 BTC


async def test_ioc_and_fok_semantics():
    sim, _, _, fills = make()
    ioc = await sim.place_limit_order("BTCUSDT", "buy", "2", "100.50", "ioc", "IOC")
    assert ioc.status is OrderStatus.EXPIRED and ioc.filled_quantity == D("1")
    fok = await sim.place_limit_order("BTCUSDT", "buy", "5", "102.00", "fok", "FOK")
    assert fok.status is OrderStatus.EXPIRED and fok.filled_quantity == 0
    assert sim.locked["USDT"] == 0


@pytest.mark.parametrize(
    "qty,price,reason",
    [("0.0005", "100.00", "LOT_SIZE"), ("0.0015", "100.00", "LOT_SIZE"), ("1", "100.005", "PRICE_FILTER"), ("0.01", "100.00", "NOTIONAL"), ("2000", "100.00", "insufficient")],
)
async def test_venue_validation_rejects(qty, price, reason):
    sim, *_ = make()
    result = await sim.place_limit_order("BTCUSDT", "buy", qty, price, "c1")
    assert result.status is OrderStatus.REJECTED and reason in result.reason


async def test_cancel_releases_lock():
    sim, *_ = make()
    await sim.place_limit_order("BTCUSDT", "buy", "1", "95.00", "c1")
    assert sim.locked["USDT"] == D("95")
    result = await sim.cancel_order("BTCUSDT", "c1")
    assert result.status is OrderStatus.CANCELED and sim.locked["USDT"] == 0


async def test_sell_requires_base_balance():
    sim, *_ = make(btc="0")
    result = await sim.place_market_order("BTCUSDT", "sell", "1", "c1")
    assert result.status is OrderStatus.REJECTED


async def test_ledger_reconciles_exactly_with_simulated_venue(tmp_path):
    """Invariant: balances rebuilt from the durable ledger == venue balances."""
    sim, clock, state, _ = make(maker="2", taker="10")
    ledger = Ledger(tmp_path / "l.db", now=clock)
    ledger.seed_deposit_once("USDT", D("100000"))
    manager = OrderManager(sim, ledger, fence=owned(ledger, sim, clock), clock=clock)
    portfolio = Portfolio([Instrument.parse("BTCUSDT")])
    portfolio.deposit("USDT", D("100000"))
    manager.add_fill_listener(lambda o, f: portfolio.apply_fill(f))
    sim.fill_sink = manager.on_fill
    sim.state_sink = manager.apply_venue_state

    await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("2.5"), order_type=OrderType.MARKET, intent="open_long")
    resting = await manager.submit(
        symbol="BTCUSDT", side=OrderSide.SELL, quantity=D("1"), order_type=OrderType.LIMIT, limit_price=D("103.00"),
        time_in_force=TimeInForce.GTC, intent="take_profit",
    )
    clock.advance(1000)
    state["book"] = book(clock.now, [("102.50", "3")], [("103.00", "0.4")], uid=9)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("103.00"), D("0.6"), "buy", "t"))
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("103.10"), D("5"), "buy", "t"))
    assert manager.orders[resting.client_order_id].status is OrderStatus.FILLED

    venue = await sim.get_account_balances()
    assert portfolio.nonzero_balances() == venue
    rebuilt = Portfolio([Instrument.parse("BTCUSDT")])
    for asset, amount in ledger.deposits():
        rebuilt.deposit(asset, amount)
    for fill in ledger.load_fills():
        rebuilt.apply_fill(fill)
    assert rebuilt.nonzero_balances() == venue


async def test_latency_elapsed_order_activates_on_trade_without_new_book():
    sim, clock, state, fills = make(latency=50)
    await sim.place_limit_order("BTCUSDT", "buy", "1", "99.00", "c1", "GTC")
    clock.advance(1000)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("98.90"), D("2"), "sell", "t"))
    assert sim.orders["c1"].status is OrderStatus.FILLED and fills[0].price == D("99.00")


# ------------------------------------------------------------ venue stops
async def test_stop_limit_reserves_base_and_triggers_on_last_price():
    sim, clock, state, fills = make(btc="2")
    result = await sim.place_stop_order("BTCUSDT", "sell", "1", "98.00", "s1", limit_price="97.50")
    assert result.status is OrderStatus.ACCEPTED
    assert sim.locked["BTC"] == D("1") and sim.free_balance("BTC") == D("1")  # reserved before trigger
    state["book"] = book(clock.now, [("97.90", "5")], [("98.10", "5")], uid=2)
    await sim.on_book(state["book"])
    assert not fills  # books never trigger stops; last trade price does
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("98.05"), D("1"), "sell", "t"))
    assert not fills
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("97.95"), D("1"), "sell", "t"))
    assert sim.orders["s1"].status is OrderStatus.FILLED
    assert fills[0].price == D("97.90") and fills[0].liquidity == "taker"


async def test_stop_limit_gapped_through_rests_unfilled():
    sim, clock, state, fills = make(btc="1")
    await sim.place_stop_order("BTCUSDT", "sell", "1", "98.00", "s1", limit_price="97.50")
    state["book"] = book(clock.now, [("95.00", "5")], [("95.20", "5")], uid=2)
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("95.10"), D("1"), "sell", "t"))
    order = sim.orders["s1"]
    assert order.triggered and order.resting and not fills  # limit 97.50 above the market
    assert order.status is OrderStatus.ACCEPTED


async def test_stop_market_fills_through_the_book():
    sim, clock, state, fills = make(btc="1")
    await sim.place_stop_order("BTCUSDT", "sell", "1", "98.00", "s1")
    state["book"] = book(clock.now, [("95.00", "0.4"), ("94.00", "5")], [("95.20", "5")], uid=2)
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("95.10"), D("1"), "sell", "t"))
    assert [(f.price, f.quantity) for f in fills] == [(D("95.00"), D("0.4")), (D("94.00"), D("0.6"))]


async def test_stop_respects_latency_and_cancel_releases():
    sim, clock, state, fills = make(latency=50, btc="1")
    await sim.place_stop_order("BTCUSDT", "sell", "1", "98.00", "s1", limit_price="97.00")
    await sim.on_trade(Tick("BTCUSDT", clock.now + timedelta(milliseconds=10), D("97.50"), D("1"), "sell", "t"))
    assert not sim.orders["s1"].triggered  # not yet at the venue
    assert (await sim.cancel_order("BTCUSDT", "s1")).status is OrderStatus.CANCELED
    assert sim.locked["BTC"] == 0 and sim.free_balance("BTC") == D("1")


@pytest.mark.parametrize(
    "side,trigger,limit,reason",
    [("sell", "98.005", "97.00", "PRICE_FILTER"), ("buy", "101.00", None, "buy stop-market"), ("sell", "98.00", "97.005", "PRICE_FILTER")],
)
async def test_stop_validation(side, trigger, limit, reason):
    sim, *_ = make(btc="1")
    result = await sim.place_stop_order("BTCUSDT", side, "1", trigger, "s1", limit_price=limit)
    assert result.status is OrderStatus.REJECTED and reason in result.reason


async def test_venue_store_restores_exact_state_independently_of_the_ledger(tmp_path):
    """The paper venue reloads from its own record: balances, reservations,
    queue state and history, with no input from the client's ledger."""
    from execution.paper_venue_store import PaperVenueStore

    sim, clock, state, fills = make(maker="2", taker="10", fee_mode="quote")
    sim.store = PaperVenueStore(tmp_path / "venue.db", now=clock)
    sim.start_fresh(clock.now)
    await sim.place_limit_order("BTCUSDT", "buy", "3", "99.00", "c1", "GTC")
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("98.50"), D("1.2"), "sell", "t"))  # through: partial maker fill
    live = sim.orders["c1"]
    assert live.filled == D("1.2")
    totals = await sim.get_account_balances()

    restored_sim, *_ = make(maker="2", taker="10", fee_mode="quote", usdt="0")
    restored_sim.store = PaperVenueStore(tmp_path / "venue.db", now=clock)
    assert restored_sim.load() == []
    restored = restored_sim.orders["c1"]
    assert restored.locked == live.locked and restored_sim.locked["USDT"] == sim.locked["USDT"]
    assert await restored_sim.get_account_balances() == totals
    assert restored.resting and restored.remaining == D("1.8")
    assert [t.trade_id for t in restored_sim.trades] == [t.trade_id for t in sim.trades] == [f.fill_id for f in fills]


async def test_venue_restart_expires_requests_that_were_in_flight(tmp_path):
    from execution.paper_venue_store import PaperVenueStore

    sim, clock, state, fills = make(latency=50)
    sim.store = PaperVenueStore(tmp_path / "venue.db", now=clock)
    sim.start_fresh(clock.now)
    await sim.place_limit_order("BTCUSDT", "buy", "1", "100.00", "c1", "IOC")  # accepted, not yet matched
    restored_sim, *_ = make(latency=50, usdt="0")
    restored_sim.store = PaperVenueStore(tmp_path / "venue.db", now=clock)
    assert restored_sim.load() == ["c1"]
    assert (await restored_sim.get_order("BTCUSDT", "c1")).status is OrderStatus.EXPIRED
    assert restored_sim.locked["USDT"] == 0 and await restored_sim.get_account_balances() == {"USDT": D("100000")}


async def test_migration_from_pre_v4_ledger_recomputes_exact_reservation():
    from execution.order_state import ManagedOrder

    sim, clock, state, fills = make(maker="2", taker="10", fee_mode="quote")
    await sim.place_limit_order("BTCUSDT", "buy", "3", "99.00", "c1", "GTC")
    clock.advance(100)
    await sim.on_trade(Tick("BTCUSDT", clock.now, D("98.50"), D("1.2"), "sell", "t"))
    live = sim.orders["c1"]
    legacy_state = {"exchange_order_id": live.exchange_order_id, "order_type": "limit", "effective_at": live.effective_at.isoformat(),
                    "resting": True, "triggered": False, "queue_ahead": "0", "fills": live.fills}
    managed = ManagedOrder("c1", "BTCUSDT", OrderSide.BUY, OrderType.LIMIT, D("3"), "open_long", limit_price=D("99.00"))
    managed.status, managed.filled_quantity = OrderStatus.PARTIALLY_FILLED, D("1.2")
    totals = await sim.get_account_balances()
    migrated, *_ = make(maker="2", taker="10", fee_mode="quote")
    assert migrated.migrate_from_ledger(totals, [managed], fills, {"c1": legacy_state}, clock.now) == []
    restored = migrated.orders["c1"]
    assert restored.locked == live.locked and migrated.locked["USDT"] == sim.locked["USDT"]
    assert await migrated.get_account_balances() == totals
    assert migrated.history_start == clock.now  # no venue history exists before the migration
