"""Venue-held protective stops and their coordination with engine exits."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from core.paper_config import load_paper_config
from data.feeds.live.events import BookEvent, TradeEvent
from data.feeds.live.service import MarketDataService
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick
from execution.orders import ExchangeRules
from persistence.ledger import Ledger
from runtime.bootstrap import run_replay
from runtime.paper import PaperTradingRuntime, Protection, RuntimeClock
from strategies.breakout_ignition import BreakoutIgnitionStrategy
from tests.fixtures.synthetic_market import T0, generate, write_config

D = Decimal
RULES = ExchangeRules(D("0.001"), D("0.001"), D("5"), D("0.01"))


def _book(ts, mid, uid):
    m = D(mid)
    return OrderBookSnapshot("BTCUSDT", ts, (OrderBookLevel(m - D("0.01"), D("5")),), (OrderBookLevel(m + D("0.01"), D("5")),), "t", uid)


class Harness:
    def __init__(self, tmp_path, checkpoint=None, **entries):
        cfg = load_paper_config(write_config(tmp_path / "cfg.yaml", tmp_path / "l.db", entries=entries, checkpoint=checkpoint or {}))
        self.clock = RuntimeClock(replay=True)
        self.clock.observe(T0)
        self.market = MarketDataService(cfg.symbols, cfg.interval, clock=self.clock.now)
        self.alerts = []

        async def alert(severity, title, detail):
            self.alerts.append(title)

        self.rt = PaperTradingRuntime(cfg, market=self.market, ledger=Ledger(tmp_path / "l.db", now=self.clock.now),
                                      rules={"BTCUSDT": RULES}, strategy=BreakoutIgnitionStrategy(), clock=self.clock, alert=alert)
        self.uid = 0
        self.t = T0

    async def book(self, mid, seconds=1):
        self.t += timedelta(seconds=seconds)
        self.uid += 1
        await self._feed(BookEvent(_book(self.t, mid, self.uid)))

    async def trade(self, price, seconds=0.5):
        self.t += timedelta(seconds=seconds)
        await self._feed(TradeEvent(Tick("BTCUSDT", self.t, D(price), D("0.5"), "sell", "t")))

    async def _feed(self, event):
        await self.market.on_event(event)
        for e in await self.market.take(0):
            await self.rt.process_event(e)

    async def open_long(self, qty="2", stop="98.00", tp="104.00"):
        await self.rt.restore()
        await self.book("100.00")
        await self.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D(qty), order_type=OrderType.LIMIT,
                                    limit_price=D("100.20"), time_in_force=TimeInForce.IOC, intent="open_long",
                                    stop_loss=D(stop), take_profit=D(tp))
        await self.book("100.00")  # entry executes after latency, stop gets armed


    def advance(self, ts):
        """Time passes while this process is alive: the runtime's periodic
        renewal keeps its lease, then the clock moves (models a live process)."""
        self.rt.ownership.renew_if_due(through=ts)
        self.t = max(self.t, ts)
        self.clock.observe(ts)
    def orders(self, intent):
        return [o for o in self.rt.orders.orders.values() if o.intent == intent]


async def test_entry_fill_arms_venue_stop_for_full_position(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    [stop] = h.orders("protective_stop")
    position = h.rt._position_qty("BTCUSDT")
    assert stop.status is OrderStatus.ACCEPTED and stop.order_type is OrderType.STOP_LIMIT
    assert stop.trigger_price == D("98.00") and stop.limit_price == D("97.51")
    assert stop.quantity == RULES.round_quantity(position)
    assert h.rt.venue.free_balance("BTC") < RULES.minimum_quantity  # base reserved by the venue stop


async def test_venue_stop_protects_without_the_engine(tmp_path):
    """Process death: the engine stops reacting, the venue still executes the stop."""
    h = Harness(tmp_path)
    await h.open_long()
    h.rt._stopping = True  # engine no longer manages positions
    venue = h.rt.venue
    h.t += timedelta(seconds=2)
    h.market.state["BTCUSDT"].book = _book(h.t, "97.80", 99)
    await venue.on_trade(Tick("BTCUSDT", h.t, D("97.90"), D("1"), "sell", "t"))
    [stop] = h.orders("protective_stop")
    assert stop.status is OrderStatus.FILLED
    assert venue.free_balance("BTC") < RULES.minimum_quantity and h.rt._position_qty("BTCUSDT") < RULES.minimum_quantity


async def test_take_profit_cancels_stop_before_exit_no_double_sell(tmp_path):
    h = Harness(tmp_path)
    await h.open_long(tp="101.00")
    await h.book("101.50")
    [stop] = h.orders("protective_stop")
    assert stop.status is OrderStatus.CANCELED
    [exit_] = h.orders("exit:take_profit")
    assert exit_.status is OrderStatus.ACCEPTED  # in flight: venue latency
    assert h.rt._working_stop("BTCUSDT") is None  # stop must not be re-armed under a working exit
    await h.book("101.50")
    assert exit_.status is OrderStatus.FILLED
    assert not h.rt._has_position("BTCUSDT")
    sold = sum(o.filled_quantity for o in h.rt.orders.orders.values() if o.side is OrderSide.SELL)
    bought = sum(o.filled_quantity for o in h.rt.orders.orders.values() if o.side is OrderSide.BUY)
    assert sold <= bought  # never oversold
    assert h.rt._working_stop("BTCUSDT") is None
    report = await h.rt.drain_and_shutdown()
    assert report["verification"]["ok"], report


async def test_gap_through_stop_limit_escalates_to_engine_exit(tmp_path):
    h = Harness(tmp_path, stop_escalation_seconds=5)
    await h.open_long()
    await h.book("95.00")  # gapped far below the 97.51 stop limit
    await h.trade("95.00")  # triggers the venue stop; its limit rests unfilled
    [stop] = h.orders("protective_stop")
    assert stop.filled_quantity == 0 and stop.status.is_open
    await h.book("95.00", seconds=2)
    assert not h.orders("exit:stop_loss")  # venue stop still owns the exit
    await h.book("95.00", seconds=6)  # breach persisted beyond escalation window
    assert stop.status is OrderStatus.CANCELED
    assert h.orders("exit:stop_loss")
    await h.book("95.00")
    assert not h.rt._has_position("BTCUSDT")
    assert h.rt.metrics["venue_stop_escalations"] == 1


async def test_trailing_stop_replacement_is_rate_limited(tmp_path):
    h = Harness(tmp_path, trailing_stop=True, stop_replace_min_seconds=5)
    await h.open_long(tp="150.00")
    first = h.orders("protective_stop")[0]
    for i in range(1, 4):
        await h.book(f"{100 + i}.00", seconds=1)  # stop trails each second
    assert len(h.orders("protective_stop")) == 1  # within rate limit: no churn
    assert h.rt.protections["BTCUSDT"].stop > first.trigger_price  # engine level trailed
    await h.book("103.00", seconds=5)
    stops = h.orders("protective_stop")
    assert len(stops) == 2 and stops[0].status is OrderStatus.CANCELED
    assert stops[1].trigger_price == h.rt.protections["BTCUSDT"].stop


async def test_kill_switch_flatten_releases_stop_and_liquidates(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    h.rt.kill_switch.engage("maximum drawdown reached")
    await h.rt._on_kill("maximum drawdown reached")
    await h.book("100.00")
    assert not h.rt._has_position("BTCUSDT")
    assert h.rt._working_stop("BTCUSDT") is None
    assert not h.rt.liquidations


async def test_restart_keeps_original_venue_stop(tmp_path):
    part1 = generate(tmp_path / "p1.jsonl", [(20, 0.0), (12, 0.004)])
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 50.0})
    state1 = await run_replay(config, [part1], ledger_path=ledger_path)
    stop1 = state1["positions"]["BTCUSDT"]["venue_stop"]
    assert stop1 is not None and stop1["status"] == "accepted"  # left working at the venue over shutdown
    part2 = generate(tmp_path / "p2.jsonl", [(3, 0.0)], start_price=100 * (1.004**12), warmup_bars=0, start=T0 + timedelta(minutes=33))
    state2 = await run_replay(config, [part2], ledger_path=ledger_path)
    assert state2["positions"]["BTCUSDT"]["venue_stop"]["client_order_id"] == stop1["client_order_id"]
    assert state2["shutdown"]["verification"]["ok"]
    ledger = Ledger(ledger_path)
    assert ledger.verify_chain()["ok"]


async def test_partial_exit_rearms_stop_for_remainder(tmp_path):
    h = Harness(tmp_path, max_exit_slippage_bps=1)
    await h.open_long(qty="8", tp="101.00")  # book shows 5 per level: entry fills 5
    position = h.rt._position_qty("BTCUSDT")
    assert position > D("4")
    # Thin bid: only 1 BTC within the exit's 1bps floor.
    h.t += timedelta(seconds=1)
    h.uid += 1
    thin = OrderBookSnapshot("BTCUSDT", h.t, (OrderBookLevel(D("101.50"), D("1")), OrderBookLevel(D("100.00"), D("50"))),
                             (OrderBookLevel(D("101.52"), D("5")),), "t", h.uid)
    await h._feed(BookEvent(thin))  # TP hit: stop cancelled, IOC exit submitted
    h.t += timedelta(seconds=1)
    h.uid += 1
    await h._feed(BookEvent(OrderBookSnapshot("BTCUSDT", h.t, thin.bids, thin.asks, "t", h.uid)))  # exit executes: 1 filled, rest expires
    exit_ = h.orders("exit:take_profit")[0]
    assert exit_.status is OrderStatus.EXPIRED and exit_.filled_quantity == D("1")
    await h.book("100.50")  # price back below TP: any retry exit expires
    await h.book("100.50")  # next update: remainder must be protected again
    assert h.rt._working_exit("BTCUSDT") is None
    stop = h.rt._working_stop("BTCUSDT")
    assert stop is not None and stop.quantity == RULES.round_quantity(h.rt._position_qty("BTCUSDT"))


async def test_blocked_liquidation_keeps_venue_stop_in_place(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    stop = h.rt._working_stop("BTCUSDT")
    h.advance(h.t + timedelta(seconds=30))  # market data now stale
    h.rt.kill_switch.engage("maximum drawdown reached")
    await h.rt._on_kill("maximum drawdown reached")
    assert "BTCUSDT" in h.rt.liquidations  # exit blocked by stale data...
    assert stop.status is OrderStatus.ACCEPTED  # ...so the venue stop must still protect the position
    await h.book("100.00", seconds=31)  # fresh data: liquidation proceeds, releasing the stop first
    await h.book("100.00")
    assert stop.status is OrderStatus.CANCELED and not h.rt._has_position("BTCUSDT")
