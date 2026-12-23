"""Fault-injection tests for the Rev.2 forensic audit findings F-01..F-05.

Each test reproduces the failure path named in the audit and asserts the
fail-closed behaviour required by the fix.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from data.feeds.live.events import BookEvent
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick
from execution.exchange.base import ExchangeClient, LiveOrderResult
from execution.order_manager import OrderManager
from execution.orders import ExchangeRules
from execution.simulator import SimulatedExchange, SimulatorConfig
from persistence.ledger import Ledger
from portfolio.accounting import Instrument, Portfolio
from risk.kill_switch import KillSwitch
from risk.pretrade import OrderRequest, PreTradeContext, PreTradeLimits, PreTradeRiskGate
from tests.fixtures.fencing import EvidenceFreeVenueMixin, owned

D = Decimal
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
RULES = ExchangeRules(D("0.001"), D("0.001"), D("5"), D("0.01"))


def _book(ts, bid="99.00", ask="100.00", size="5", uid=1):
    return OrderBookSnapshot("BTCUSDT", ts, (OrderBookLevel(D(bid), D(size)),), (OrderBookLevel(D(ask), D(size)),), "t", uid)


class _Clock:
    def __init__(self):
        self.now = T0

    def __call__(self):
        return self.now


def _stack(tmp_path):
    clock = _Clock()
    holder = {"book": _book(T0)}
    sim = SimulatedExchange(
        {"BTCUSDT": Instrument.parse("BTCUSDT")}, {"BTCUSDT": RULES}, {"USDT": D("10000")}, lambda s: holder["book"],
        config=SimulatorConfig(latency_ms=0), clock=clock,
    )
    ledger = Ledger(tmp_path / "l.db", now=clock)
    ledger.seed_deposit_once("USDT", D("10000"))
    manager = OrderManager(sim, ledger, fence=owned(ledger, sim, clock), clock=clock)
    portfolio = Portfolio([Instrument.parse("BTCUSDT")])
    portfolio.deposit("USDT", D("10000"))
    manager.add_fill_listener(lambda o, f: portfolio.apply_fill(f))
    sim.fill_sink = manager.on_fill
    sim.state_sink = manager.apply_venue_state
    failures: list[tuple[str, dict]] = []
    manager.add_integrity_listener(lambda kind, detail: failures.append((kind, detail)))
    return sim, ledger, manager, portfolio, failures, clock, holder


# F-01 ----------------------------------------------------------------------
async def test_f01_persistence_failure_is_never_silently_dropped(tmp_path, monkeypatch):
    sim, ledger, manager, portfolio, failures, *_ = _stack(tmp_path)
    real = ledger.record_fill
    calls = {"n": 0}

    def flaky(order, fill):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("disk full")
        return real(order, fill)

    monkeypatch.setattr(ledger, "record_fill", flaky)
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")

    # The venue executed; the ledger could not record it. Required: fail
    # closed (integrity failure raised) and keep the fill for retry.
    assert [k for k, _ in failures] == ["fill_persist_failed"]
    assert manager.pending_fills and not ledger.load_fills()
    assert order.filled_quantity == 0  # in-memory state rolled back, not half-applied
    assert not manager.is_consistent

    assert await manager.retry_pending_fills() == 1
    assert manager.is_consistent and len(ledger.load_fills()) == 1
    assert order.status is OrderStatus.FILLED
    assert portfolio.nonzero_balances() == await sim.get_account_balances()


async def test_f01_unknown_order_and_id_collision_are_integrity_failures(tmp_path):
    sim, ledger, manager, portfolio, failures, *_ = _stack(tmp_path)
    from execution.order_state import Fill

    stray = Fill("x-1", "nope", "BTCUSDT", OrderSide.BUY, D("1"), D("100"), D("0"), "BTC", "taker", T0)
    assert await manager.on_fill(stray) is False
    assert failures[-1][0] == "fill_for_unknown_order"
    assert manager.pending_fills  # held, not discarded


# F-02 ----------------------------------------------------------------------
async def test_f02_listener_exception_is_isolated_and_reported(tmp_path):
    sim, ledger, manager, portfolio, failures, *_ = _stack(tmp_path)
    seen = []

    def broken(order, fill):
        raise RuntimeError("protection store unavailable")

    manager._fill_listeners.insert(0, broken)
    manager.add_fill_listener(lambda o, f: seen.append(f.fill_id))
    await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    assert seen, "listeners after the failing one must still run"
    assert failures and failures[0][0] == "fill_listener_failed"
    assert len(ledger.load_fills()) == 1  # durable record intact; state is recoverable from it


# F-03 ----------------------------------------------------------------------
class _StuckVenue(EvidenceFreeVenueMixin, ExchangeClient):
    """Answers every query with the same non-terminal state."""

    def __init__(self):
        self.status = OrderStatus.UNKNOWN  # the venue cannot say (timeouts)

    async def get_order(self, symbol, client_order_id):
        if self.status is OrderStatus.UNKNOWN:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="venue timeout")
        return LiveOrderResult(self.status, client_order_id, "x", filled_quantity=D("0"))

    async def place_market_order(self, *a, **k):
        raise TimeoutError("injected: no response")

    async def place_limit_order(self, *a, **k):
        raise AssertionError

    async def cancel_order(self, *a):
        raise AssertionError

    async def place_stop_order(self, *args, **kwargs):
        raise AssertionError("not used by this test double")

    async def get_balance_detail(self):
        return {}

    async def get_exchange_info(self):
        return {}

    async def get_account_balances(self):
        return {}


def _stuck_manager(tmp_path):
    clock = _Clock()
    venue = _StuckVenue()
    ledger = Ledger(tmp_path / "s.db", now=clock)
    manager = OrderManager(venue, ledger, fence=owned(ledger, venue, clock), clock=clock)
    return venue, ledger, manager, clock


async def test_f03_unresolved_orders_stay_tracked_until_authoritative_resolution(tmp_path):
    venue, ledger, manager, clock = _stuck_manager(tmp_path)
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    assert order.status is OrderStatus.UNKNOWN  # timeout: never assumed rejected
    await manager.reconcile_open_orders()
    assert order.client_order_id not in manager.unresolved  # within the request deadline: the venue may still answer
    for _ in range(20):
        manager.fence.renew_if_due(through=clock.now + timedelta(minutes=1))  # a live process keeps its lease
        clock.now += timedelta(minutes=1)
        await manager.reconcile_open_orders()
    assert order.status is OrderStatus.UNKNOWN and order in manager.open_orders()  # never silently dropped or concluded
    assert ledger.load_orders(open_only=True)[0].client_order_id == order.client_order_id
    assert order.client_order_id in manager.unresolved  # escalated: the venue cannot report it past its deadline
    venue.status = OrderStatus.CANCELED
    await manager.reconcile_open_orders()
    assert order.status is OrderStatus.CANCELED and not manager.open_orders()
    assert order.client_order_id not in manager.unresolved


async def test_f03_operator_attestation_is_audited_and_never_resolves(tmp_path):
    """IA-EXT-01: an operator may attach out-of-band evidence to an unresolved
    order; that is recorded and audited but never changes its disposition."""
    venue, ledger, manager, clock = _stuck_manager(tmp_path)
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    before = order.status
    with pytest.raises(ValueError):
        await manager.record_operator_attestation(order.client_order_id, operator=" ", evidence="x")
    await manager.record_operator_attestation(order.client_order_id, operator="ops", evidence="operator confirmed cancel in venue UI")
    assert order.status is before and order.status.is_open
    assert ledger.order_events(order.client_order_id)[-1]["detail"]["event"] == "operator_attestation"
    venue.status = OrderStatus.CANCELED  # only the venue's own answer resolves it
    await manager.reconcile_open_orders()
    assert order.status is OrderStatus.CANCELED


# F-04 ----------------------------------------------------------------------
def _ctx(now, **kw):
    base = dict(now=now, book=_book(now, bid="99.99", ask="100.01"), book_age_seconds=0.5, equity=D("10000"), gross_exposure=D("0"), free_quote=D("10000"),
                position_quantity=D("1"), open_orders_for_symbol=5, rules=RULES)
    base.update(kw)
    return PreTradeContext(**base)


def test_f04_exits_are_not_blocked_by_throttle_or_order_count():
    gate = PreTradeRiskGate(PreTradeLimits(D("1000"), D("0.5"), D("20"), D("5"), D("100"), 1, 2), KillSwitch())
    entry = OrderRequest("BTCUSDT", OrderSide.BUY, D("1"), D("100.00"), reduces_exposure=False)
    gate.check(entry, _ctx(T0, open_orders_for_symbol=0))
    gate.check(entry, _ctx(T0, open_orders_for_symbol=0))
    assert gate.check(entry, _ctx(T0, open_orders_for_symbol=0))[1].startswith("throttle")
    exit_ = OrderRequest("BTCUSDT", OrderSide.SELL, D("1"), D("99.50"), reduces_exposure=True)
    for _ in range(5):  # repeated exits while the entry budget is exhausted
        assert gate.check(exit_, _ctx(T0)) == (True, None)


# F-05 ----------------------------------------------------------------------
async def test_f05_shutdown_drains_queued_events_before_cancelling(tmp_path):
    from runtime.paper import PaperTradingRuntime, RuntimeClock
    from data.feeds.live.service import MarketDataService
    from strategies.breakout_ignition import BreakoutIgnitionStrategy
    from tests.fixtures.synthetic_market import write_config
    from core.paper_config import load_paper_config

    cfg = load_paper_config(write_config(tmp_path / "cfg.yaml", tmp_path / "l.db"))
    clock = RuntimeClock(replay=True)
    clock.observe(T0)
    market = MarketDataService(cfg.symbols, cfg.interval, clock=clock.now)
    runtime = PaperTradingRuntime(cfg, market=market, ledger=Ledger(tmp_path / "l.db", now=clock.now), rules={"BTCUSDT": RULES},
                                  strategy=BreakoutIgnitionStrategy(), clock=clock)
    await runtime.restore()
    await market.on_event(BookEvent(_book(T0)))
    await market.take(0)
    await runtime.process_event(BookEvent(_book(T0)))
    # An entry as the runtime places it: with its protection plan.
    order = await runtime.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.LIMIT,
                                        limit_price=D("99.00"), time_in_force=TimeInForce.GTC, intent="open_long", stop_loss=D("97.00"))
    assert order.status is OrderStatus.ACCEPTED
    # Event accepted before shutdown: a print through our bid fills us.
    from data.feeds.live.events import TradeEvent

    await market.on_event(TradeEvent(Tick("BTCUSDT", T0 + timedelta(seconds=1), D("98.90"), D("2"), "sell", "t")))
    report = await runtime.drain_and_shutdown(timeout_seconds=5)
    assert report["drained_events"] == 1 and report["discarded_events"] == 0
    assert order.status is OrderStatus.FILLED  # processed, not cancelled under it
    assert report["verification"]["ok"], report["verification"]
    # the position filled during the drain is protected by a venue stop when we stop
    assert runtime._working_stop("BTCUSDT") is not None


async def test_f01_held_fill_is_not_double_counted_by_venue_state_polls(tmp_path, monkeypatch):
    sim, ledger, manager, portfolio, failures, *_ = _stack(tmp_path)
    real = ledger.record_fill
    state = {"fail": True}
    monkeypatch.setattr(ledger, "record_fill", lambda o, f: (_ for _ in ()).throw(OSError("io")) if state["fail"] else real(o, f))
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    await manager.reconcile_open_orders()  # venue says FILLED 1 while the fill is held
    state["fail"] = False
    await manager.retry_pending_fills()
    await manager.reconcile_open_orders()
    assert order.filled_quantity == D("1")
    assert sum(f.quantity for f in ledger.load_fills()) == D("1")
    assert portfolio.nonzero_balances() == await sim.get_account_balances()
