"""Runtime-level fault injection for audit findings F-01, F-02, F-04, F-05."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

from core.constants import OrderSide, OrderType, TimeInForce
from core.paper_config import load_paper_config
from data.feeds.live.events import BookEvent, TradeEvent
from data.feeds.live.service import MarketDataService
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick
from execution.orders import ExchangeRules
from persistence.ledger import Ledger
from runtime.bootstrap import run_replay
from runtime.paper import PaperTradingRuntime, RuntimeClock
from strategies.breakout_ignition import BreakoutIgnitionStrategy
from tests.fixtures.synthetic_market import T0, generate, write_config

D = Decimal
RULES = ExchangeRules(D("0.001"), D("0.001"), D("5"), D("0.01"))


async def test_persistence_failure_mid_run_halts_recovers_and_verifies(tmp_path, monkeypatch):
    recording = generate(tmp_path / "rec.jsonl", [(20, 0.0), (15, 0.004), (10, -0.006)])
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 3.0})
    real = Ledger.record_fill
    calls = {"n": 0}

    def flaky(self, order, fill):
        calls["n"] += 1
        if calls["n"] in (3, 4):  # fail mid-entry, twice in a row
            raise OSError("injected: database is locked")
        return real(self, order, fill)

    monkeypatch.setattr(Ledger, "record_fill", flaky)
    state = await run_replay(config, [recording], ledger_path=ledger_path)

    assert state["kill_switch"]["engaged"] and "ledger integrity failure" in state["kill_switch"]["reason"]
    assert state["integrity"]["failures"] >= 2 and state["integrity"]["pending_fills"] == 0
    assert state["shutdown"]["verification"]["ok"], state["shutdown"]["verification"]
    # Every venue fill ended up booked exactly once.
    ledger = Ledger(ledger_path)
    for order in ledger.load_orders():
        assert order.filled_quantity == sum((f.quantity for f in ledger.load_fills() if f.client_order_id == order.client_order_id), D("0"))
    ledger.close()


async def test_listener_failure_triggers_deterministic_rebuild(tmp_path, monkeypatch):
    recording = generate(tmp_path / "rec.jsonl", [(20, 0.0), (15, 0.004)])
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 50.0})
    real = PaperTradingRuntime._on_fill
    calls = {"n": 0}

    def flaky(self, order, fill):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("injected listener failure after ledger commit")
        return real(self, order, fill)

    monkeypatch.setattr(PaperTradingRuntime, "_on_fill", flaky)
    state = await run_replay(config, [recording], ledger_path=ledger_path)
    assert state["kill_switch"]["engaged"]
    assert state["integrity"]["consistent"] is True  # recovered from the ledger
    assert state["shutdown"]["verification"]["ok"], state["shutdown"]["verification"]


def _book(ts, mid="100.00", uid=1):
    m = D(mid)
    return OrderBookSnapshot("BTCUSDT", ts, (OrderBookLevel(m - D("0.01"), D("5")),), (OrderBookLevel(m + D("0.01"), D("5")),), "t", uid)


async def _runtime(tmp_path, alerts):
    cfg = load_paper_config(write_config(tmp_path / "cfg.yaml", tmp_path / "l.db"))
    clock = RuntimeClock(replay=True)
    clock.observe(T0)
    market = MarketDataService(cfg.symbols, cfg.interval, clock=clock.now)

    async def alert(severity, title, detail):
        alerts.append((severity, title, detail))

    runtime = PaperTradingRuntime(cfg, market=market, ledger=Ledger(tmp_path / "l.db", now=clock.now), rules={"BTCUSDT": RULES},
                                  strategy=BreakoutIgnitionStrategy(), clock=clock, alert=alert)
    await runtime.restore()
    return runtime, market, clock


async def _feed(runtime, market, event):
    await market.on_event(event)
    for e in await market.take(0):
        await runtime.process_event(e)


async def test_blocked_liquidation_is_retried_escalated_and_completed(tmp_path):
    alerts = []
    runtime, market, clock = await _runtime(tmp_path, alerts)
    await _feed(runtime, market, BookEvent(_book(T0)))
    await runtime.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("2"), order_type=OrderType.LIMIT,
                                limit_price=D("100.01"), time_in_force=TimeInForce.IOC, intent="open_long")
    await _feed(runtime, market, BookEvent(_book(T0 + timedelta(seconds=1), uid=2)))
    assert runtime._has_position("BTCUSDT")

    # Market data goes stale, then the kill switch fires.
    runtime.ownership.renew_if_due(through=T0 + timedelta(seconds=20))  # a live process keeps its lease
    clock.observe(T0 + timedelta(seconds=20))
    runtime.kill_switch.engage("maximum drawdown reached")
    await runtime._on_kill("maximum drawdown reached")
    assert "BTCUSDT" in runtime.liquidations
    assert runtime.liquidations["BTCUSDT"]["last_block"].startswith("market_data")

    runtime.ownership.renew_if_due(through=T0 + timedelta(seconds=60))  # a live process keeps its lease
    clock.observe(T0 + timedelta(seconds=60))
    await runtime._drive_liquidations()
    assert any(t == "liquidation blocked" for _, t, _ in alerts)  # escalated, not silent

    # Fresh data returns: the obligation is executed without operator action.
    await _feed(runtime, market, BookEvent(_book(T0 + timedelta(seconds=61), mid="99.00", uid=3)))
    await _feed(runtime, market, BookEvent(_book(T0 + timedelta(seconds=62), mid="99.00", uid=4)))
    assert not runtime._has_position("BTCUSDT")
    assert "BTCUSDT" not in runtime.liquidations
    report = await runtime.drain_and_shutdown()
    assert report["verification"]["ok"], report


async def test_shutdown_discards_only_beyond_budget_and_reports_it(tmp_path):
    alerts = []
    runtime, market, clock = await _runtime(tmp_path, alerts)
    for i in range(50):
        await market.on_event(TradeEvent(Tick("BTCUSDT", T0 + timedelta(seconds=i), D("100"), D("0.1"), "buy", "t", trade_id=str(i))))
    report = await runtime.drain_and_shutdown(timeout_seconds=0)
    assert report["drained_events"] == 0 and report["discarded_events"] == 50  # explicit disposition
    report2 = await runtime.drain(timeout_seconds=5)
    assert report2 == {"drained_events": 0, "failed_events": 0, "discarded_events": 0}
