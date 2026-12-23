"""Regression tests for the defects found in the Rev.1 audit."""
from __future__ import annotations

import io
import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core.constants import OrderStatus
from core.logging_setup import JsonFormatter
from core.models import MarketSnapshot
from core.orchestrator import Orchestrator
from data.quality import check_bar_quality
from data.tick_database import TickDatabase
from data.tick_normalization import Tick, normalize_order_book
from execution.algorithms import VWAPAlgorithm
from execution.exchange.binance import BinanceSpotClient
from execution.exchange.bybit import BybitSpotClient
from execution.executor import PaperExecutionEngine
from risk.kill_switch import KillSwitch
from risk.limits import RiskLimits, RiskLimitState
from risk.sizing import RiskManager
from strategies.ai_ensemble import AIEnsembleStrategy
from strategies.breakout_ignition import BreakoutIgnitionStrategy
from strategies.volatility_fade import VolatilityFadeStrategy


# 1 ------------------------------------------------------------------------
def test_paper_engine_isolates_positions_per_symbol():
    engine = PaperExecutionEngine(starting_cash=10_000)
    engine.execute_plan({"symbol": "BTCUSDT", "side": "buy", "size": 0.01, "entry": 50_000}, 50_000)
    result = engine.execute_plan({"symbol": "ETHUSDT", "side": "sell", "size": 0.01, "entry": 3_000}, 3_000)
    assert result["status"] == "rejected"
    assert result["reason"] == "insufficient position"
    assert engine.position_of("BTCUSDT") == Decimal("0.01")
    assert engine.realized_pnl == 0


def test_paper_engine_equity_requires_marks_for_multiple_positions():
    engine = PaperExecutionEngine(starting_cash=10_000)
    engine.execute_plan({"symbol": "BTCUSDT", "side": "buy", "size": 0.01, "entry": 50_000}, 50_000)
    engine.execute_plan({"symbol": "ETHUSDT", "side": "buy", "size": 0.1, "entry": 3_000}, 3_000)
    with pytest.raises(ValueError):
        engine.equity(51_000)
    assert engine.equity({"BTCUSDT": 51_000, "ETHUSDT": 3_000}) == pytest.approx(10_010)


# 2/3/4 --------------------------------------------------------------------
def test_binance_unknown_execution_code_is_not_a_rejection():
    payload = {"code": -1007, "msg": "Timeout waiting for response from backend server."}
    from execution.exchange.binance import _Response

    assert _Response(408, payload, None).uncertain
    assert _Response(503, {}, None).uncertain
    assert _Response(None, None, "reset").uncertain
    assert not _Response(400, {"code": -2010, "msg": "insufficient balance"}, None).uncertain


def test_binance_fill_price_and_fee_parsed_from_real_fields():
    result = BinanceSpotClient._result(
        {
            "status": "FILLED",
            "orderId": 7,
            "executedQty": "0.5",
            "cummulativeQuoteQty": "25000",
            "fills": [
                {"price": "49990", "qty": "0.2", "commission": "0.0002", "commissionAsset": "BTC"},
                {"price": "50006.67", "qty": "0.3", "commission": "0.0003", "commissionAsset": "BTC"},
            ],
        },
        "cid",
    )
    assert result.status is OrderStatus.FILLED
    assert result.average_price == Decimal("50000")
    assert result.cumulative_fee == Decimal("0.0005")
    assert result.fee_asset == "BTC"


def test_partial_fill_then_cancel_keeps_fill_quantity():
    binance = BinanceSpotClient._result({"status": "CANCELED", "orderId": 1, "executedQty": "0.3", "cummulativeQuoteQty": "30"}, "x")
    assert binance.status is OrderStatus.CANCELED
    assert binance.filled_quantity == Decimal("0.3")
    assert binance.average_price == Decimal("100")
    bybit = BybitSpotClient._order_from_row(
        {"orderStatus": "PartiallyFilledCanceled", "orderId": "9", "cumExecQty": "0.3", "avgPrice": "100", "cumExecFee": "0.03"},
        "x",
        {},
    )
    assert bybit.status is OrderStatus.CANCELED
    assert bybit.filled_quantity == Decimal("0.3")
    assert not bybit.status.is_open


# 5 ------------------------------------------------------------------------
class _Clock:
    def __init__(self, now: datetime):
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def test_daily_loss_limit_resets_at_utc_midnight():
    clock = _Clock(datetime(2026, 1, 1, 23, 0, tzinfo=timezone.utc))
    limits = RiskLimits(10_000, 0.02, 0.5, clock=clock)
    assert limits.trading_allowed(9_850) == (True, None)
    assert limits.trading_allowed(9_790) == (False, "daily loss limit reached")
    clock.now += timedelta(hours=2)
    assert limits.trading_allowed(9_790) == (True, None)  # new day baseline
    assert limits.trading_allowed(9_590) == (False, "daily loss limit reached")


# 6 ------------------------------------------------------------------------
class _MemStore:
    def __init__(self):
        self.kill: tuple[bool, str | None] = (False, None)
        self.risk: RiskLimitState | None = None

    def load_kill_switch(self):
        return self.kill

    def save_kill_switch(self, engaged, reason):
        self.kill = (engaged, reason)

    def load_risk_state(self):
        return self.risk

    def save_risk_state(self, state):
        self.risk = RiskLimitState(state.peak_equity, state.day, state.day_start_equity)


def test_kill_switch_and_peak_survive_restart():
    store = _MemStore()
    KillSwitch(store=store).engage("maximum drawdown reached")
    assert not KillSwitch(store=store).permits_trading()
    limits = RiskLimits(10_000, 0.5, 0.1, store=store)
    limits.trading_allowed(12_000)
    restarted = RiskLimits(10_000, 0.5, 0.1, store=store)
    assert restarted.peak_equity == Decimal("12000")
    assert restarted.trading_allowed(10_700) == (False, "maximum drawdown reached")


# 7 ------------------------------------------------------------------------
def test_tick_database_round_trips_exact_decimals(tmp_path):
    db = TickDatabase(tmp_path / "ticks.db")
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
    tick = Tick("BTCUSDT", ts, Decimal("100.12345678901"), Decimal("0.00000001"), "buy", "binance", False, "1")
    assert db.insert_ticks([tick, tick]) == 1  # duplicate trade id ignored
    [loaded] = db.ticks("BTCUSDT")
    assert loaded.price == Decimal("100.12345678901")
    assert loaded.size == Decimal("0.00000001")
    db.close()


def test_order_book_asks_sorted_ascending():
    book = normalize_order_book(
        {"timestamp": 1_700_000_000_000, "bids": [["99", "1"], ["100", "1"]], "asks": [["102", "1"], ["101", "1"], ["103", "0"]]},
        symbol="BTCUSDT",
        source="t",
    )
    assert book.best_bid() == Decimal("100")
    assert book.best_ask() == Decimal("101")
    assert len(book.asks) == 2  # zero-size level dropped


# 8 ------------------------------------------------------------------------
def test_historical_bars_are_not_stale():
    bars = [MarketSnapshot("BTCUSDT", f"2025-01-01T0{i}:00:00Z", 100, 101, 99, 100) for i in range(5)]
    assert check_bar_quality(bars, "BTCUSDT", 3600).stale_count == 0
    late = datetime(2025, 1, 1, 6, 10, tzinfo=timezone.utc)
    assert check_bar_quality(bars, "BTCUSDT", 3600, 60, as_of=late).stale_count == 1


# 9 ------------------------------------------------------------------------
def test_json_formatter_keeps_extras_and_escapes():
    buffer = io.StringIO()
    logger = logging.getLogger("rev2.test.json")
    handler = logging.StreamHandler(buffer)
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.propagate = False
    logger.warning('order "rejected"', extra={"client_order_id": "abc", "qty": Decimal("0.1")})
    record = json.loads(buffer.getvalue())
    assert record["event"] == 'order "rejected"'
    assert record["client_order_id"] == "abc"
    assert record["qty"] == "0.1"


# 10 -----------------------------------------------------------------------
def test_orchestrator_rejects_inverted_stop_and_naked_sell():
    orchestrator = Orchestrator(BreakoutIgnitionStrategy(), RiskManager(0.01, 0.2))
    buy = orchestrator.process(10_000, 106, 110, [100, 101, 102, 103, 106])
    assert buy["plan"] is None and "stop_loss below entry" in buy["plan_rejection"]
    sell = orchestrator.process(10_000, 93, 95, [100, 99, 98, 97, 93])
    assert sell["plan"] is None and "no long position" in sell["plan_rejection"]
    close = orchestrator.process(10_000, 93, 95, [100, 99, 98, 97, 93], current_position=0.5)
    assert close["plan"]["side"] == "sell" and close["plan"]["size"] == 0.5


# 11/12 --------------------------------------------------------------------
def test_volatility_fade_strength_is_graded():
    strategy = VolatilityFadeStrategy(threshold=0.02)
    base = [100, 101, 99, 100, 101, 100]
    strengths = [strategy.generate_signal(base + [p]).strength for p in (102.5, 104, 107)]
    assert strengths[0] < strengths[1] < strengths[2] == 1.0


def test_ai_ensemble_uses_volume_spike_regime():
    prices = [100 * (1.002**i) for i in range(40)]
    calm = [100.0] * 40
    spike = [100.0] * 39 + [5_000.0]
    strategy = AIEnsembleStrategy(minimum_return=0.005, minimum_confidence=0.0)
    assert strategy.generate_signal(prices, volumes=calm).signal == "buy"
    assert strategy.generate_signal(prices, volumes=spike).signal == "neutral"


# 13 -----------------------------------------------------------------------
@pytest.mark.parametrize("slices", [1, 3, 8, 10, 37])
def test_vwap_slices_sum_exactly(slices):
    total = Decimal("1.23456789")
    assert sum(s.quantity for s in VWAPAlgorithm().schedule(total, 60, slices)) == total
