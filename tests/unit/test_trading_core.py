import pytest

from core.orchestrator import Orchestrator
from core.registry import ComponentRegistry
from execution.executor import PaperExecutionEngine
from risk.sizing import calculate_position_size
from strategies.breakout_ignition import generate_breakout_signal


class StubRiskManager:
    def calculate_position_size(self, balance, entry, stop_loss, risk_fraction=0.01):
        return balance * risk_fraction / abs(entry - stop_loss)


class StubStrategy:
    def __init__(self, signal):
        self.signal = signal

    def generate_signal(self, prices, volumes=None):
        return self.signal


def test_calculate_position_size_uses_risk_fraction_of_balance():
    size = calculate_position_size(10000, 100, 95, risk_fraction=0.01)
    assert size == 20.0


def test_calculate_position_size_rejects_invalid_prices():
    with pytest.raises(ValueError):
        calculate_position_size(10000, 100, 100, risk_fraction=0.01)


def test_generate_breakout_signal_returns_buy_when_price_breaks_recent_high():
    signal = generate_breakout_signal([100, 101, 102, 103, 106], lookback=3, threshold=0.01)
    assert signal == "buy"


def test_generate_breakout_signal_returns_sell_when_price_breaks_recent_low():
    signal = generate_breakout_signal([100, 99, 98, 97, 93], lookback=3, threshold=0.01)
    assert signal == "sell"


def test_orchestrator_uses_strategy_signal_and_risk_manager_to_build_decision():
    orchestrator = Orchestrator(strategy=StubStrategy("buy"), risk_manager=StubRiskManager())

    decision = orchestrator.process(
        balance=10000,
        entry=100,
        stop_loss=95,
        prices=[100, 101, 102, 106],
    )

    assert decision["signal"] == "buy"
    assert decision["size"] == 20.0


def test_paper_executor_tracks_position_and_cash():
    engine = PaperExecutionEngine(starting_cash=10000)
    plan = {"symbol": "BTCUSDT", "side": "buy", "size": 1.0, "entry": 100.0}
    result = engine.execute_plan(plan, mark_price=100.0)
    assert result["position"] == 1.0
    assert result["cash"] == 9900.0


def test_component_registry_builds_strategy_from_config():
    config = {
        "strategy": {
            "name": "breakout_ignition",
            "params": {"lookback": 2, "threshold": 0.01},
        },
        "risk": {"risk_fraction": 0.02},
    }
    registry = ComponentRegistry(config)
    strategy = registry.build_strategy()
    assert strategy.name == "breakout_ignition"


def test_component_registry_builds_risk_manager_from_config():
    config = {"risk": {"risk_fraction": 0.02}}
    registry = ComponentRegistry(config)
    risk_manager = registry.build_risk_manager()
    assert risk_manager.calculate_position_size(10000, 100, 95, risk_fraction=0.02) == pytest.approx(40.0)
