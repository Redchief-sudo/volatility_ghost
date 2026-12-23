from core.models import MarketSnapshot, SignalDecision
from backtesting.engine import BacktestEngine
from risk.sizing import RiskManager


class SequenceStrategy:
    def generate_signal(self, prices, volumes=None):
        if len(prices) == 2:
            return SignalDecision(signal="buy")
        if len(prices) == 3:
            return SignalDecision(signal="sell")
        return SignalDecision(signal="neutral")


def _bar(timestamp, open_price, close_price):
    return MarketSnapshot(
        symbol="BTCUSDT",
        timestamp=timestamp,
        open=open_price,
        high=max(open_price, close_price),
        low=min(open_price, close_price),
        close=close_price,
    )


def test_backtest_executes_signal_at_next_bar_open():
    bars = [
        _bar("1", 100, 100),
        _bar("2", 101, 102),
        _bar("3", 103, 104),
        _bar("4", 105, 106),
    ]
    result = BacktestEngine(
        strategy=SequenceStrategy(),
        risk_manager=RiskManager(),
        starting_cash=1_000,
    ).run(bars)

    assert result["fill_count"] == 2
    assert result["trades"][0]["timestamp"] == "3"
    assert result["trades"][0]["fill_price"] == 103.0515
    assert result["trades"][1]["timestamp"] == "4"
    assert result["trades"][1]["fill_price"] == 104.9475
    assert result["final_equity"] > 1_000


def test_backtest_rejects_insufficient_history():
    bars = [_bar("1", 100, 100)]
    engine = BacktestEngine(SequenceStrategy(), RiskManager())

    try:
        engine.run(bars)
    except ValueError as exc:
        assert "at least two bars" in str(exc)
    else:
        raise AssertionError("expected insufficient-history error")
