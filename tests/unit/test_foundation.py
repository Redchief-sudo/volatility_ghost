from decimal import Decimal

import pytest

from core.exceptions import MarketDataError
from core.models import ExecutionPlan
from data.feeds.normalization import normalize_bar
from execution.executor import PaperExecutionEngine
from execution.orders import ExchangeRules


def test_normalize_bar_rejects_invalid_ohlc_relationships():
    with pytest.raises(MarketDataError, match="OHLC"):
        normalize_bar(
            {
                "timestamp": "2026-01-01T00:00:00Z",
                "open": 100,
                "high": 99,
                "low": 98,
                "close": 100,
            },
            symbol="BTCUSDT",
            source="test",
        )


def test_paper_execution_applies_rounding_fees_and_adverse_slippage():
    engine = PaperExecutionEngine(
        starting_cash=1_000,
        fee_bps=10,
        slippage_bps=5,
        rules=ExchangeRules(
            quantity_step=Decimal("0.01"),
            minimum_quantity=Decimal("0.01"),
            minimum_notional=Decimal("10"),
        ),
    )
    result = engine.execute_plan(
        ExecutionPlan(symbol="BTCUSDT", side="buy", size=1.239, entry=100),
        mark_price=100,
    )

    assert result["status"] == "filled"
    assert result["size"] == 1.23
    assert result["fill_price"] == 100.05
    assert result["fee"] > 0


def test_paper_execution_rejects_below_minimum_without_mutating_balance():
    engine = PaperExecutionEngine(
        starting_cash=1_000,
        rules=ExchangeRules(
            quantity_step=Decimal("0.01"),
            minimum_quantity=Decimal("0.1"),
            minimum_notional=Decimal("10"),
        ),
    )
    result = engine.execute_plan(
        ExecutionPlan(symbol="BTCUSDT", side="buy", size=0.01, entry=100),
        mark_price=100,
    )

    assert result["status"] == "rejected"
    assert result["cash"] == 1_000
    assert result["position"] == 0
