from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core.constants import OrderSide
from core.exceptions import ConfigurationError
from data.indicators.volatility import average_true_range
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot
from execution.orders import ExchangeRules
from execution.venue_rules import parse_binance_rules, parse_bybit_rules, resolve_rules
from risk.kill_switch import KillSwitch
from risk.pretrade import OrderRequest, PreTradeContext, PreTradeLimits, PreTradeRiskGate

D = Decimal
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
RULES = ExchangeRules(D("0.001"), D("0.001"), D("5"), D("0.01"))
LIMITS = PreTradeLimits(D("1000"), D("0.5"), D("20"), D("5"), D("100"), 2, 3)


def ctx(**kw):
    book = OrderBookSnapshot("BTCUSDT", NOW, (OrderBookLevel(D("99.99"), D("5")),), (OrderBookLevel(D("100.01"), D("5")),), "t")
    base = dict(now=NOW, book=book, book_age_seconds=1.0, equity=D("10000"), gross_exposure=D("0"), free_quote=D("10000"), position_quantity=D("0"), open_orders_for_symbol=0, rules=RULES)
    base.update(kw)
    return PreTradeContext(**base)


def buy(qty="1", limit="100.05"):
    return OrderRequest("BTCUSDT", OrderSide.BUY, D(qty), D(limit) if limit else None, reduces_exposure=False)


def gate():
    return PreTradeRiskGate(LIMITS, KillSwitch())


def test_gate_accepts_valid_order():
    assert gate().check(buy(), ctx()) == (True, None)


@pytest.mark.parametrize(
    "request_,context,reason",
    [
        (buy(), ctx(book=None), "market_data"),
        (buy(), ctx(book_age_seconds=9.0), "market_data"),
        (buy("1.0005"), ctx(), "lot_size"),
        (buy(limit="100.055"), ctx(), "price_filter"),
        (buy(limit="102.00"), ctx(), "price_band"),
        (buy("0.01"), ctx(), "notional"),
        (buy("11"), ctx(), "order_notional"),
        (buy("9"), ctx(gross_exposure=D("4500")), "exposure"),
        (buy(), ctx(free_quote=D("50")), "balance"),
        (buy(), ctx(open_orders_for_symbol=2), "open_orders"),
    ],
)
def test_gate_rejections(request_, context, reason):
    ok, why = gate().check(request_, context)
    assert not ok and why.startswith(reason)


def test_wide_spread_blocks_entries_not_exits():
    wide = OrderBookSnapshot("BTCUSDT", NOW, (OrderBookLevel(D("99"), D("5")),), (OrderBookLevel(D("101"), D("5")),), "t")
    g = gate()
    assert g.check(buy(limit="101.00"), ctx(book=wide))[1].startswith("spread")
    exit_ = OrderRequest("BTCUSDT", OrderSide.SELL, D("1"), D("99.00"), reduces_exposure=True)
    assert g.check(exit_, ctx(book=wide, position_quantity=D("1"))) == (True, None)


def test_kill_switch_blocks_entries_but_allows_flattening():
    switch = KillSwitch()
    switch.engage("max drawdown")
    g = PreTradeRiskGate(LIMITS, switch)
    assert g.check(buy(), ctx())[1].startswith("kill_switch")
    exit_ = OrderRequest("BTCUSDT", OrderSide.SELL, D("1"), None, reduces_exposure=True)
    assert g.check(exit_, ctx(position_quantity=D("1"))) == (True, None)
    naked = OrderRequest("BTCUSDT", OrderSide.SELL, D("2"), None, reduces_exposure=True)
    assert g.check(naked, ctx(position_quantity=D("1")))[1].startswith("position")


def test_order_rate_throttle():
    g = gate()
    for i in range(3):
        assert g.check(buy(), ctx(now=NOW + timedelta(seconds=i)))[0]
    assert g.check(buy(), ctx(now=NOW + timedelta(seconds=5)))[1].startswith("throttle")
    assert g.check(buy(), ctx(now=NOW + timedelta(seconds=70)))[0]


def test_venue_rule_parsers():
    binance = parse_binance_rules(
        {"symbols": [{"symbol": "BTCUSDT", "status": "TRADING", "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"},
            {"filterType": "LOT_SIZE", "stepSize": "0.00001000", "minQty": "0.00001000"},
            {"filterType": "NOTIONAL", "minNotional": "5.00000000"}]},
            {"symbol": "OLDUSDT", "status": "BREAK", "filters": []}]}
    )
    assert binance == {"BTCUSDT": ExchangeRules(D("0.00001"), D("0.00001"), D("5"), D("0.01"))}
    bybit = parse_bybit_rules(
        {"result": {"list": [{"symbol": "BTCUSDT", "status": "Trading", "lotSizeFilter": {"basePrecision": "0.000001", "minOrderQty": "0.000048", "minOrderAmt": "1"}, "priceFilter": {"tickSize": "0.01"}}]}}
    )
    assert bybit["BTCUSDT"].minimum_quantity == D("0.000048")
    assert resolve_rules(["BTCUSDT"], binance, {}) == binance
    with pytest.raises(ConfigurationError):
        resolve_rules(["ETHUSDT"], binance, {})


def test_wilder_atr():
    highs = [10, 11, 12, 11, 13]
    lows = [9, 10, 10, 10, 11]
    closes = [9.5, 10.5, 11.5, 10.5, 12.5]
    assert average_true_range(highs, lows, closes, period=5) is None
    atr = average_true_range(highs, lows, closes, period=2)
    # TRs: 1.5, 2.0, 1.5, 2.5 -> seed 1.75 -> 1.625 -> 2.0625
    assert atr == pytest.approx(2.0625)
