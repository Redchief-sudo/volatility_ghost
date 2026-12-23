"""Rev.2.5: balances move by the venue's reported quote amount (Kraken rounds
a trade's ``cost`` to the pair's cost_decimals), not by quantity x price."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal as D

from core.constants import OrderSide
from execution.disposition import fill_from_trade
from execution.exchange.base import VenueTrade
from execution.order_state import Fill
from portfolio.accounting import Instrument, Portfolio

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _trade(side, cost):
    return VenueTrade("T1", "c1", "O1", "BTCUSD", side, D("0.00012345"), D("43210.1"), D("0.01"), "USD", "taker", T0, cost=cost)


def test_cash_moves_by_venue_cost_on_both_sides():
    book = Portfolio([Instrument.parse("BTCUSD", {"BTCUSD": ("BTC", "USD")})])
    book.deposit("USD", D("100"))
    buy = Fill("b", "c1", "BTCUSD", OrderSide.BUY, D("0.00012345"), D("43210.1"), D("0.01"), "USD", "taker", T0, cost=D("5.33429"))
    book.apply_fill(buy)
    assert book.balances["USD"] == D("100") - D("5.33429") - D("0.01")
    sell = Fill("s", "c2", "BTCUSD", OrderSide.SELL, D("0.00012345"), D("43210.1"), D("0.01"), "USD", "taker", T0, cost=D("5.33428"))
    book.apply_fill(sell)
    assert book.balances["USD"] == D("100") - D("5.33429") - D("0.01") + D("5.33428") - D("0.01")
    assert book.balances["BTC"] == 0


def test_without_cost_notional_is_quantity_times_price():
    assert _trade(OrderSide.BUY, None).notional == D("0.00012345") * D("43210.1")


def test_fill_from_trade_carries_the_venue_cost_into_terms():
    fill = fill_from_trade(_trade(OrderSide.BUY, D("5.33429")))
    assert fill.cost == D("5.33429") and fill.notional == D("5.33429")
    other = fill_from_trade(_trade(OrderSide.BUY, D("5.33430")))
    assert fill.terms() != other.terms()  # a differing venue cost is a fill conflict, not silently equal
