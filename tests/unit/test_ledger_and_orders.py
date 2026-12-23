from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderStatus, OrderType
from tests.fixtures.fencing import EvidenceFreeVenueMixin, owned
from execution.exchange.base import ExchangeClient, LiveOrderResult
from execution.order_manager import OrderManager
from execution.order_state import ClientOrderIdFactory, Fill, InvalidTransition, ManagedOrder
from persistence.ledger import Ledger
from portfolio.accounting import Instrument, Portfolio
from risk.kill_switch import KillSwitch

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
D = Decimal


def _order(qty="1", cid="c1") -> ManagedOrder:
    return ManagedOrder(cid, "BTCUSDT", OrderSide.BUY, OrderType.MARKET, D(qty), "open_long")


def _fill(fid, qty, price, cid="c1", side=OrderSide.BUY, fee="0", fee_asset="USDT") -> Fill:
    return Fill(fid, cid, "BTCUSDT", side, D(qty), D(price), D(fee), fee_asset, "taker", T0)


# ------------------------------------------------------------ state machine
def test_state_machine_accumulates_partial_fills_idempotently():
    order = _order("1")
    order.transition(OrderStatus.ACCEPTED)
    assert order.apply_fill(_fill("f1", "0.4", "100"))
    assert not order.apply_fill(_fill("f1", "0.4", "100"))
    assert order.status is OrderStatus.PARTIALLY_FILLED
    order.apply_fill(_fill("f2", "0.6", "110"))
    assert order.status is OrderStatus.FILLED
    assert order.average_price == D("106")


def test_state_machine_rejects_regressions_and_overfill():
    order = _order("1")
    order.apply_fill(_fill("f1", "1", "100"))
    with pytest.raises(InvalidTransition):
        order.transition(OrderStatus.ACCEPTED)
    order2 = _order("1", "c2")
    with pytest.raises(InvalidTransition):
        order2.apply_fill(_fill("f9", "1.5", "100", cid="c2"))


def test_client_order_ids_are_unique_and_short():
    factory = ClientOrderIdFactory("vg")
    ids = {factory.new() for _ in range(5_000)}
    assert len(ids) == 5_000
    assert all(len(i) <= 36 for i in ids)


# ------------------------------------------------------------------ ledger
def test_ledger_survives_reopen_and_is_idempotent(tmp_path):
    path = tmp_path / "ledger.db"
    ledger = Ledger(path)
    assert ledger.seed_deposit_once("USDT", D("10000"))
    assert not ledger.seed_deposit_once("USDT", D("10000"))
    order = _order()
    ledger.upsert_order(order)
    order.apply_fill(_fill("f1", "1", "100"))
    assert ledger.record_fill(order, _fill("f1", "1", "100"))
    assert not ledger.record_fill(order, _fill("f1", "1", "100"))
    KillSwitch(store=ledger).engage("test halt")
    ledger.close()

    reopened = Ledger(path)
    [restored] = reopened.load_orders()
    assert restored.status is OrderStatus.FILLED
    assert restored.fill_ids == {"f1"}
    assert len(reopened.load_fills()) == 1
    assert reopened.deposits() == [("USDT", D("10000"))]
    assert KillSwitch(store=reopened).reason == "test halt"
    assert [e["status"] for e in reopened.order_events("c1")] == ["pending", "filled"]


# -------------------------------------------------------------- accounting
def test_portfolio_accounting_with_base_and_quote_fees():
    portfolio = Portfolio([Instrument.parse("BTCUSDT")])
    portfolio.deposit("USDT", D("10000"))
    # Buy 1 BTC @100, fee 0.001 BTC (Binance-style: fee on received asset)
    portfolio.apply_fill(_fill("b1", "1", "100", fee="0.001", fee_asset="BTC"))
    position = portfolio.positions["BTCUSDT"]
    assert position.quantity == D("0.999")
    assert portfolio.balances["BTC"] == D("0.999")
    assert portfolio.balances["USDT"] == D("9900")
    # Sell all @110, fee 0.10989 USDT (fee on received quote)
    portfolio.apply_fill(_fill("s1", "0.999", "110", side=OrderSide.SELL, fee="0.10989", fee_asset="USDT"))
    assert portfolio.balances["BTC"] == 0
    assert portfolio.balances["USDT"] == D("9900") + D("109.89") - D("0.10989")
    assert position.realized_pnl == D("109.89") - D("0.10989") - D("100")
    assert portfolio.equity({}, "USDT") == portfolio.balances["USDT"]


def test_portfolio_refuses_oversell():
    portfolio = Portfolio([Instrument.parse("BTCUSDT")])
    portfolio.deposit("USDT", D("1000"))
    with pytest.raises(ValueError):
        portfolio.apply_fill(_fill("s1", "1", "100", side=OrderSide.SELL))


# ------------------------------------------------------------ order manager
def _wall():
    return datetime.now(timezone.utc)


class _Venue(EvidenceFreeVenueMixin, ExchangeClient):
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls: list[str] = []

    async def place_market_order(self, symbol, side, quantity, client_order_id, *, expires_at=None):
        self.calls.append(f"market:{quantity}")
        status, filled, avg = self.responses.pop(0)
        return LiveOrderResult(status, client_order_id, "1", filled_quantity=filled, average_price=avg, cumulative_fee=D("0"), fee_asset="USDT")

    async def place_limit_order(self, *a, **k):
        raise AssertionError

    async def cancel_order(self, symbol, client_order_id):
        return LiveOrderResult(OrderStatus.CANCELED, client_order_id)

    async def get_order(self, symbol, client_order_id):
        status, filled, avg = self.responses.pop(0)
        return LiveOrderResult(status, client_order_id, "1", filled_quantity=filled, average_price=avg, cumulative_fee=D("0"), fee_asset="USDT")

    async def place_stop_order(self, *args, **kwargs):
        raise AssertionError("not used by this test double")

    async def get_balance_detail(self):
        return {}

    async def get_exchange_info(self):
        return {}

    async def get_account_balances(self):
        return {}


async def test_order_manager_writes_ahead_and_never_synthesizes_fills(tmp_path):
    """IA-EXT-06: an order snapshot's cumulative quantity is not execution
    evidence. A venue without trade-level history that reports a fill halts
    the runtime; nothing is booked under an id the venue never issued. (The
    positive path - booking from venue trade history under the venue's trade
    ids - is test_executed_but_invisible_order_is_booked_from_history_never_voided.)"""
    ledger = Ledger(tmp_path / "l.db")
    venue = _Venue([(OrderStatus.UNKNOWN, None, None), (OrderStatus.FILLED, D("0.5"), D("100")), (OrderStatus.FILLED, D("0.5"), D("100"))])
    assert not venue.capabilities().activity_audit
    manager = OrderManager(venue, ledger, fence=owned(ledger, venue, _wall))
    fills, integrity = [], []
    manager.add_fill_listener(lambda o, f: fills.append(f))
    manager.add_integrity_listener(lambda kind, detail: integrity.append(kind))
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("0.5"), order_type=OrderType.MARKET, intent="open_long")
    assert order.status is OrderStatus.UNKNOWN  # never assumed rejected
    assert ledger.load_orders(open_only=True)[0].client_order_id == order.client_order_id
    await manager.reconcile_open_orders()
    await manager.reconcile_open_orders()
    assert fills == [] and ledger.load_fills() == []
    assert integrity and set(integrity) == {"venue_execution_without_trade_evidence"}
    assert order.status is not OrderStatus.FILLED  # not marked filled without booked fills


async def test_order_manager_restore_after_restart(tmp_path):
    """After a crash the order stays open until venue evidence resolves it (no
    'abandon on restart', no operator override)."""
    now = {"t": datetime(2026, 1, 1, tzinfo=timezone.utc)}
    clock = lambda: now["t"]  # noqa: E731
    ledger = Ledger(tmp_path / "l.db", now=clock)
    venue = _Venue([(OrderStatus.ACCEPTED, D("0"), None)])
    manager = OrderManager(venue, ledger, fence=owned(ledger, venue, clock), clock=clock)
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    ledger.close()
    now["t"] += timedelta(seconds=31)  # takeover after the crashed owner's lease
    ledger2 = Ledger(tmp_path / "l.db", now=clock)
    restarted = OrderManager(venue, ledger2, fence=owned(ledger2, venue, clock), clock=clock)
    open_orders = restarted.restore()
    assert [o.client_order_id for o in open_orders] == [order.client_order_id]
    with pytest.raises(ValueError):
        await restarted.record_operator_attestation(order.client_order_id, operator="ops", evidence="")
    assert not hasattr(restarted, "resolve_by_operator"), "operator authority must not substitute for venue evidence (IA-EXT-01)"
    await restarted.record_operator_attestation(order.client_order_id, operator="ops@desk", evidence="venue UI shows cancelled, ticket 42")
    assert restarted.orders[order.client_order_id].status is OrderStatus.ACCEPTED  # unchanged: only venue evidence resolves
    event = ledger2.order_events(order.client_order_id)[-1]["detail"]
    assert event == {"event": "operator_attestation", "operator": "ops@desk", "evidence": "venue UI shows cancelled, ticket 42", "status_unchanged": "accepted"}