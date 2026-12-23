"""REVIEW R5: paper venue stamps trades with market-data time (book/tick
timestamp), while evidence windows use the runtime clock. With latency_ms=0
an execution is stamped before its own dispatch and drops out of the
ambiguity window and out of book_from_venue_history."""
from __future__ import annotations

from decimal import Decimal

from core.constants import OrderSide, OrderStatus, OrderType
from execution.disposition import DispositionResolver, LedgerView
from execution.order_manager import OrderManager
from persistence.ledger import Ledger
from tests.fixtures.fencing import owned
from tests.unit.test_simulator import make, T0

D = Decimal


async def test_execution_stamped_before_dispatch_is_outside_evidence_window(tmp_path):
    sim, clock, state, fills = make(latency=0)
    sim.start_fresh(T0)
    clock.advance(5000)  # the last book is 5 s old (normal on a quiet market)
    ledger = Ledger(tmp_path / "l.db", now=clock)
    ledger.seed_deposit_once("USDT", D("100000"))
    lost = []

    async def lost_sink(fill):  # fill notification lost (client crashed / stream dropped)
        lost.append(fill)

    sim.fill_sink = lost_sink
    real = sim.place_market_order

    async def timeout_after_accept(*a, **k):
        await real(*a, **k)
        raise TimeoutError("response lost")

    sim.place_market_order = timeout_after_accept
    manager = OrderManager(sim, ledger, fence=owned(ledger, sim, clock), clock=clock,
                           resolver=DispositionResolver(sim, lambda o: ("USDT", D("0")), clock))
    order = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    assert order.status is OrderStatus.UNKNOWN and lost, "order executed at venue"
    trade = sim.trades[0]
    dispatch = ledger.last_dispatch(order.client_order_id)
    print("trade ts", trade.timestamp, "dispatch ts", dispatch["ts"])
    clock.advance(20000)
    view = LedgerView(fills={}, orders={order.client_order_id: order}, balances={"USDT": D("100000")}, deposit_references={},
                      pending_fills=0, instruments={"BTCUSDT": ("BTC", "USDT")})
    verdict = await manager.resolver.evaluate(order, dispatch, view)
    print("verdict reasons:", verdict.reasons)
    booked = await manager.book_from_venue_history(order)
    print("book_from_venue_history booked:", booked)
    assert any("execution" in r for r in verdict.reasons), "venue history evidence missed the order's own execution; only balances blocked VOID"


async def test_two_offsetting_executed_orders_both_voided(tmp_path):
    from tests.unit.test_simulator import book
    sim, clock, state, fills = make(latency=0, maker="0", taker="0")
    state["book"] = book(T0, [("100.00", "5")], [("100.00", "5")])  # locked book snapshot
    sim.start_fresh(T0)
    clock.advance(5000)
    ledger = Ledger(tmp_path / "l.db", now=clock)
    ledger.seed_deposit_once("USDT", D("100000"))
    sim.fund("USDT", D("100000"), "seed", T0)

    async def lost_sink(fill):
        pass

    sim.fill_sink = lost_sink
    real = sim.place_market_order

    async def timeout_after_accept(*a, **k):
        await real(*a, **k)
        raise TimeoutError("response lost")

    sim.place_market_order = timeout_after_accept
    manager = OrderManager(sim, ledger, fence=owned(ledger, sim, clock), clock=clock,
                           resolver=DispositionResolver(sim, lambda o: ("USDT", D("0")), clock))
    x = await manager.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("1"), order_type=OrderType.MARKET, intent="open_long")
    y = await manager.submit(symbol="BTCUSDT", side=OrderSide.SELL, quantity=D("1"), order_type=OrderType.MARKET, intent="exit")
    print("venue trades:", [(t.client_order_id, t.side.value, str(t.quantity), t.timestamp.isoformat()) for t in sim.trades])
    clock.advance(20000)
    manager.ledger_view = lambda: LedgerView(fills={}, orders=dict(manager.orders), balances={"USDT": D("100000")},
                                             deposit_references={"seed": ("USDT", D("100000"))}, pending_fills=0,
                                             instruments={"BTCUSDT": ("BTC", "USDT")})
    await manager.reconcile_open_orders()
    print("statuses:", x.status.value, y.status.value)
    assert not (x.status is OrderStatus.VOID and y.status is OrderStatus.VOID), "two executed orders voided"
