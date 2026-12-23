"""A real owner process for the split-brain test (VG-10).

Acquires ownership of a ledger and keeps submitting small orders to a paper
venue (wall clock, short lease). The test suspends it with SIGSTOP past its
lease, takes ownership from another process, resumes it with SIGCONT and
checks that nothing it does after that reaches the ledger or the venue.

    python -m tests.fixtures.stale_owner LEDGER VENUE_STORE
Prints ``READY <token>``, ``SUBMITTED <cid> <status>`` per order and
``FENCED <reason>`` before exiting with status 4.
"""
from __future__ import annotations

import asyncio
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from core.constants import OrderSide, OrderType
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot
from execution.fencing import OwnershipManager, OwnershipSettings
from execution.order_manager import OrderManager
from execution.orders import ExchangeRules
from execution.paper_venue_store import PaperVenueStore
from execution.simulator import SimulatedExchange, SimulatorConfig
from persistence.ledger import Fenced, Ledger
from portfolio.accounting import Instrument

SETTINGS = OwnershipSettings(lease_seconds=3.0, request_deadline_seconds=1.0, renew_margin_seconds=1.0)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _book(symbol: str) -> OrderBookSnapshot:
    return OrderBookSnapshot(symbol, _now(), (OrderBookLevel(Decimal("99"), Decimal("1000")),), (OrderBookLevel(Decimal("100"), Decimal("1000")),), "t", 1)


async def main(ledger_path: Path, venue_path: Path) -> int:
    ledger = Ledger(ledger_path)
    store = PaperVenueStore(venue_path)
    venue = SimulatedExchange(
        {"BTCUSDT": Instrument.parse("BTCUSDT")},
        {"BTCUSDT": ExchangeRules(Decimal("0.001"), Decimal("0.001"), Decimal("5"), Decimal("0.01"))},
        {},
        _book,
        config=SimulatorConfig(latency_ms=0),
        store=store,
    )
    if store.is_new:
        venue.start_fresh(_now())
        venue.fund("USDT", Decimal("1000000"), "test-funding", _now())
    else:
        venue.load()
    fence = OwnershipManager(ledger, venue.capabilities(), settings=SETTINGS, clock=_now)
    grant = fence.acquire()
    fence.mark_reconciled()
    orders = OrderManager(venue, ledger, fence=fence)
    venue.fill_sink = orders.on_fill
    venue.state_sink = orders.apply_venue_state
    print(f"READY {grant['token']}", flush=True)
    while True:
        try:
            fence.renew_if_due()
            order = await orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=Decimal("0.01"), order_type=OrderType.MARKET, intent="open_long")
            print(f"SUBMITTED {order.client_order_id} {order.status.value}", flush=True)
        except Fenced as exc:
            print(f"FENCED {exc}", flush=True)
            return 4
        time.sleep(0.05)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(Path(sys.argv[1]), Path(sys.argv[2]))))
