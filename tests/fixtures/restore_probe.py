"""Run one runtime restore against an existing ledger (crash-during-restore test).

    python -m tests.fixtures.restore_probe CONFIG LEDGER
Prints ``RESTORING`` just before ``restore()`` and ``RESTORED <json>`` after it,
with the reconciliation result. The event clock is set to just after the
previous owner's lease (the only time a takeover is allowed).
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

from core.paper_config import load_paper_config, with_ledger
from data.feeds.live.service import MarketDataService
from persistence.ledger import Ledger
from runtime.bootstrap import configured_rules
from runtime.paper import PaperTradingRuntime, RuntimeClock
from strategies.registry import get_strategy
from tests.fixtures.synthetic_market import T0


async def main(config: Path, ledger_path: Path) -> int:
    cfg = with_ledger(load_paper_config(config), ledger_path)
    clock = RuntimeClock(replay=True)
    clock.observe(T0)
    ledger = Ledger(ledger_path, now=clock.now)
    owner = ledger.ownership()
    if owner is not None:
        clock.observe(owner["lease_expires_at"])
    market = MarketDataService(cfg.symbols, cfg.interval, clock=clock.now)
    runtime = PaperTradingRuntime(cfg, market=market, ledger=ledger, rules=configured_rules(cfg),
                                  strategy=get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params), clock=clock)
    print("RESTORING", flush=True)
    await runtime.restore()
    result = await runtime.reconcile(engage_on_mismatch=False)
    venue = await runtime.venue.get_account_balances()
    print("RESTORED " + json.dumps({"reconcile": result["status"], "ledger": {a: str(v) for a, v in runtime.portfolio.nonzero_balances().items()},
                                    "venue": {a: str(v) for a, v in venue.items()}, "open_dispatches": len(ledger.open_dispatches()),
                                    "token": runtime.ownership.token}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main(Path(sys.argv[1]), Path(sys.argv[2]))))
