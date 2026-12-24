"""Operator reset of a latched kill switch (docs/RUNBOOK_RECOVERY.md, section 2).

    python -m scripts.reset_kill_switch --config CFG --operator NAME --reason TEXT

With the trading runtime stopped: restores and reconciles the runtime (ownership,
checkpoint verification, venue reconciliation) and refuses unless the books are
provably consistent by PaperTradingRuntime.full_reconciliation (ledger == venue
exactly, attributable history, locked funds, venue-held stops), no held fills,
external checkpoints healthy. Then it clears the switch with the
operator's identity and reason, anchors it, and hands ownership back. It never
trades or cancels anything.
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from core.paper_config import load_paper_config
from data.feeds.live.service import MarketDataService
from persistence.ledger import Ledger
from runtime.bootstrap import configured_rules
from runtime.paper import PaperTradingRuntime, RuntimeClock
from strategies.registry import get_strategy


async def _run(args: argparse.Namespace) -> int:
    cfg = load_paper_config(args.config)
    ledger = Ledger(cfg.ledger_path)
    runtime = PaperTradingRuntime(cfg, market=MarketDataService(cfg.symbols, cfg.interval), ledger=ledger, rules=configured_rules(cfg),
                                  strategy=get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params), clock=RuntimeClock())
    try:
        await runtime.restore()
        if not runtime.kill_switch.engaged:
            print("kill switch is not engaged: nothing to do")
            runtime.end_maintenance()
            return 0
        # The same single authority the shutdown verification and checkpoint
        # recovery use: exact books, venue-held protection, locked funds,
        # complete open-order agreement, attributable history.
        full = await runtime.full_reconciliation()
        problems = list(full["problems"])
        if runtime.orders.pending_fills:
            problems.append(f"{len(runtime.orders.pending_fills)} fill(s) awaiting booking")
        if not runtime.checkpoints.healthy:
            problems.append(f"checkpoints unhealthy: {runtime.checkpoints.last_error}")
        if problems:
            print("refusing to reset the kill switch: " + "; ".join(problems), file=sys.stderr)
            runtime.end_maintenance()
            return 2
        previous = runtime.kill_switch.reason
        runtime.kill_switch.reset(f"reset by {args.operator}: {args.reason} (was: {previous})")
        runtime.end_maintenance()
        print(f"kill switch reset by {args.operator} (was: {previous})")
        return 0
    finally:
        ledger.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    if not args.operator.strip() or not args.reason.strip():
        parser.error("operator and reason are required")
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
