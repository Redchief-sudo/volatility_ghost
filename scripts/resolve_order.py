"""Operator workflow for an order automation could not resolve.

    python -m scripts.resolve_order --config CFG --order CLIENT_ORDER_ID \
        --operator NAME --evidence TEXT

Follow docs/RUNBOOK_RECOVERY.md first. Runs with the trading runtime stopped
(ownership is required, so this refuses while the runtime holds the ledger).

It never sets an order's status (IA-EXT-01). Operator authority is not
financial proof, so every disposition goes through the one authoritative
evidence path. The tool:

1. restores the runtime, which reconciles every order against the venue and
   books any execution found in venue history under the venue's trade id;
2. re-runs the authoritative disposition for the order (venue answer, then
   the DispositionResolver's complete-history VOID rules);
3. records the operator's identity and out-of-band evidence in the audited
   ledger as an attestation event, which does not change the order;
4. reports the outcome and hands ownership back without trading or
   cancelling anything.

Exit codes: 0 when the order is resolved by venue evidence; 3 when it is still
unresolved (the remaining evidence gaps are printed); 2 on usage errors.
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

UNRESOLVED = 3


async def _run(args: argparse.Namespace) -> int:
    cfg = load_paper_config(args.config)
    clock = RuntimeClock()
    ledger = Ledger(cfg.ledger_path)
    runtime = PaperTradingRuntime(cfg, market=MarketDataService(cfg.symbols, cfg.interval), ledger=ledger, rules=configured_rules(cfg),
                                  strategy=get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params), clock=clock)
    try:
        await runtime.restore()
        order = runtime.orders.orders.get(args.order)
        if order is None:
            print(f"unknown order {args.order}", file=sys.stderr)
            runtime.end_maintenance()
            return 2
        if order.status.is_open:
            await runtime.orders.reconcile_open_orders()  # the authoritative path, once more
        await runtime.orders.record_operator_attestation(args.order, operator=args.operator, evidence=args.evidence)
        reasons = runtime.orders.unresolved.get(args.order)
        runtime.end_maintenance()
        if not order.status.is_open:
            print(f"{args.order} resolved by venue evidence as {order.status.value} ({order.reason}); attestation recorded")
            return 0
        why = "; ".join(reasons) if reasons else "the venue still reports the order working"
        print(f"{args.order} remains {order.status.value} and contained: {why}. Attestation recorded; "
              "obtain the missing venue evidence (docs/RUNBOOK_RECOVERY.md, section 1).", file=sys.stderr)
        return UNRESOLVED
    finally:
        ledger.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--order", required=True)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--evidence", required=True, help="out-of-band venue evidence (ticket id, UI screenshot reference)")
    args = parser.parse_args(argv)
    if not args.operator.strip() or not args.evidence.strip():
        parser.error("operator and evidence are required")
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
