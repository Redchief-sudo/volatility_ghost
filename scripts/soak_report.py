"""Audit a paper-trading ledger (during or after a soak run).

Checks, each a hard invariant:
  1. every fill references a known order with the same symbol and side
  2. each order's filled quantity == sum of its fills; never above order qty
  3. ledger-rebuilt balances are non-negative
  4. (optional, --state-url) ledger-rebuilt balances == runtime-reported balances
  5. no order left open longer than --max-open-minutes
  6. equity snapshots have no gap longer than --max-gap-minutes
  7. the hash-chained audit trail verifies (no edited, inserted or deleted
     rows); with --expect-head SEQ:HASH (from a logged ``ledger_chain_head``)
     it also proves the ledger was not truncated or rewritten after that point

Prints a JSON report; exits 1 if any invariant fails.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from persistence.ledger import Ledger
from portfolio.accounting import Instrument, Portfolio


def audit(
    ledger_path: Path,
    *,
    max_open_minutes: float,
    max_gap_minutes: float,
    now: datetime | None = None,
    runtime_balances: dict[str, str] | None = None,
    expect_head: tuple[int, str] | None = None,
) -> dict[str, Any]:
    if not ledger_path.is_file():
        raise FileNotFoundError(ledger_path)
    ledger = Ledger(ledger_path)
    try:
        chain = ledger.verify_chain(expect_head=expect_head)
        orders = {o.client_order_id: o for o in ledger.load_orders()}
        fills = ledger.load_fills()
        deposits = ledger.deposits()
        equity = ledger.equity_history(limit=10_000_000)
        kill = ledger.load_kill_switch()
    finally:
        ledger.close()
    now = now or datetime.now(timezone.utc)
    failures: list[str] = [f"audit chain: {p}" for p in chain["problems"]]

    by_order: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
    for fill in fills:
        order = orders.get(fill.client_order_id)
        if order is None:
            failures.append(f"fill {fill.fill_id} references unknown order {fill.client_order_id}")
            continue
        if order.symbol != fill.symbol or order.side is not fill.side:
            failures.append(f"fill {fill.fill_id} symbol/side mismatch with order {order.client_order_id}")
        by_order[fill.client_order_id] += fill.quantity
    for cid, order in orders.items():
        filled = by_order.get(cid, Decimal("0"))
        if filled != order.filled_quantity:
            failures.append(f"order {cid}: recorded filled {order.filled_quantity} != sum of fills {filled}")
        if filled > order.quantity:
            failures.append(f"order {cid}: overfilled {filled} > {order.quantity}")
        if order.status.is_open and now - order.created_at > timedelta(minutes=max_open_minutes):
            failures.append(f"order {cid} open for {(now - order.created_at)} (status {order.status.value})")

    portfolio = Portfolio({Instrument.parse(f.symbol) for f in fills} | {Instrument.parse(o.symbol) for o in orders.values()})
    for asset, amount in deposits:
        portfolio.deposit(asset, amount)
    for fill in fills:
        try:
            portfolio.apply_fill(fill)
        except ValueError as exc:
            failures.append(f"accounting replay failed at {fill.fill_id}: {exc}")
            break
    balances = portfolio.nonzero_balances()
    for asset, amount in balances.items():
        if amount < 0:
            failures.append(f"negative balance {asset}={amount}")
    if runtime_balances is not None:
        expected = {a: str(v) for a, v in balances.items()}
        if {a: str(Decimal(v)) for a, v in runtime_balances.items()} != {a: str(Decimal(v)) for a, v in expected.items()}:
            failures.append(f"runtime balances {runtime_balances} != ledger-rebuilt {expected}")

    gaps = []
    for (t0, _), (t1, _) in zip(equity, equity[1:]):
        if t1 - t0 > timedelta(minutes=max_gap_minutes):
            gaps.append({"from": t0.isoformat(), "to": t1.isoformat(), "minutes": round((t1 - t0).total_seconds() / 60, 1)})
    if gaps:
        failures.append(f"{len(gaps)} equity snapshot gap(s) > {max_gap_minutes} min (runtime down or stalled)")

    peak, max_dd = Decimal("0"), Decimal("0")
    for _, value in equity:
        peak = max(peak, value)
        if peak > 0:
            max_dd = max(max_dd, (peak - value) / peak)
    status_counts: dict[str, int] = defaultdict(int)
    intents: dict[str, int] = defaultdict(int)
    for order in orders.values():
        status_counts[order.status.value] += 1
        intents[order.intent] += 1
    return {
        "ok": not failures,
        "failures": failures,
        "span": {"first": equity[0][0].isoformat() if equity else None, "last": equity[-1][0].isoformat() if equity else None, "hours": round((equity[-1][0] - equity[0][0]).total_seconds() / 3600, 2) if len(equity) > 1 else 0},
        "equity": {"start": str(equity[0][1]) if equity else None, "last": str(equity[-1][1]) if equity else None, "max_drawdown": str(max_dd.quantize(Decimal("0.0001")))},
        "balances": {a: str(v) for a, v in balances.items()},
        "positions": {s: {"qty": str(p.quantity), "realized_pnl": str(p.realized_pnl.quantize(Decimal("0.0000000001"))), "fees_quote": str(p.fees_quote)} for s, p in portfolio.positions.items() if p.quantity or p.realized_pnl},
        "orders": {"total": len(orders), "by_status": dict(status_counts), "by_intent": dict(intents)},
        "fills": {"total": len(fills), "maker": sum(1 for f in fills if f.liquidity == "maker"), "taker": sum(1 for f in fills if f.liquidity == "taker")},
        "equity_gaps": gaps,
        "kill_switch": {"engaged": kill[0], "reason": kill[1]},
        "audit_chain": {"ok": chain["ok"], "entries": chain["entries"], "head": chain["head"], "mode": chain["mode"]},
    }


async def _fetch_balances(url: str) -> dict[str, str]:
    import aiohttp

    async with aiohttp.ClientSession() as session:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as response:
            response.raise_for_status()
            return (await response.json())["balances"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("ledger", type=Path)
    parser.add_argument("--state-url", help="e.g. http://127.0.0.1:8787/state to cross-check the live runtime")
    parser.add_argument("--max-open-minutes", type=float, default=10.0)
    parser.add_argument("--max-gap-minutes", type=float, default=5.0)
    parser.add_argument("--expect-head", help="SEQ:HASH from a logged ledger_chain_head event")
    args = parser.parse_args(argv)
    expect_head = None
    if args.expect_head:
        seq, _, digest = args.expect_head.partition(":")
        expect_head = (int(seq), digest)
    runtime_balances = asyncio.run(_fetch_balances(args.state_url)) if args.state_url else None
    report = audit(
        args.ledger,
        max_open_minutes=args.max_open_minutes,
        max_gap_minutes=args.max_gap_minutes,
        runtime_balances=runtime_balances,
        expect_head=expect_head,
    )
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
