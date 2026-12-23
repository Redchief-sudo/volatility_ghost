"""Exchange conformance harness: run the real venue clients against a testnet.

Exercises every order lifecycle the runtime relies on and records the venue's
raw status strings next to our normalized mapping, so status handling and
order-type restrictions are verified against the exchange, not assumed.

    export BINANCE_TESTNET_API_KEY=... BINANCE_TESTNET_API_SECRET=...
    python3 -m scripts.venue_conformance --venue binance --symbol BTCUSDT --report binance.json

    export BYBIT_TESTNET_API_KEY=... BYBIT_TESTNET_API_SECRET=...
    python3 -m scripts.venue_conformance --venue bybit --symbol BTCUSDT --report bybit.json

Safety: testnet endpoints only unless --mainnet is given together with
--max-notional (hard cap on any order's value). Every position opened is
closed again before exit; exit code 1 if any check fails.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from decimal import ROUND_UP, Decimal
from pathlib import Path
from typing import Any

import aiohttp

from core.constants import OrderStatus
from execution.exchange.base import ExchangeClient, LiveOrderResult
from execution.exchange.binance import BinanceSpotClient
from execution.exchange.bybit import BybitSpotClient
from execution.orders import ExchangeRules
from execution.venue_rules import fetch_public_rules

TESTNET = {"binance": "https://testnet.binance.vision", "bybit": "https://api-testnet.bybit.com"}
MAINNET = {"binance": "https://api.binance.com", "bybit": "https://api.bybit.com"}


@dataclass
class Report:
    venue: str
    symbol: str
    endpoint: str
    checks: list[dict[str, Any]] = field(default_factory=list)
    raw_statuses: dict[str, str] = field(default_factory=dict)

    def check(self, name: str, ok: bool, **detail: Any) -> bool:
        self.checks.append({"check": name, "ok": bool(ok), **{k: str(v) if not isinstance(v, (int, float, bool, type(None), dict, list)) else v for k, v in detail.items()}})
        print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""), file=sys.stderr)
        return ok

    @property
    def ok(self) -> bool:
        return all(c["ok"] for c in self.checks)

    def to_dict(self) -> dict[str, Any]:
        return {"venue": self.venue, "symbol": self.symbol, "endpoint": self.endpoint, "ok": self.ok, "checks": self.checks, "raw_statuses": self.raw_statuses}


def _raw_status(result: LiveOrderResult) -> str | None:
    raw = result.raw or {}
    if "status" in raw:
        return str(raw["status"])
    rows = ((raw.get("result") or {}).get("list")) if isinstance(raw.get("result"), dict) else None
    if rows:
        return str(rows[0].get("orderStatus"))
    return None


def min_viable_quantity(rules: ExchangeRules, price: Decimal, buffer: Decimal = Decimal("1.2")) -> Decimal:
    """Smallest quantity on step that clears min qty and min notional (with buffer)."""
    needed = max(rules.minimum_quantity, (rules.minimum_notional * buffer) / price if rules.minimum_notional > 0 else rules.minimum_quantity)
    steps = (needed / rules.quantity_step).to_integral_value(rounding=ROUND_UP)
    return steps * rules.quantity_step


def cid(tag: str) -> str:
    return f"vgc{tag}{uuid.uuid4().hex[:12]}"


async def await_terminal(client: ExchangeClient, symbol: str, order_id: str, timeout: float = 20.0) -> LiveOrderResult:
    deadline = time.monotonic() + timeout
    result = await client.get_order(symbol, order_id)
    while not result.status.is_terminal and time.monotonic() < deadline:
        await asyncio.sleep(0.5)
        result = await client.get_order(symbol, order_id)
    return result


async def best_prices(session: aiohttp.ClientSession, venue: str, base: str, symbol: str) -> tuple[Decimal, Decimal]:
    if venue == "binance":
        async with session.get(f"{base}/api/v3/ticker/bookTicker", params={"symbol": symbol}) as r:
            data = await r.json()
            return Decimal(data["bidPrice"]), Decimal(data["askPrice"])
    async with session.get(f"{base}/v5/market/tickers", params={"category": "spot", "symbol": symbol}) as r:
        data = (await r.json())["result"]["list"][0]
        return Decimal(data["bid1Price"]), Decimal(data["ask1Price"])


async def run(args: argparse.Namespace) -> Report:
    venue, symbol = args.venue, args.symbol.upper()
    base = (MAINNET if args.mainnet else TESTNET)[venue]
    prefix = "" if args.mainnet else "_TESTNET"
    key = os.getenv(f"{venue.upper()}{prefix}_API_KEY", "")
    secret = os.getenv(f"{venue.upper()}{prefix}_API_SECRET", "")
    report = Report(venue, symbol, base)
    if not key or not secret:
        report.check("credentials present", False, env=f"{venue.upper()}{prefix}_API_KEY/_SECRET")
        return report
    async with aiohttp.ClientSession() as session:
        client: Any = BinanceSpotClient(session, key, secret, base) if venue == "binance" else BybitSpotClient(session, key, secret, base)
        offset = await client.sync_time()
        report.check("clock synced", abs(offset) < 5_000, offset_ms=offset)

        rules = (await fetch_public_rules(session, venue, [symbol], base)).get(symbol)
        if not report.check("trading rules available", rules is not None):
            return report
        if venue == "binance":
            async with session.get(f"{base}/api/v3/exchangeInfo", params={"symbol": symbol}) as r:
                order_types = (await r.json())["symbols"][0].get("orderTypes", [])
            report.check("STOP_LOSS_LIMIT allowed for symbol", "STOP_LOSS_LIMIT" in order_types, order_types=order_types)
            report.check("STOP_LOSS (stop_market) allowed for symbol", "STOP_LOSS" in order_types, order_types=order_types, note="only required for protective_stop_type=stop_market")

        bid, ask = await best_prices(session, venue, base, symbol)
        qty = min_viable_quantity(rules, ask)
        notional = qty * ask
        if args.max_notional is not None and notional > Decimal(str(args.max_notional)):
            report.check("order size within --max-notional", False, notional=notional)
            return report
        before = await client.get_account_balances()

        # 1. market buy -> FILLED with price & fee parsed
        buy_id = cid("b")
        buy = await client.place_market_order(symbol, "buy", format(qty.normalize(), "f"), buy_id)
        buy = await await_terminal(client, symbol, buy_id)
        report.raw_statuses["market_filled"] = str(_raw_status(buy))
        report.check("market buy FILLED", buy.status is OrderStatus.FILLED, status=buy.status.value, raw=_raw_status(buy))
        report.check("fill quantity parsed", buy.filled_quantity == qty, filled=buy.filled_quantity, requested=qty)
        report.check("average price parsed", buy.average_price is not None and buy.average_price > 0, avg=buy.average_price)
        if venue == "binance":
            report.check("fee parsed with asset", buy.cumulative_fee is not None and buy.fee_asset not in (None, "MIXED"), fee=buy.cumulative_fee, asset=buy.fee_asset)
        else:
            # Bybit order queries expose cumExecFee without its currency; the
            # runtime resolves the fee asset from the venue's fee convention.
            report.check("fee parsed", buy.cumulative_fee is not None, fee=buy.cumulative_fee)
        fee_in_base = buy.fee_asset is not None and symbol.startswith(buy.fee_asset) or (venue == "bybit")
        held = qty - ((buy.cumulative_fee or Decimal("0")) if fee_in_base else Decimal("0"))
        stop_qty = rules.round_quantity(held)

        # 2. protective stop-limit far below market -> working, reserved, cancellable
        trigger = rules.round_price(bid * Decimal("0.90"), up=False)
        limit = rules.round_price(trigger * Decimal("0.995"), up=False)
        stop_id = cid("s")
        stop = await client.place_stop_order(symbol, "sell", format(stop_qty.normalize(), "f"), format(trigger.normalize(), "f"), stop_id, format(limit.normalize(), "f"))
        stop = await client.get_order(symbol, stop_id)
        report.raw_statuses["stop_untriggered"] = str(_raw_status(stop))
        report.check("stop-limit accepted and working (untriggered)", stop.status is OrderStatus.ACCEPTED, status=stop.status.value, raw=_raw_status(stop), reason=stop.reason)
        detail = await client.get_balance_detail()
        base_asset = next((a for a in detail if symbol.startswith(a)), None)
        locked = detail[base_asset].locked if base_asset else Decimal("0")
        report.check("stop reserves base asset (locked balance)", locked >= stop_qty, asset=base_asset, locked=locked, stop_qty=stop_qty)
        cancel = await client.cancel_order(symbol, stop_id)
        report.raw_statuses["stop_cancelled"] = str(_raw_status(cancel))
        report.check("stop cancel -> CANCELED", cancel.status is OrderStatus.CANCELED, status=cancel.status.value, raw=_raw_status(cancel))

        # 3. resting limit far from market -> ACCEPTED -> cancel
        rest_id = cid("l")
        rest_price = rules.round_price(bid * Decimal("0.85"), up=False)
        rest_qty = min_viable_quantity(rules, rest_price)
        await client.place_limit_order(symbol, "buy", format(rest_qty.normalize(), "f"), format(rest_price.normalize(), "f"), rest_id, "GTC")
        resting = await client.get_order(symbol, rest_id)
        report.raw_statuses["limit_resting"] = str(_raw_status(resting))
        report.check("resting limit ACCEPTED", resting.status is OrderStatus.ACCEPTED, status=resting.status.value, raw=_raw_status(resting))
        cancelled = await client.cancel_order(symbol, rest_id)
        report.check("limit cancel -> CANCELED", cancelled.status is OrderStatus.CANCELED, status=cancelled.status.value)
        await asyncio.sleep(2.0)
        again = await client.get_order(symbol, rest_id)
        # Evidence for the ambiguous-order policy: is a just-cancelled
        # zero-fill order still findable? (Informs, never replaces, the
        # balance-proof rule: absence is not treated as proof either way.)
        report.check("cancelled zero-fill order still queryable shortly after", again.status is OrderStatus.CANCELED, status=again.status.value, reason=again.reason)

        # 4. IOC far from market -> EXPIRED with zero fill (not REJECTED)
        ioc_id = cid("i")
        await client.place_limit_order(symbol, "buy", format(rest_qty.normalize(), "f"), format(rest_price.normalize(), "f"), ioc_id, "IOC")
        ioc = await await_terminal(client, symbol, ioc_id)
        report.raw_statuses["ioc_unfilled"] = str(_raw_status(ioc))
        report.check("unfillable IOC -> EXPIRED/CANCELED, zero fill", ioc.status in (OrderStatus.EXPIRED, OrderStatus.CANCELED) and not ioc.filled_quantity, status=ioc.status.value, raw=_raw_status(ioc))

        # 5. unknown order id -> UNKNOWN/order_not_found (never assumed REJECTED)
        ghost = await client.get_order(symbol, cid("x"))
        report.check("unknown order -> UNKNOWN order_not_found", ghost.status is OrderStatus.UNKNOWN and ghost.reason == "order_not_found", status=ghost.status.value, reason=ghost.reason)

        # 6. invalid order -> REJECTED with reason
        bad = await client.place_limit_order(symbol, "buy", format((rules.minimum_quantity / 10).normalize(), "f"), format(rest_price.normalize(), "f"), cid("r"), "GTC")
        report.check("invalid order -> REJECTED with reason", bad.status is OrderStatus.REJECTED and bool(bad.reason), status=bad.status.value, reason=bad.reason)

        # 7. flatten: sell back what was bought
        sell_id = cid("c")
        await client.place_market_order(symbol, "sell", format(stop_qty.normalize(), "f"), sell_id)
        sell = await await_terminal(client, symbol, sell_id)
        report.check("market sell FILLED (position closed)", sell.status is OrderStatus.FILLED, status=sell.status.value)
        after = await client.get_account_balances()
        report.check("balances reported", bool(before) and bool(after), assets=sorted(after))
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--venue", choices=("binance", "bybit"), required=True)
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--report", type=Path, help="write the JSON report here")
    parser.add_argument("--mainnet", action="store_true", help="use production endpoints (requires --max-notional)")
    parser.add_argument("--max-notional", type=float, help="hard cap on any order's quote value")
    args = parser.parse_args(argv)
    if args.mainnet and args.max_notional is None:
        parser.error("--mainnet requires --max-notional")
    report = asyncio.run(run(args))
    text = json.dumps(report.to_dict(), indent=2, default=str)
    if args.report:
        args.report.write_text(text, encoding="utf-8")
    print(text)
    return 0 if report.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
