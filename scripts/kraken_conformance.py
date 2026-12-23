"""Kraken conformance run (Phase I-B evidence), run by the operator on a
machine that can reach Kraken. Kraken has no spot sandbox.

Evidence class is decided by where the run went, never by a flag alone (K25-08):

* production endpoints (``https://api.kraken.com``, ``wss://ws.kraken.com/v2``),
  read-only                           -> PRODUCTION_READ_ONLY
* production endpoints, ``--live``    -> LIVE_CONFORMANCE
* any other endpoint                  -> SIMULATED. Only loopback hosts are
  accepted, only with ``--simulated``, and only with the separate
  ``KRAKEN_SIM_API_KEY`` / ``KRAKEN_SIM_API_SECRET`` - production credentials
  are never sent anywhere but Kraken's production host.

Phase 1, preflight (places nothing):
    pair online; clock skew (worst case); the key cannot withdraw; balances
    well-formed; complete account history for --hours with every trade
    matching its ledger entries; the account is exclusively ours (no open
    orders, no activity for --quiet-minutes); AddOrder ``validate=true`` for
    every order shape the runtime sends; WS v2 book synced with zero checksum
    failures; OHLC closed bars (and with --measure-ohlc-lag, the commit lag);
    for --live also enough free quote for the session budget.

Phase 2, ``--live`` (real funds) - entered only if **every** preflight check
passed (K25-01). It runs on the runtime's own order path (Rev.2.5.2): the
account's dedicated ledger (``--ledger``; its write lock and fenced ownership
lease make the run exclusive against the runtime and other tools), and
``OrderManager``, which journals every order's canonical intent and risk
reservation and every cancel before sending; the Kraken adapter's
``JournalAuthority`` sends only a request equal to its journaled intent and
covered by its reservation (K251-01/-07). The run record in the ledger
survives a hard kill: ``--recover`` cancels what may still be live and
reports the run's inventory (K251-10); the report is rewritten after every
check. Limits are enforced inside the execution path, not only by the CLI
(K251-02). Hard limits (AGENTS §6, K25-02), all required:
    --max-order-notional, --max-session-notional, --max-orders (cleanup
    included), --max-loss, --max-slippage.
  * Buys are marketable limit IOC orders at ask x (1 + slippage): the venue
    enforces the price, so an order's notional is bounded by quantity x cap.
    Market orders are covered by ``validate=true`` only.
  * Before each order: count, per-order and session notional (cleanup
    capacity reserved in advance) and the running loss plus the order's
    worst-case realized loss including its exit (buy at the cap, sell at the
    lowest cleanup floor, --max-fee-rate both ways); after each, the running
    loss from the venue's trade record. Cleanup never sells below the price
    that keeps the realized loss within --max-loss (holding instead, for
    manual action). Any breach stops the sequence and goes to cleanup.
    --max-loss bounds the losses the tool's own orders realize; inventory it
    could not sell remains exposed to the market and is reported.
  * Cleanup is a separately bounded emergency policy using only its reserved
    slots: up to two limit IOC sells, floored at bid x (1 - slippage) and
    bid x (1 - 2 x slippage). It sells only this run's own inventory as the
    venue's trade record (fee asset from Ledgers) shows it; anything left is
    reported for manual action. No market order is ever sent live.
  * --max-order-notional caps capital at risk: buys are capped before
    dispatch (a limit buy cannot execute above its limit); a sell limit is a
    floor, not a ceiling, so sells are bounded by quantity (the run's own
    inventory) and every order's executed notional is verified afterwards
    against the cap, a breach being reported (K251-05).
  * Before every risk-increasing order the account must show nothing since
    the run began that is not the run's own - no foreign order, fill, open
    order or balance movement - or the run stops (K251-06).
  * Every failure - an exception included - is a failed check in a report
    that is always written.
  * Afterwards: two-sided residual check, exact asset conservation (end
    balances = start balances + run ledger movements = start + effect of our
    own trades), no foreign activity in the run window, history visibility
    delay, every run order in the venue's order history.

    export KRAKEN_API_KEY=... KRAKEN_API_SECRET=...   # query + trade only; no withdrawal
    python3 -m scripts.kraken_conformance --symbol BTCUSD --measure-ohlc-lag --report kraken_read_only.json
    python3 -m scripts.kraken_conformance --symbol BTCUSD --live --confirm-live --ledger ~/vg/kraken_account.db \\
        --max-order-notional 15 --max-session-notional 60 --max-orders 6 --max-loss 2 --max-slippage 0.005 --report kraken_live.json
    python3 -m scripts.kraken_conformance --symbol BTCUSD --recover --confirm-live --ledger ~/vg/kraken_account.db --report recovery.json

Every report carries provenance (source revision, SHA-256 of the tool, the
Kraken client modules and the configuration, environment, times). The report
is evidence for the reviewer, not a pass by itself. Exit 1 if any check fails.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import ipaddress
import json
import logging
import os
import platform
import re
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_DOWN, ROUND_UP, Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import aiohttp

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from data.feeds.live.adapters import run_adapter
from data.feeds.live.events import BookEvent, FeedStatusEvent
from data.feeds.live.kraken import KrakenSpotAdapter, PairPrecision, fetch_ohlc, kraken_public_result
from execution.account_lock import AccountLocked
from execution.disposition import _legs as trade_legs
from execution.disposition import fill_from_trade, repeated_identities, repeated_trade_ids
from execution.fencing import OwnershipManager, OwnershipSettings
from execution.intent import Reservation
from execution.order_manager import OrderManager
from persistence.ledger import DispatchRefused, Fenced, Ledger, OwnershipError
from execution.exchange.kraken import (
    MIN_EVIDENCE_HOURS,
    MIN_QUIET_MINUTES,
    PRODUCTION_REST,
    PRODUCTION_WS,
    KrakenInstrumentMap,
    KrakenSettings,
    KrakenSpotClient,
)

ROOT = Path(__file__).resolve().parent.parent
HASHED_SOURCES = ("scripts/kraken_conformance.py", "execution/exchange/kraken.py", "data/feeds/live/kraken.py")


# ------------------------------------------------------------------ report
@dataclass
class Report:
    symbol: str
    evidence_class: str
    endpoint: str
    ws_endpoint: str
    provenance: dict[str, Any]
    checks: list[dict[str, Any]] = field(default_factory=list)
    observations: dict[str, Any] = field(default_factory=dict)
    completed: bool = False  # set only when run() reaches its end; an interrupted run never passes
    autosave: Path | None = None  # written after every check / observation (K251-10)

    def check(self, name: str, ok: bool, **detail: Any) -> bool:
        self.checks.append({"check": name, "ok": bool(ok), **{k: _plain(v) for k, v in detail.items()}})
        print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""), file=sys.stderr)
        self._save()
        return ok

    def _save(self) -> None:
        if self.autosave is not None:
            _atomic_write(self.autosave, json.dumps(self.to_dict(include_finish=False), indent=2, default=str))

    def observe(self, name: str, value: Any) -> None:
        self.observations[name] = _plain(value)
        print(f"OBS  {name} = {value}", file=sys.stderr)
        self._save()

    @property
    def ok(self) -> bool:
        return self.completed and bool(self.checks) and all(c["ok"] for c in self.checks)

    def to_dict(self, include_finish: bool = True) -> dict[str, Any]:
        if include_finish:
            self.provenance.setdefault("finished", datetime.now(timezone.utc).isoformat())
        fields = ("symbol", "evidence_class", "endpoint", "ws_endpoint", "provenance", "checks", "observations", "completed")
        return {**{k: getattr(self, k) for k in fields}, "ok": self.ok}


def _atomic_write(path: Path, text: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)


def _plain(value: Any) -> Any:
    if isinstance(value, (int, float, bool, type(None), str)):
        return value
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_plain(v) for v in value]
    return str(value)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _source_revision() -> str:
    """git HEAD (with a ``+dirty`` mark) or the package manifest's revision."""
    try:
        rev = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=5, check=True).stdout.strip()
        # tracked files only: a report written into the checkout must not make the next run's evidence "dirty"
        dirty = subprocess.run(["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True, timeout=5, check=True).stdout.strip()
        return rev + ("+dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        manifest = ROOT / "EVIDENCE_MANIFEST.sha256"
        if manifest.exists():
            for line in manifest.read_text().splitlines():
                if line.startswith("# source revision:"):
                    return line.split(":", 1)[1].strip().split()[0] + " (package manifest)"
    return ""


def provenance(args: argparse.Namespace, environment: str) -> dict[str, Any]:
    config = {k: str(v) for k, v in sorted(vars(args).items()) if k not in ("report",)}
    return {
        "purpose": "Kraken venue conformance (Phase I-B)" + (" with capped real-capital orders" if args.live else ""),
        "environment": environment,
        "version": (ROOT / "VERSION").read_text().strip() if (ROOT / "VERSION").exists() else "",
        "source_revision": _source_revision(),
        "tool_sha256": _sha256(ROOT / HASHED_SOURCES[0]),
        "source_sha256": {p: _sha256(ROOT / p) for p in HASHED_SOURCES},
        "config": config,
        "config_sha256": hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest(),
        "host": socket.gethostname(),
        "python": platform.python_version(),
        "started": datetime.now(timezone.utc).isoformat(),
    }


# -------------------------------------------------------- endpoint policy
def _loopback(url: str) -> bool:
    host = urlparse(url).hostname or ""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def endpoint_policy(args: argparse.Namespace) -> tuple[str | None, str]:
    """(refusal, environment). Production endpoints exactly, or loopback
    with --simulated; nothing else ever receives a signed request."""
    production = args.rest_base == PRODUCTION_REST and args.ws_url == PRODUCTION_WS
    if production:
        if args.simulated:
            return "--simulated is for loopback fake venues, not Kraken's production endpoints", "production"
        return None, "production"
    if not (_loopback(args.rest_base) and _loopback(args.ws_url)):
        return f"endpoints {args.rest_base} / {args.ws_url} are neither Kraken production nor loopback: refused (K25-08)", "unknown"
    if not args.simulated:
        return "non-production (loopback) endpoints require --simulated; their evidence is SIMULATED", "simulated"
    return None, "simulated"


def evidence_class(args: argparse.Namespace, environment: str) -> str:
    if environment != "production":
        return "SIMULATED"
    return "LIVE_CONFORMANCE" if args.live else "PRODUCTION_READ_ONLY"


def credentials(environment: str) -> tuple[str, str]:
    prefix = "KRAKEN_SIM_API" if environment == "simulated" else "KRAKEN_API"
    return os.environ.get(f"{prefix}_KEY", ""), os.environ.get(f"{prefix}_SECRET", "")


# ------------------------------------------------------------------ helpers
def _cid(tag: str) -> str:
    return f"vgconf-{tag}-{uuid.uuid4().hex[:10]}"


def _deadline(seconds: float = 20) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


async def _best(session: aiohttp.ClientSession, base: str, altname: str) -> tuple[Decimal, Decimal]:
    # Rev.2.5.2 review: prices that size orders are read only from the configured endpoint
    # (no redirect is followed or read) and only from a strict envelope.
    async with session.get(f"{base}/0/public/Ticker", params={"pair": altname}, timeout=aiohttp.ClientTimeout(total=10), allow_redirects=False) as r:
        status = r.status
        try:
            payload = json.loads(await r.text(), parse_float=Decimal)
        except ValueError:
            payload = None
    result = kraken_public_result(status, payload, "Ticker")
    if len(result) != 1:
        raise ValueError(f"kraken Ticker returned {len(result)} pairs for {altname}")
    entry = next(iter(result.values()))
    bid, ask = Decimal(str(entry["b"][0])), Decimal(str(entry["a"][0]))
    if not (bid.is_finite() and ask.is_finite() and 0 < bid <= ask):
        raise ValueError(f"implausible ticker bid {bid} ask {ask}")
    return bid, ask


def _realized_if_sold(book: Any, qty: Decimal, price: Decimal, fee_rate: Decimal) -> Decimal:
    """Realized loss of the run if ``qty`` of its inventory were sold at ``price``
    paying ``fee_rate`` (the rest marked at that price too)."""
    remaining = book.base - qty
    return -(book.quote + qty * price * (1 - fee_rate) + remaining * price)


def _loss_floor(book: Any, qty: Decimal, max_loss: Decimal, fee_rate: Decimal) -> Decimal:
    """Lowest price at which selling ``qty`` keeps the realized loss within --max-loss."""
    if qty <= 0:
        return Decimal("0")
    remaining = book.base - qty
    return max(Decimal("0"), (-book.quote - max_loss) / (qty * (1 - fee_rate) + remaining))


def _min_qty(pair: Any, price: Decimal) -> Decimal:
    """Smallest lot-step quantity clearing ordermin and costmin (20% buffer)."""
    step = Decimal(1).scaleb(-pair.lot_decimals)
    needed = max(pair.ordermin, step, pair.costmin * Decimal("1.2") / price)
    return (needed / step).to_integral_value(rounding=ROUND_UP) * step


async def _step(report: Report, name: str, coro: Any) -> Any:
    """Run a preflight step; an exception is a failed check, never a crash or a pass."""
    try:
        return await coro
    except Exception as exc:
        report.check(name, False, error=f"{type(exc).__name__}: {exc}")
        return None


# ---------------------------------------------------------------- preflight
async def preflight(session: aiohttp.ClientSession, client: KrakenSpotClient, args: argparse.Namespace, report: Report) -> dict[str, Any]:
    pair = client.instruments.pair(args.symbol)
    report.observe("asset_pair", {k: getattr(pair, k) for k in ("pair_id", "altname", "wsname", "base_id", "quote_id", "status", "pair_decimals", "lot_decimals", "cost_decimals", "ordermin", "costmin")})
    report.check("pair online", pair.status == "online", status=pair.status)
    state: dict[str, Any] = {"pair": pair}

    async def skew() -> None:
        offset_ms, uncertainty_ms = await client.clock_offset()
        bound = client.settings.max_clock_skew_seconds * 1000
        report.observe("clock_worst_case_ms", abs(offset_ms) + uncertainty_ms)
        report.check("clock skew within settings (worst case incl. 1 s resolution and round trip)", abs(offset_ms) + uncertainty_ms <= bound,
                     offset_ms=offset_ms, uncertainty_ms=uncertainty_ms, bound_ms=bound)

    await _step(report, "clock skew within settings", skew())

    async def withdraw() -> None:
        response = await client._private("/0/private/WithdrawMethods", {"asset": pair.quote_id})
        denied = any("Permission denied" in e for e in response.errors)
        report.check("key cannot withdraw (WithdrawMethods denied)", denied, answer=response.describe() if response.errors else "ALLOWED - revoke withdrawal permission")

    await _step(report, "key cannot withdraw (WithdrawMethods denied)", withdraw())

    balances = await _step(report, "BalanceEx well-formed", client.get_balance_detail())
    if balances is not None:
        report.check("BalanceEx well-formed", True, assets=sorted(balances))
        state["balances"] = balances

    async def history() -> None:
        end = datetime.now(timezone.utc)
        start = max(client.history_start, end - timedelta(hours=args.hours))
        activity = await client.account_activity(start, end)
        report.check("account history complete", activity.complete, pages=activity.pages, reason=activity.incomplete_reason)
        if activity.complete:
            report.observe("history_span_seconds", round((end - start).total_seconds(), 1))  # demonstrated, not configured
        report.observe("history_counts", {"trades": len(activity.trades), "movements": len(activity.movements), "orders": len(activity.order_history), "open": len(activity.open_orders)})
        report.check("every trade matches its ledger entries (cost, fee)", not (bad := _ledger_mismatches(activity, client.instruments)), mismatched=bad[:10], trades=len(activity.trades))
        quiet_since = end - timedelta(minutes=args.quiet_minutes)
        recent = [t.trade_id for t in activity.trades if t.timestamp >= quiet_since] + [m.movement_id for m in activity.movements if m.timestamp >= quiet_since]
        report.check("account exclusively ours: no open orders (K25-13)", not activity.open_orders, open=[o.exchange_order_id for o in activity.open_orders][:10])
        report.check(f"account exclusively ours: no activity in the last {args.quiet_minutes} min (K25-13)", not recent, recent=recent[:10])

    await _step(report, "account history complete", history())

    async def validations() -> None:
        bid, ask = await _best(session, args.rest_base, pair.altname)
        state["bid"], state["ask"] = bid, ask
        qty = _min_qty(pair, ask)
        tick = Decimal(1).scaleb(-pair.pair_decimals)
        far = (bid * Decimal("0.8")).quantize(tick, rounding=ROUND_DOWN)
        cap = (ask * (1 + args.max_slippage)).quantize(tick, rounding=ROUND_DOWN)
        shapes = {
            "market buy": {"type": "buy", "ordertype": "market", "volume": str(qty)},
            "market sell": {"type": "sell", "ordertype": "market", "volume": str(qty)},
            "marketable limit IOC buy (capped)": {"type": "buy", "ordertype": "limit", "volume": str(qty), "price": str(cap), "timeinforce": "IOC"},
            "limit GTC": {"type": "buy", "ordertype": "limit", "volume": str(qty), "price": str(far), "timeinforce": "GTC"},
            "limit IOC": {"type": "buy", "ordertype": "limit", "volume": str(qty), "price": str(far), "timeinforce": "IOC"},
            "stop-loss": {"type": "sell", "ordertype": "stop-loss", "volume": str(qty), "price": str(far), "trigger": "last", "timeinforce": "GTC"},
            "stop-loss-limit": {"type": "sell", "ordertype": "stop-loss-limit", "volume": str(qty), "price": str(far), "price2": str(far - tick * 10), "trigger": "last", "timeinforce": "GTC"},
        }
        for name, params in shapes.items():
            ok, detail = await client.validate_order(args.symbol, _cid("val"), params, _deadline())
            # An unfunded side is not a body defect: read-only runs may use an unfunded account, and a
            # live run holds no base before its own buy. Kraken still checked everything but funds.
            funded = "Insufficient funds" in detail and (not args.live or params["type"] == "sell")
            report.check(f"AddOrder validate: {name}", ok or funded, answer=detail)

    await _step(report, "AddOrder validate", validations())

    async def fees() -> None:
        taker, maker = await client.fee_rates(args.symbol)
        report.observe("account_fee_rates", {"taker": taker, "maker": maker})
        report.check("--max-fee-rate covers the account's fees (TradeVolume)", args.max_fee_rate >= max(taker, maker),
                     max_fee_rate=args.max_fee_rate, taker=taker, maker=maker)

    await _step(report, "--max-fee-rate covers the account's fees (TradeVolume)", fees())
    await _step(report, "WS v2 book", _ws_book(session, args, report, pair))
    await _step(report, "OHLC", _ohlc(session, args, report, pair))
    return state


def _ledger_mismatches(activity: Any, instruments: KrakenInstrumentMap) -> list[dict[str, Any]]:
    """Every trade's quote leg equals its venue cost and its fee entry its fee."""
    by_ref: dict[str, list[Any]] = {}
    for m in activity.movements:
        by_ref.setdefault(m.reference, []).append(m)
    bad = []
    for t in activity.trades:
        legs = by_ref.get(t.trade_id, [])
        quote_asset = instruments.pair(t.symbol).quote
        quote = sum((m.amount for m in legs if m.kind == "trade" and m.asset == quote_asset), Decimal("0"))
        fee = -sum((m.amount for m in legs if m.kind == "fee"), Decimal("0"))
        expected = t.cost if t.side is OrderSide.SELL else -t.cost  # type: ignore[operator]
        if quote != expected or fee != t.fee:
            bad.append({"trade": t.trade_id, "ledger_quote": quote, "trade_cost": t.cost, "ledger_fee": fee, "trade_fee": t.fee})
    return bad


async def _ws_book(session: aiohttp.ClientSession, args: argparse.Namespace, report: Report, pair: Any) -> None:
    updates = 0
    resyncs: list[str] = []

    async def emit(event: Any) -> None:
        nonlocal updates
        if isinstance(event, BookEvent):
            updates += 1
        elif isinstance(event, FeedStatusEvent):
            resyncs.append(str(getattr(event, "detail", event)))

    adapter = KrakenSpotAdapter([args.symbol], "1m", emit, precision={args.symbol: PairPrecision(pair.pair_decimals, pair.lot_decimals)}, ws_url=args.ws_url)
    stop = asyncio.Event()
    task = asyncio.create_task(run_adapter(session, adapter, stop))
    await asyncio.sleep(args.ws_seconds)
    stop.set()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    report.observe("ws_symbol", adapter.ws_names[args.symbol])
    report.check("WS v2 book synced on the canonical symbol", adapter.books[args.symbol].synced, messages=adapter.message_count)
    report.check("WS v2 book checksum failures = 0", adapter.checksum_failures == 0, failures=adapter.checksum_failures, book_events=updates, resyncs=resyncs[:5])


async def _ohlc(session: aiohttp.ClientSession, args: argparse.Namespace, report: Report, pair: Any) -> None:
    bars = await fetch_ohlc(session, args.symbol, "1m", rest_base=args.rest_base, pair=pair.altname)
    newest = bars[-1].close_time if bars else None
    report.check("OHLC returns closed bars only", newest is not None and newest <= datetime.now(timezone.utc), newest_close=newest, count=len(bars))
    if not args.measure_ohlc_lag:
        return
    now = time.time()
    boundary = now - now % 60 + 60
    await asyncio.sleep(boundary - time.time())
    for _ in range(120):
        bars = await fetch_ohlc(session, args.symbol, "1m", rest_base=args.rest_base, pair=pair.altname)
        if bars and bars[-1].close_time.timestamp() >= boundary:
            report.observe("ohlc_commit_lag_seconds", round(time.time() - boundary, 1))
            return
        await asyncio.sleep(1)
    report.check("OHLC bar published within 120 s of its close", False)


# -------------------------------------------------------------------- live
CLEANUP_SLOTS = 2  # two price-bounded limit IOC sells; no market order is ever sent live
SYNC_POLL_SECONDS = 5.0
RUN_STATE_KEY = "kraken_conformance_run"
LEASE_RENEW_INTERVAL_SECONDS = 5.0
RECOVERY_SELL_SLOTS = 10  # --sell-residual: sequential sells per --recover invocation (each within --max-order-notional)
logger = logging.getLogger("kraken_conformance")
RATE_TIERS = {"starter": (15.0, 0.33), "intermediate": (20.0, 0.5), "pro": (20.0, 1.0), "unlimited": (15.0, 1e6)}  # Kraken docs; unlimited: --simulated only


class PolicyRefused(Exception):
    """The operator authorization or capital policy is incomplete (K251-02)."""


def general_problems(args: argparse.Namespace) -> list[str]:
    return [flag for flag, ok in (
        (f"--hours >= {MIN_EVIDENCE_HOURS}", args.hours >= MIN_EVIDENCE_HOURS),
        (f"--quiet-minutes >= {MIN_QUIET_MINUTES}", args.quiet_minutes >= MIN_QUIET_MINUTES),
        ("0 <= --max-fee-rate <= 0.01", Decimal("0") <= args.max_fee_rate <= Decimal("0.01")),
        ("--rate-tier unlimited only with --simulated", args.rate_tier != "unlimited" or args.simulated),
    ) if not ok]


def live_policy_problems(args: argparse.Namespace) -> list[str]:
    """Everything a real-capital run requires. Enforced by ``parse_args``,
    again by ``run()`` and again by ``Budget`` - the execution boundary does
    not trust its caller (K251-02)."""
    return general_problems(args) + [flag for flag, ok in (
        ("--confirm-live", getattr(args, "confirm_live", False) is True),
        ("--ledger (the account's dedicated ledger: ownership, journal, recovery)", getattr(args, "ledger", None) is not None),
        ("--account (the Kraken account label [A-Za-z0-9_.-]{1,64}: one lock and ledger per account, whatever the key)",
         bool(re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", getattr(args, "account", None) or ""))),
        ("--max-order-notional > 0", args.max_order_notional > 0),
        ("--max-session-notional > 0", args.max_session_notional > 0),
        (f"--max-orders >= {CLEANUP_SLOTS + 1}", args.max_orders >= CLEANUP_SLOTS + 1),
        ("--max-loss >= 0", args.max_loss >= 0),
        ("0 <= --max-slippage < 0.05", Decimal("0") <= args.max_slippage < Decimal("0.05")),
    ) if not ok]


def recover_problems(args: argparse.Namespace) -> list[str]:
    selling = getattr(args, "sell_residual", False)
    return general_problems(args) + [flag for flag, ok in (
        ("--sell-residual and --attest-residual are exclusive", not (selling and getattr(args, "attest_residual", None))),
        ("--sell-residual needs --max-order-notional > 0", not selling or args.max_order_notional > 0),
        ("--sell-residual needs 0 <= --max-slippage < 0.05", not selling or Decimal("0") <= args.max_slippage < Decimal("0.05")),
        ("--attest-residual needs a reason", getattr(args, "attest_residual", None) is None or bool(str(args.attest_residual).strip())),
        ("--attest-foreign needs --attest-reason", not getattr(args, "attest_foreign", None) or bool(str(getattr(args, "attest_reason", "") or "").strip())),
    ) if not ok] + [flag for flag, ok in (
        ("--confirm-live (recovery cancels real orders)", getattr(args, "confirm_live", False) is True),
        ("--ledger", getattr(args, "ledger", None) is not None),
        ("--account", bool(re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", getattr(args, "account", None) or ""))),
    ) if not ok]


def policy_problems(args: argparse.Namespace) -> list[str]:
    if getattr(args, "live", False) and getattr(args, "recover", False):
        return ["--live and --recover are exclusive"]
    if getattr(args, "recover", False):
        return recover_problems(args)
    if getattr(args, "live", False):
        return live_policy_problems(args)
    return general_problems(args)


class Budget:
    """Hard capital budget (K25-02). Admits each order before it is
    submitted and returns the ``Reservation`` that ``OrderManager`` journals
    with the order's canonical intent; the Kraken adapter's
    ``JournalAuthority`` then refuses any request whose terms differ from that
    intent or whose worst-case notional the reservation does not cover
    (K251-01). Cleanup capacity is reserved in advance and bounded separately.

    --max-order-notional is a cap on capital at risk: for buys it is enforced
    before dispatch (a limit buy cannot execute above its limit); a sell's
    proceeds cannot be capped in advance (its limit is a floor), so sells are
    bounded by quantity (the run's own inventory) and every order's executed
    notional is verified afterwards and a breach is reported (K251-05)."""

    def __init__(self, args: argparse.Namespace):
        problems = live_policy_problems(args)
        if problems:
            raise PolicyRefused("real-capital policy incomplete: " + ", ".join(problems))
        self.per_order, self.per_session = args.max_order_notional, args.max_session_notional
        self.max_orders, self.max_loss, self.slippage = args.max_orders, args.max_loss, args.max_slippage
        self.fee_rate = args.max_fee_rate
        self.sent = 0
        self.committed = Decimal("0")
        self.reserved_notional = Decimal("0")
        self.cleanup_sent = 0
        self.cleanup_committed = Decimal("0")
        self.stopped: str | None = None
        self.dispatched: set[str] = set()  # handed to the venue (not refused before sending)
        # Run inventory promised to sell orders not yet confirmed terminal (K252-EXT-01):
        # name -> the most inventory that order can consume (quantity + fee in base).
        self.outstanding_sells: dict[str, Decimal] = {}

    def _sell_admissible(self, name: str, quantity: Decimal, available: Decimal) -> tuple[Decimal, list[str]]:
        consumable = Reservation.sell_inventory(quantity, self.fee_rate)
        promised = sum(self.outstanding_sells.values(), Decimal("0"))
        if promised + consumable > available:
            return consumable, [f"run inventory {available} cannot cover {consumable} for {name} on top of {promised} promised to unresolved sells "
                                f"{sorted(self.outstanding_sells)}"]
        return consumable, []

    def release(self, name: str) -> None:
        """A sell confirmed terminal no longer holds inventory (its fills are in the venue record)."""
        self.outstanding_sells.pop(name, None)

    def admit(self, name: str, worst_notional: Decimal, report: Report, *, acquires: Decimal = Decimal("0"), worst_loss: Decimal = Decimal("0"),
              current_loss: Decimal = Decimal("0"), price_bound: Decimal | None = None, sell_quantity: Decimal | None = None,
              available_inventory: Decimal | None = None) -> Reservation | None:
        """``worst_notional`` is the order's notional; a buy is admitted on its
        fee-inclusive cash (notional + fee at --max-fee-rate, K252-EXT-06); a
        sell on its fee-inclusive inventory against the run's own, net of
        inventory already promised to unresolved sells (K252-EXT-01)."""
        reasons = []
        consumable = None
        if sell_quantity is None:
            worst_notional = Reservation.buy_capital(worst_notional, self.fee_rate)
            acquires = Reservation.buy_capital(acquires, self.fee_rate) if acquires else acquires
        else:
            if available_inventory is None:
                reasons.append("a sell needs the run's available inventory")
                consumable = Reservation.sell_inventory(sell_quantity, self.fee_rate)
            else:
                consumable, problems = self._sell_admissible(name, sell_quantity, available_inventory)
                reasons += problems
        if self.stopped:
            reasons.append(f"sequence stopped: {self.stopped}")
        if self.sent + 1 + CLEANUP_SLOTS > self.max_orders:
            reasons.append(f"order count: {self.sent} sent + 1 + {CLEANUP_SLOTS} reserved for cleanup > {self.max_orders}")
        if worst_notional > self.per_order:
            reasons.append(f"per-order notional {worst_notional} > {self.per_order}")
        if self.committed + worst_notional + self.reserved_notional + acquires > self.per_session:
            reasons.append(f"session notional {self.committed} + {worst_notional} + cleanup reserve {self.reserved_notional + acquires} > {self.per_session}")
        projected = current_loss + worst_loss + worst_notional * self.fee_rate
        if projected > self.max_loss:
            reasons.append(f"projected loss {projected} (running {current_loss} + worst case of this order) > {self.max_loss}")
        ok = not reasons
        report.check(f"budget admits {name}", ok, worst_case_notional=worst_notional, projected_loss=projected, reasons=reasons,
                     sent=self.sent, max_orders=self.max_orders)
        if not ok:
            self.stopped = self.stopped or "; ".join(reasons)
            return None
        self.sent += 1
        self.committed += worst_notional
        self.reserved_notional += acquires
        if consumable is not None:
            self.outstanding_sells[name] = consumable
        # The adapter refuses a sell beyond the inventory admitted here, a buy beyond its
        # fee-inclusive cash, any market/stop-market buy, and a fee rate below the account's.
        return Reservation.build(f"conformance: {name}", worst_notional, max_fee_rate=self.fee_rate, max_quantity=consumable,
                                 price_bound=price_bound, max_loss=self.max_loss)

    def admit_cleanup(self, name: str, worst_notional: Decimal, price_bound: Decimal, report: Report, *, sell_quantity: Decimal,
                      available_inventory: Decimal) -> Reservation | None:
        """Cleanup: its reserved slots and notional only, each sell within the per-order cap,
        all cleanup sells together within the reserve - and never while an earlier sell is
        unresolved (K252-EXT-01): one cleanup obligation at a time."""
        consumable, problems = self._sell_admissible(name, sell_quantity, available_inventory)
        ok = (not self.outstanding_sells and not problems and self.cleanup_sent < CLEANUP_SLOTS and self.sent + 1 <= self.max_orders
              and worst_notional <= self.per_order and self.cleanup_committed + worst_notional <= self.reserved_notional)
        report.check(f"cleanup budget admits {name}", ok, worst_case_notional=worst_notional, reserved=self.reserved_notional,
                     cleanup_committed=self.cleanup_committed, per_order=self.per_order, cleanup_sent=self.cleanup_sent,
                     slots=CLEANUP_SLOTS, sent=self.sent, max_orders=self.max_orders, unresolved_sells=sorted(self.outstanding_sells),
                     inventory=problems)
        if not ok:
            return None
        self.sent += 1
        self.cleanup_sent += 1
        self.cleanup_committed += worst_notional
        self.outstanding_sells[name] = consumable
        return Reservation.build(f"conformance cleanup: {name}", worst_notional, max_fee_rate=self.fee_rate, max_quantity=consumable,
                                 price_bound=price_bound, max_loss=self.max_loss)

    def stop(self, reason: str) -> None:
        self.stopped = self.stopped or reason


@dataclass
class RunBook:
    """This run's executions *as the venue records them* (TradesHistory with
    the fee asset from Ledgers) - never inferred from order summaries or from
    the fciq request (K25-13). Only this inventory may be sold back."""

    base_asset: str
    quote_asset: str
    orders: dict[str, str] = field(default_factory=dict)  # key -> client order id
    expected: dict[str, Decimal] = field(default_factory=dict)  # client order id -> filled qty per the order record
    trades: dict[str, Any] = field(default_factory=dict)  # venue trade id -> VenueTrade (ours)
    samples: list[float] = field(default_factory=list)  # history visibility delays measured per fill
    clock_uncertainty: float = 0.0  # seconds: measured worst-case venue/local clock difference
    synced: bool = True
    run_id: str = ""

    def note(self, result: Any) -> None:
        qty = result.filled_quantity or Decimal("0")
        if qty > 0 or result.client_order_id in self.expected:
            if self.expected.get(result.client_order_id) != qty:
                self.expected[result.client_order_id] = qty
                self.synced = False

    def _sum(self, asset: str) -> Decimal:
        total = Decimal("0")
        for t in self.trades.values():
            sign = 1 if t.side is OrderSide.BUY else -1
            if asset == self.base_asset:
                total += sign * t.quantity
            if asset == self.quote_asset:
                total -= sign * t.cost
            if asset == t.fee_asset:
                total -= t.fee
        return total

    @property
    def base(self) -> Decimal:
        return self._sum(self.base_asset)

    @property
    def quote(self) -> Decimal:
        return self._sum(self.quote_asset)

    def loss(self, bid: Decimal) -> Decimal:
        return -(self.quote + self.base * bid)


async def _sync(client: KrakenSpotClient, book: RunBook, started: datetime, report: Report, timeout: float = 120.0) -> bool:
    """Wait until the venue's trade record holds exactly the fills our order
    records report (per order, both directions), then adopt it as the book.
    A trade already in the book must read the same on every later read (K251-03)."""
    if book.synced:
        return True
    ours = set(book.orders.values())
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        activity = await client.account_activity(started, datetime.now(timezone.utc))
        if activity.complete:
            trades = {t.trade_id: t for t in activity.trades if t.client_order_id in ours}
            again = sorted(repeated_trade_ids(activity) & set(trades))
            if again:  # never adopt one of several records as the run's book
                report.check("venue trade record holds each run trade once (R256-02)", False, repeated=again)
                return False
            changed = sorted(tid for tid in book.trades if tid in trades and trades[tid] != book.trades[tid])
            vanished = sorted(set(book.trades) - set(trades))
            if changed or vanished:
                report.check("venue trade record is stable across reads (K251-03)", False, changed=changed, vanished=vanished)
                return False
            per_order: dict[str, Decimal] = {}
            for t in trades.values():
                key = t.client_order_id or ""
                per_order[key] = per_order.get(key, Decimal("0")) + t.quantity
            wanted = {cid: q for cid, q in book.expected.items() if q > 0}
            if per_order == wanted:
                seen = datetime.now(timezone.utc)
                for cid in wanted:
                    if not any(t.client_order_id == cid for t in book.trades.values()):
                        # from the venue's own execution time, plus the measured clock uncertainty
                        executed = min(t.timestamp for t in trades.values() if t.client_order_id == cid)
                        book.samples.append(round((seen - executed).total_seconds() + book.clock_uncertainty, 2))
                book.trades, book.synced = trades, True
                return True
            if any(per_order.get(cid, Decimal("0")) > q for cid, q in wanted.items()) or set(per_order) - set(wanted):
                report.check("venue trade record agrees with our order records", False, venue=per_order, orders=wanted)
                return False
        await asyncio.sleep(SYNC_POLL_SECONDS)  # a full history read costs ~11 of Kraken's REST counter points
    report.check("run fills visible in the venue trade record within the timeout", False, expected=book.expected)
    return False


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Session:
    """The run's execution context on the runtime's order path: the account's
    ledger (write lock + fenced ownership lease = account-level exclusivity
    against the runtime and any other tool instance), ``OrderManager`` (every
    order and cancel write-ahead journaled with its canonical intent and
    reservation; the Kraken adapter's ``JournalAuthority`` approves exactly
    those), and the durable run record used for recovery (K251-10)."""

    def __init__(self, client: KrakenSpotClient, ledger: Ledger, fence: OwnershipManager, orders: OrderManager, renewer: asyncio.Task[None]):
        self.client, self.ledger, self.fence, self.orders, self.renewer = client, ledger, fence, orders, renewer
        self.renew_error: str | None = None

    def lease_problem(self) -> str | None:
        """Why this session may no longer dispatch (Rev.2.5.2 review: a dead
        lease renewer is reported and stops the run, never silent)."""
        if self.renew_error:
            return f"ownership lease renewal failed: {self.renew_error}"
        if self.renewer.done() and not self.renewer.cancelled():
            return "ownership lease renewer stopped"
        try:
            self.ledger.assert_owner()
        except Exception as exc:
            return f"ownership lost: {type(exc).__name__}: {exc}"
        return None

    @classmethod
    async def open(cls, client: KrakenSpotClient, path: Path, quote_asset: str, report: Report) -> Session | None:
        try:
            ledger = Ledger(path)
        except OwnershipError as exc:
            report.check("account ledger opened (no other process holds it) (K251-06)", False, error=str(exc))
            return None
        settings = OwnershipSettings(lease_seconds=120.0, request_deadline_seconds=20.0, renew_margin_seconds=30.0)
        fence = OwnershipManager(ledger, client.capabilities(), settings=settings, clock=_utcnow)
        try:
            grant = fence.acquire()
        except OwnershipError as exc:
            report.check("account ownership lease acquired (K251-06)", False, error=str(exc))
            ledger.close()
            return None
        wait = (grant["ready_at"] - _utcnow()).total_seconds()
        if wait > 0:
            report.observe("ownership_takeover_wait_seconds", round(wait, 1))
            await asyncio.sleep(wait)
        try:
            orders = OrderManager(client, ledger, fence=fence, clock=_utcnow, fee_asset_resolver=lambda symbol, side: quote_asset)
        except (AccountLocked, OSError) as exc:
            # Rev.2.5.2 review: exclusivity is per venue account - another ledger or process holds it
            # (or the lock cannot be taken at all: permissions, read-only file system).
            report.check("venue account held exclusively by this process (K251-06)", False, error=str(exc))
            fence.release()
            ledger.close()
            return None
        try:
            orders.restore()
            journal = await orders.reconcile_dispatch_journal()
            fence.mark_reconciled()
        except Exception as exc:
            # Never leave the account lock, lease or ledger held by a session that failed to open.
            report.check("account ledger restored and journal reconciled", False, error=f"{type(exc).__name__}: {exc}")
            client.release_account()
            fence.release()
            ledger.close()
            return None
        report.check("account ownership lease acquired (K251-06)", True, token=fence.token, journal=journal)

        session: Session

        async def renew() -> None:
            try:
                while True:
                    await asyncio.sleep(LEASE_RENEW_INTERVAL_SECONDS)
                    fence.renew_if_due()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # recorded; every dispatch point checks lease_problem()
                session.renew_error = f"{type(exc).__name__}: {exc}"
                logger.error("conformance_lease_renewal_failed", extra={"error": session.renew_error})

        session = cls(client, ledger, fence, orders, asyncio.create_task(renew(), name="conformance-lease"))
        return session

    def state(self) -> dict[str, Any] | None:
        raw = self.ledger.get_meta(RUN_STATE_KEY)
        return json.loads(raw) if raw else None

    def save(self, state: dict[str, Any]) -> None:
        self.ledger.set_meta(RUN_STATE_KEY, json.dumps(state, default=str, sort_keys=True))

    async def close(self) -> None:
        self.renewer.cancel()
        await asyncio.gather(self.renewer, return_exceptions=True)
        try:
            self.fence.release()
        finally:
            self.ledger.close()
            self.client.release_account()


async def _venue_state(session: Session, symbol: str, cid: str) -> Any:
    """The venue's record of an order, applied to the ledger's order.

    An answer the order manager refused as contradicting the order's
    established identity (or any order with a contradiction on record) is
    returned as UNKNOWN: it is evidence of nothing, least of all that the
    order is terminal (Rev.2.5.3 review NEW-1)."""
    result = await session.client.get_order(symbol, cid)
    await session.orders.apply_venue_state(result)
    if cid in session.orders.identity_conflicts:
        from dataclasses import replace

        return replace(result, status=OrderStatus.UNKNOWN, reason=f"contradicting venue evidence on record for {cid}: not used")
    return result


async def _settle(session: Session, symbol: str, cid: str, timeout: float = 20.0) -> Any:
    result = await _venue_state(session, symbol, cid)
    deadline = time.monotonic() + timeout
    while not result.status.is_terminal and time.monotonic() < deadline:
        await asyncio.sleep(0.5)
        result = await _venue_state(session, symbol, cid)
    return result


async def _await_in_flight(session: Session, client_order_ids: set[str]) -> None:
    """A journaled submit that never concluded may still reach the venue until
    its deadline (plus clock skew): wait that out before reading its state."""
    skew = session.client.settings.max_clock_skew_seconds
    for dispatch in session.ledger.open_dispatches():
        if dispatch["client_order_id"] in client_order_ids and dispatch["action"] == "submit" and dispatch["expires_at"] is not None:
            wait = (dispatch["expires_at"] - _utcnow()).total_seconds() + skew
            if wait > 0:
                await asyncio.sleep(wait)


async def _exclusive(session: Session, started: datetime, book: RunBook, report: Report, budget: Budget, when: str) -> bool:
    """K251-06: before any risk-increasing order, the account must show
    nothing since the run started that is not this run's - no foreign order,
    fill, open order or balance movement (deposits, withdrawals, transfers).
    Also every exchange id the record names for one of our orders must be the
    one established at acknowledgement (K252-EXT-03, review): a contradiction
    seen only in history is contained like one from a point lookup."""
    client = session.client
    activity = await client.account_activity(started, datetime.now(timezone.utc))
    ours = set(book.orders.values())
    if not activity.complete:
        report.check(f"account exclusively ours {when} (K251-06)", False, reason=f"activity incomplete: {activity.incomplete_reason}")
        budget.stop("account exclusivity could not be confirmed")
        return False
    our_trades = {t.trade_id for t in activity.trades if t.client_order_id in ours}
    foreign = ([f"trade {t.trade_id}" for t in activity.trades if t.client_order_id not in ours]
               + [f"order {o.exchange_order_id}" for o in activity.order_history if o.client_order_id not in ours]
               + [f"open order {o.exchange_order_id}" for o in activity.open_orders if o.client_order_id not in ours]
               + [f"movement {m.movement_id} ({m.kind})" for m in activity.movements if not _is_leg(m, our_trades)])
    ok = report.check(f"account exclusively ours {when} (K251-06)", not foreign, foreign=foreign[:10])
    if not ok:
        budget.stop("foreign account activity during the run")
    seen = [(o.client_order_id, o.exchange_order_id, "order history") for o in [*activity.order_history, *activity.open_orders] if o.client_order_id in ours]
    seen += [(t.client_order_id, t.exchange_order_id, "trade record") for t in activity.trades if t.client_order_id in ours]
    consistent = all([session.orders.record_identity_evidence(cid, xid, source) for cid, xid, source in seen if cid and xid])
    if not report.check(f"run orders' exchange identities consistent across the venue record {when} (K252-EXT-03)", consistent,
                        conflicts=sorted(session.orders.identity_conflicts)):
        budget.stop("contradictory venue evidence")
        return False
    ledger = await _ledger_problems(session, activity, ours)
    if not report.check(f"ledger fills equal the venue's trade record {when} (R254-02)", not ledger, problems=ledger):
        budget.stop("ledger fills differ from the venue's trade record")
        return False
    return ok


def _verify_executed(book: RunBook, budget: Budget, report: Report, key: str) -> None:
    """K251-05: every order's executed notional (venue record) against --max-order-notional."""
    cid = book.orders.get(key)
    executed = sum((t.cost for t in book.trades.values() if t.client_order_id == cid), Decimal("0"))
    # K252-EXT-05: a breach is a mandatory stop - nothing risk-increasing is admitted afterwards
    # (Budget.admit refuses once stopped); only the separately bounded cleanup runs.
    if executed and not report.check(f"executed notional within --max-order-notional: {key} (K251-05)", executed <= budget.per_order,
                                     executed=executed, per_order=budget.per_order):
        budget.stop(f"{key} executed {executed} > --max-order-notional {budget.per_order}")
    turnover = sum((t.cost for t in book.trades.values()), Decimal("0"))
    if turnover and not report.check(f"session turnover within --max-session-notional after {key}", turnover <= budget.per_session,
                                     turnover=turnover, per_session=budget.per_session):
        budget.stop(f"session turnover {turnover} > --max-session-notional {budget.per_session}")


async def live(http: aiohttp.ClientSession, session: Session, args: argparse.Namespace, report: Report, state: dict[str, Any], budget: Budget) -> None:
    client = session.client
    pair = state["pair"]
    book = RunBook(pair.base, pair.quote, clock_uncertainty=float(report.observations.get("clock_worst_case_ms", 2000)) / 1000)
    tick = Decimal(1).scaleb(-pair.pair_decimals)
    # The window opens one clock-skew bound early and must still be empty once anything that happened
    # before or while the start balances were read has become visible. Otherwise a movement could be
    # in both the start balances and the window, and the run could never be reconciled.
    started = datetime.now(timezone.utc) - timedelta(seconds=max(1.0, client.capabilities().max_clock_skew_seconds))
    start_balances = await client.get_balance_detail()
    await asyncio.sleep(client.settings.history_visibility_seconds)
    opening = await client.account_activity(started, datetime.now(timezone.utc))
    confirmed = await client.get_balance_detail()
    holds = {asset: str(b.locked) for asset, b in start_balances.items() if b.locked}
    if not report.check("account quiet while the start balances were read (nothing sent yet)",
                        opening.complete and not (opening.trades or opening.movements or opening.order_history or opening.open_orders)
                        and not holds and _account_state(opening, confirmed) == _account_state(opening, start_balances),
                        complete=opening.complete, foreign=_foreign_items(opening, set()), held=holds,
                        balances_changed=_account_state(opening, confirmed)["balances"] != _account_state(opening, start_balances)["balances"]):
        return
    run_id = uuid.uuid4().hex
    book.run_id = run_id
    run_state: dict[str, Any] = {"run_id": run_id, "started": started.isoformat(), "symbol": args.symbol, "phase": "live", "orders": book.orders,
                                 "start_balances": {asset: str(b.total) for asset, b in start_balances.items()}}
    session.save(run_state)
    report.observe("run_id", run_id)

    def persist(phase: str | None = None) -> None:
        if phase:
            run_state["phase"] = phase
        session.save(run_state)

    async def record(name: str, result: Any, *expected: OrderStatus) -> Any:
        report.check(f"{name}: {result.status.value}", result.status in expected, reason=result.reason, filled=result.filled_quantity,
                     terms={"side": result.side, "type": result.order_type, "qty": result.quantity, "limit": result.limit_price,
                            "trigger": result.trigger_price, "tif": result.time_in_force}, raw=(result.raw or {}).get("order"))
        return result

    async def submit(key: str, name: str, reservation: Reservation, **terms: Any) -> Any:
        """Through OrderManager: journaled intent + reservation, fenced; the adapter's authority checks the exact request."""
        problem = session.lease_problem()
        if problem:
            report.check(f"{name}: ownership lease healthy before dispatch", False, error=problem)
            budget.stop(problem)
            return None
        if not report.check(f"{name}: no contradictory venue evidence on record (K252-EXT-03)", session.orders.is_consistent,
                            identity=sorted(session.orders.identity_conflicts), fills=sorted(session.orders.conflicting_fills)):
            budget.stop("contradictory venue evidence")
            return None
        try:
            order = await session.orders.submit(symbol=args.symbol, intent=f"conformance:{run_id}:{key}", reservation=reservation, **terms)
        except (Fenced, DispatchRefused) as exc:
            report.check(f"{name} dispatched under current ownership", False, error=str(exc))
            budget.stop(f"ownership lost: {exc}")
            return None
        book.orders[key] = order.client_order_id
        if session.ledger.dispatch_send_authorized(order.client_order_id, "submit") and order.status is not OrderStatus.REJECTED:
            budget.dispatched.add(order.client_order_id)  # signed and sent (or in flight); a venue rejection created no order
        persist()
        if order.status is OrderStatus.REJECTED:
            # Refused locally or rejected by the venue: no order exists. Reported, and the sequence
            # stops (its later steps assume this one); nothing is left to cancel or look up.
            report.check(f"{name}: accepted for execution", False, reason=order.reason)
            budget.stop(f"{name} rejected: {order.reason}")
            return None
        return order

    def verify_executed(key: str) -> None:
        _verify_executed(book, budget, report, key)

    async def after(result: Any, key: str) -> bool:
        """Book a result's fills from the venue record; stop on any doubt."""
        book.note(result)
        if not await _sync(client, book, started, report):
            budget.stop("run fills could not be confirmed in the venue's trade record")
            return False
        verify_executed(key)
        bid, _ = await _best(http, args.rest_base, pair.altname)
        loss = book.loss(bid)
        if not report.check("running loss within --max-loss", loss <= budget.max_loss, loss=loss, max_loss=budget.max_loss):
            budget.stop(f"loss {loss} > {budget.max_loss}")
            return False
        return True

    async def current_loss() -> Decimal:
        bid, _ = await _best(http, args.rest_base, pair.altname)
        return book.loss(bid)

    async def sequence() -> None:
        bid, ask = await _best(http, args.rest_base, pair.altname)
        lot = Decimal(1).scaleb(-pair.lot_decimals)
        qty = _min_qty(pair, ask)
        # buy enough that the run's own inventory clears ordermin even if the fee is charged in base
        buy_qty = (qty * (1 + budget.fee_rate) / (1 - budget.fee_rate) / lot).to_integral_value(rounding=ROUND_UP) * lot
        cap = (ask * (1 + budget.slippage)).quantize(tick, rounding=ROUND_DOWN)
        far = (bid * Decimal("0.8")).quantize(tick, rounding=ROUND_DOWN)
        exit_floor = bid * (1 - budget.slippage * CLEANUP_SLOTS)

        # 1. capped buy: the venue cannot execute above `cap`. Its worst case includes the exit.
        if not await _exclusive(session, started, book, report, budget, "before the buy"):
            return
        worst_exit = buy_qty * (cap - exit_floor) + budget.fee_rate * buy_qty * exit_floor
        reservation = budget.admit("capped IOC buy", buy_qty * cap, report, acquires=buy_qty * cap, worst_loss=worst_exit)
        if reservation is None:
            return
        order = await submit("buy", "capped IOC buy", reservation, side=OrderSide.BUY, quantity=buy_qty, order_type=OrderType.LIMIT,
                             limit_price=cap, time_in_force=TimeInForce.IOC)
        if order is None:
            return
        buy = await record("capped IOC buy", await _settle(session, args.symbol, order.client_order_id), OrderStatus.FILLED)
        if buy.status is not OrderStatus.FILLED:
            budget.stop(f"buy ended {buy.status.value}")
        if not await after(buy, "buy"):
            return
        ours = [t for t in book.trades.values() if t.client_order_id == order.client_order_id]
        worst_price = max((t.price for t in ours), default=Decimal("0"))
        if not report.check("capped buy executed at or below its cap (venue trade record)", worst_price <= cap, worst_trade_price=worst_price, cap_price=cap):
            budget.stop("buy executed above its cap")
            return

        # 2./3. resting orders far from the market, cancelled. The stop sells only the run's own
        # inventory (venue record); its worst case is filling at its limit.
        own = (book.base / (1 + budget.fee_rate)).quantize(lot, rounding=ROUND_DOWN)  # room for a fee charged in base
        stop_limit = far - tick * 10
        if own < pair.ordermin:
            report.check("run inventory clears ordermin for the stop lifecycle", False, own=own, ordermin=pair.ordermin)
            budget.stop("run inventory below ordermin")
            return
        now_loss = await current_loss()
        steps = (
            ("stop", "stop-loss-limit far below", own * bid, Decimal("0"), max(Decimal("0"), _realized_if_sold(book, own, stop_limit, budget.fee_rate) - now_loss), bid,
             {"side": OrderSide.SELL, "quantity": own, "order_type": OrderType.STOP_LIMIT, "trigger_price": far, "limit_price": stop_limit, "time_in_force": TimeInForce.GTC}),
            ("rest", "resting limit far below", qty * far, qty * far, Decimal("0"), None,
             {"side": OrderSide.BUY, "quantity": qty, "order_type": OrderType.LIMIT, "limit_price": far, "time_in_force": TimeInForce.GTC}),
        )
        for key, name, worst_notional, acquires, worst_loss, price_bound, terms in steps:
            if not await _exclusive(session, started, book, report, budget, f"before the {key} order"):
                return
            selling = terms["side"] is OrderSide.SELL
            reservation = budget.admit(name, worst_notional, report, acquires=acquires, worst_loss=worst_loss, current_loss=await current_loss(),
                                       price_bound=price_bound, sell_quantity=Decimal(str(terms["quantity"])) if selling else None,
                                       available_inventory=book.base if selling else None)
            if reservation is None:
                return
            order = await submit(key, name, reservation, **terms)
            if order is None:
                return
            await record(name, await _venue_state(session, args.symbol, order.client_order_id), OrderStatus.ACCEPTED)
            try:
                await session.orders.cancel(order.client_order_id)
            except (Fenced, DispatchRefused) as exc:
                report.check(f"cancel {name} under current ownership", False, error=str(exc))
            canceled = await record(f"cancel {name}", await _venue_state(session, args.symbol, order.client_order_id), OrderStatus.CANCELED)
            if not canceled.status.is_terminal:
                budget.stop(f"{name} not confirmed terminal after cancel ({canceled.status.value})")
                return  # nothing more is sent while a run order may still be live
            budget.release(name)
            if not await after(canceled, key):
                return

        # 4. unfilled IOC: records Kraken's terminal status for it
        if not await _exclusive(session, started, book, report, budget, "before the IOC"):
            return
        reservation = budget.admit("unfilled IOC", qty * far, report, acquires=qty * far, current_loss=await current_loss())
        if reservation is None:
            return
        order = await submit("ioc", "unfilled IOC", reservation, side=OrderSide.BUY, quantity=qty, order_type=OrderType.LIMIT,
                             limit_price=far, time_in_force=TimeInForce.IOC)
        if order is None:
            return
        ioc = await _settle(session, args.symbol, order.client_order_id)
        report.observe("unfilled_ioc_status", {"mapped": ioc.status.value, "reason": ioc.reason, "raw": (ioc.raw or {}).get("order")})
        report.check("unfilled IOC is terminal without fill", ioc.status in (OrderStatus.CANCELED, OrderStatus.EXPIRED) and not ioc.filled_quantity, status=ioc.status.value)
        await after(ioc, "ioc")

    # Each phase is isolated: an exception is a failed check, never a skipped
    # cleanup or a lost report. The run record in the ledger says how far it got.
    interrupted: BaseException | None = None
    try:
        await sequence()
    except BaseException as exc:  # incl. CancelledError / KeyboardInterrupt: still clean up, then re-raise
        budget.stop(f"unhandled error: {type(exc).__name__}: {exc}")
        report.check("live sequence ran without an unhandled error", False, error=f"{type(exc).__name__}: {exc}")
        if not isinstance(exc, Exception):
            interrupted = exc
    persist("cleanup")
    reconciled: list[bool] = []

    async def reconcile() -> None:
        reconciled.append(await _reconcile_run(http, client, args, report, started, book, start_balances, pair, budget))

    for phase, coro in (("cleanup", lambda: _cleanup(http, session, args, report, budget, book, pair, started, verify_executed)),
                        ("post-run reconciliation", reconcile)):
        try:
            await coro()
        except BaseException as exc:
            report.check(f"{phase} ran without an unhandled error", False, error=f"{type(exc).__name__}: {exc}")
            if phase == "cleanup":
                report.observe("manual_action_required", f"cleanup failed ({type(exc).__name__}): run with --recover, or check open orders and {pair.base} by hand")
            if not isinstance(exc, Exception):
                interrupted = interrupted or exc
                break  # a second interrupt: stop, the report and the run record say what is left
    if interrupted is not None:
        raise interrupted
    # One completion authority (K252-EXT-04): "done" only if the gate finds every obligation
    # resolved and the final reconciliation passed - whatever the report observed.
    reconciliation_ok = bool(reconciled) and all(reconciled)
    completion = await _completion_gate(session, args.symbol, dict(book.orders), started, reconciliation_ok=reconciliation_ok,
                                        start_totals={asset: b.total for asset, b in start_balances.items()},
                                        price=await _price_or_none(http, args.rest_base, pair.altname))
    run_state["reconciliation"] = "passed" if reconciliation_ok and not completion.window else "failed"
    _persist_completion(session, run_state, completion, report, "done", args.symbol)


async def _cleanup(http: aiohttp.ClientSession, session: Session, args: argparse.Namespace, report: Report, budget: Budget,
                   book: RunBook, pair: Any, started: datetime, verify_executed: Any) -> None:
    """Separately bounded emergency policy: cancel every run order that may
    be open (journaled, fenced cancels), then sell back this run's own net
    acquisition (venue trade record) with at most two price-floored IOC
    sells. Anything left is reported for manual action / --recover."""
    client = session.client
    # The ledger, not memory, says which orders the run journaled: an interrupt can land between the
    # write-ahead journal and the moment the submit returned (the order may be live at the venue).
    for order in session.orders.orders.values():
        if order.intent.startswith(f"conformance:{book.run_id}:") and order.client_order_id not in book.orders.values():
            book.orders[order.intent.rsplit(":", 1)[-1]] = order.client_order_id
    await _await_in_flight(session, set(book.orders.values()))
    live_orders: list[str] = []
    for key, cid in list(book.orders.items()):
        local = session.orders.orders.get(cid)
        if local is not None and local.status is OrderStatus.REJECTED and cid not in budget.dispatched:
            report.check(f"cleanup: {key} order never created (rejected)", True)  # confirmed by the completion gate's complete history
            continue
        if not session.ledger.dispatch_send_authorized(cid, "submit"):
            # Interrupted before its send authorisation (or refused locally): conclude it
            # as never sent so it does not hold the account ledger open (Rev.2.5.2 review N1).
            why_not = await session.orders.conclude_never_sent(cid)
            if why_not is None:
                report.check(f"cleanup: {key} order never left this host", True)
                continue
            if cid not in budget.dispatched:
                continue  # refused locally and already concluded
        elif cid not in budget.dispatched:
            budget.dispatched.add(cid)
        state = await _venue_state(session, args.symbol, cid)
        if state.status.is_open or state.status is OrderStatus.UNKNOWN:
            try:
                await session.orders.cancel(cid)
            except (Fenced, DispatchRefused) as exc:
                report.check(f"cleanup: cancel {key} under current ownership", False, error=str(exc))
            state = await _venue_state(session, args.symbol, cid)
        book.note(state)
        report.check(f"cleanup: {key} order not open", state.status.is_terminal, status=state.status.value)
        if not state.status.is_terminal:
            live_orders.append(f"{key} ({state.status.value})")
    if not live_orders:
        # Every run order is confirmed terminal on the venue's record: none still holds inventory
        # (an interrupt can land between confirmation and Budget.release).
        budget.outstanding_sells.clear()
    if live_orders:
        report.check("cleanup: every dispatched run order confirmed terminal before selling", False, still_live=live_orders)
        report.observe("manual_action_required", f"run orders not confirmed terminal: {live_orders}; nothing was sold - run with --recover or cancel by hand")
        return
    if not report.check("cleanup: no contradictory venue evidence on record before selling (K252-EXT-03)", session.orders.is_consistent,
                        identity=sorted(session.orders.identity_conflicts), fills=sorted(session.orders.conflicting_fills)):
        report.observe("manual_action_required", "contradictory venue evidence on record: nothing sold automatically - run --recover")
        return
    if not await _sync(client, book, started, report):
        report.observe("manual_action_required", f"run fills unconfirmed by the venue record: nothing sold automatically; check {pair.base} by hand")
        report.check("cleanup: run inventory known from the venue record", False)
        return
    lot = Decimal(1).scaleb(-pair.lot_decimals)
    tick = Decimal(1).scaleb(-pair.pair_decimals)
    for attempt in range(1, CLEANUP_SLOTS + 1):
        balances = await client.get_balance_detail()
        free = balances[pair.base].free if pair.base in balances else Decimal("0")
        qty = min(book.base / (1 + budget.fee_rate), free).quantize(lot, rounding=ROUND_DOWN)
        if qty < pair.ordermin:
            break
        bid, ask = await _best(http, args.rest_base, pair.altname)
        loss_floor = _loss_floor(book, qty, budget.max_loss, budget.fee_rate)
        floor = max(bid * (1 - budget.slippage * attempt), loss_floor).quantize(tick, rounding=ROUND_UP)
        if floor > bid:
            report.check("cleanup can sell within --max-loss at the current market", False, bid=bid, loss_floor=loss_floor)
            report.observe("manual_action_required", f"selling {qty} {pair.base} now would exceed --max-loss: held for manual decision")
            break
        price_bound = max(bid, ask)
        name = f"IOC sell {attempt} (floor {floor})"
        reservation = budget.admit_cleanup(name, qty * price_bound, price_bound, report, sell_quantity=qty, available_inventory=book.base)
        if reservation is None:
            break
        key = f"cleanup{attempt}"
        try:
            order = await session.orders.submit(symbol=args.symbol, intent=f"conformance:{book.run_id}:{key}", reservation=reservation, side=OrderSide.SELL,
                                                quantity=qty, order_type=OrderType.LIMIT, limit_price=floor, time_in_force=TimeInForce.IOC)
        except (Fenced, DispatchRefused) as exc:
            report.check(f"cleanup {key} dispatched under current ownership", False, error=str(exc))
            break
        book.orders[key] = order.client_order_id
        if not session.ledger.dispatch_send_authorized(order.client_order_id, "submit"):
            report.check(f"cleanup {key} sent", False, reason=order.reason)  # refused before sending
            break
        budget.dispatched.add(order.client_order_id)
        sold = await _settle(session, args.symbol, order.client_order_id)
        if not sold.status.is_terminal:  # an IOC should be terminal; if not, cancel it before anything else
            try:
                await session.orders.cancel(order.client_order_id)
            except (Fenced, DispatchRefused) as exc:
                report.check(f"cleanup: cancel {key} under current ownership", False, error=str(exc))
            sold = await _settle(session, args.symbol, order.client_order_id)
        report.check(f"cleanup IOC sell {attempt}: {sold.status.value}", sold.status in (OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED), filled=sold.filled_quantity)
        book.note(sold)
        if not sold.status.is_terminal:
            # K252-EXT-01: its inventory stays promised; no further sell may be dispatched against it.
            report.check(f"cleanup IOC sell {attempt} confirmed terminal before any further sell", False, status=sold.status.value)
            report.observe("manual_action_required", f"cleanup sell {key} not confirmed terminal ({sold.status.value}): no further sell sent - run --recover")
            break
        budget.release(name)
        if not await _sync(client, book, started, report):
            report.observe("manual_action_required", "a cleanup sell's fills are unconfirmed by the venue record")
            break
        verify_executed(key)
    residual = book.base
    dust = max(pair.ordermin, lot)
    report.check("cleanup: run inventory returned (two-sided, venue record) (K25-10)", abs(residual) < dust, residual=residual, ordermin=pair.ordermin)
    if abs(residual) >= dust:
        report.observe("manual_action_required", f"run inventory {residual} {pair.base} not returned within the reserved cleanup capacity")


async def _reconcile_run(http: aiohttp.ClientSession, client: KrakenSpotClient, args: argparse.Namespace, report: Report, started: datetime,
                         book: RunBook, start_balances: dict[str, Any], pair: Any, budget: Budget) -> bool:
    """Final reconciliation; True only if every one of its checks passed."""
    results: list[bool] = []

    def check(name: str, ok: bool, **detail: Any) -> bool:
        results.append(report.check(name, ok, **detail))
        return results[-1]

    if budget.stopped:
        report.check("live sequence completed without a limit breach", False, stopped=budget.stopped)
    bid, _ = await _best(http, args.rest_base, pair.altname)
    check("session loss within --max-loss (venue record)", book.loss(bid) <= budget.max_loss, loss=book.loss(bid), max_loss=budget.max_loss)
    report.observe("history_visibility_samples_seconds", book.samples)
    if book.samples:
        report.observe("history_visibility_seconds_observed", max(book.samples))
    await asyncio.sleep(client.settings.history_visibility_seconds)
    ours = set(book.orders.values())
    activity = await client.account_activity(started, datetime.now(timezone.utc))
    end_balances = await client.get_balance_detail()
    check("run window: activity complete", activity.complete, reason=activity.incomplete_reason)
    foreign = [t.trade_id for t in activity.trades if t.client_order_id not in ours] + [o.exchange_order_id for o in activity.order_history if o.client_order_id not in ours]
    check("run window: no foreign activity - account exclusively ours (K25-13)", not foreign, foreign=foreign[:10])
    sent = set(budget.dispatched)
    history = {o.client_order_id for o in activity.order_history}
    check("run window: every dispatched run order in order history", sent <= history, missing=sorted(sent - history))
    check("run window: no run order left open", not [o for o in activity.open_orders if o.client_order_id in ours])
    venue_ours = {t.trade_id for t in activity.trades if t.client_order_id in ours}
    check("run window: venue trade record equals the run book (both directions)", venue_ours == set(book.trades),
                 venue_only=sorted(venue_ours - set(book.trades)), book_only=sorted(set(book.trades) - venue_ours))
    moved: dict[str, Decimal] = {}
    for m in activity.movements:
        moved[m.asset] = moved.get(m.asset, Decimal("0")) + m.amount
    traded: dict[str, Decimal] = {}
    for t in activity.trades:
        sign = 1 if t.side is OrderSide.BUY else -1
        quote = client.instruments.pair(t.symbol)
        traded[quote.base] = traded.get(quote.base, Decimal("0")) + sign * t.quantity
        traded[quote.quote] = traded.get(quote.quote, Decimal("0")) - sign * t.cost  # type: ignore[operator]
        traded[t.fee_asset] = traded.get(t.fee_asset, Decimal("0")) - t.fee
    breaks = []
    for asset in sorted(set(start_balances) | set(end_balances) | set(moved) | set(traded)):
        before = start_balances[asset].total if asset in start_balances else Decimal("0")
        after = end_balances[asset].total if asset in end_balances else Decimal("0")
        if after - before != moved.get(asset, Decimal("0")) or moved.get(asset, Decimal("0")) != traded.get(asset, Decimal("0")):
            breaks.append({"asset": asset, "start": before, "end": after, "ledger": moved.get(asset), "trades": traded.get(asset)})
    check("run window: exact asset conservation (balances = start + ledger = start + our trades) (K25-11)", not breaks, breaks=breaks)
    report.observe("trade_costs", [{"qty": t.quantity, "price": t.price, "cost": t.cost, "qty_x_price": t.quantity * t.price, "fee": t.fee, "fee_asset": t.fee_asset}
                                   for t in book.trades.values()])
    return all(results)


def _is_leg(movement: Any, trade_ids: set[str]) -> bool:
    """A base/quote/fee entry of one of these trades. Any other kind of entry
    (deposit, withdrawal, adjustment) is an event of its own, whatever
    reference it carries."""
    return movement.reference in trade_ids and movement.kind in ("trade", "fee")


def _leg_problem(trade: Any, activity: Any, instruments: KrakenInstrumentMap) -> str | None:
    """Do the venue's ledger entries for this one trade equal its terms, asset by asset?"""
    pair = instruments.pair(trade.symbol)
    legs: dict[str, Decimal] = {}
    for m in activity.movements:
        if _is_leg(m, {trade.trade_id}):
            legs[m.asset] = legs.get(m.asset, Decimal("0")) + m.amount
    legs = {a: v for a, v in legs.items() if v}
    expected = {a: v for a, v in trade_legs(trade, pair.base, pair.quote).items() if v}
    return None if legs == expected else f"trade {trade.trade_id} terms {expected} != its ledger entries {legs}"


def _foreign_items(activity: Any, ours: set[str]) -> dict[str, str]:
    """Everything in the window that is not this run's, by typed identity
    (``trade:``, ``order:`` or ``movement:`` and the venue's id, R255-02: the
    venue does not promise ids unique across its record types), each with its
    exact terms. An attestation covers an identity *with these terms*: an
    entry amended afterwards is a new, unattested one. Repeated identities of
    one type are refused by ``repeated_identities``."""
    our_trade_ids = {t.trade_id for t in activity.trades if t.client_order_id in ours}
    items: dict[str, str] = {}
    for t in activity.trades:
        if t.client_order_id not in ours:
            items[f"trade:{t.trade_id}"] = (f"trade {t.symbol} {t.side.value} {t.quantity} @ {t.price} cost {t.cost} fee {t.fee} {t.fee_asset} "
                                            f"order {t.exchange_order_id}")
    for o in activity.order_history:
        if o.client_order_id not in ours:
            items[f"order:{o.exchange_order_id}"] = f"order {o.status.value} {o.side} {o.order_type} {o.quantity} filled {o.filled_quantity}"
    for m in activity.movements:
        if not _is_leg(m, our_trade_ids):
            items[f"movement:{m.movement_id}"] = f"movement {m.kind} {m.amount} {m.asset} reference {m.reference}"
    return items


def _attested_items(named: list[str], foreign: dict[str, str]) -> tuple[dict[str, str], list[str]]:
    """The foreign items an operator's ids name, and the ids that name none or
    more than one type. Accepted: ``type:id``, or the venue's id alone if only
    one type of record carries it. A ledger entry may be named by its venue id
    (the movement id carries ``:<leg>``)."""
    entries: dict[str, str] = {}
    refused: list[str] = []
    for name in named:
        found = {}
        for identity, terms in foreign.items():
            kind, item = identity.split(":", 1)
            entry = item.rsplit(":", 1)[0] if kind == "movement" else item
            if name in (identity, f"{kind}:{entry}", item, entry):
                found[identity] = terms
        kinds = {identity.split(":", 1)[0] for identity in found}
        if len(kinds) == 1:
            entries.update(found)
        elif kinds:
            refused.append(f"{name} (ambiguous: {sorted(found)})")
        else:
            refused.append(name)
    return entries, refused


def _window_problems(client: KrakenSpotClient, activity: Any, end: dict[str, Any], ours: set[str], start_totals: dict[str, Decimal],
                     attested: dict[str, str]) -> list[str]:
    """The run window reconciled on one snapshot of the venue's record
    (K252-EXT-04, R254-01): complete activity; nothing foreign except what an
    operator attested, by id and exact terms; no order open; every trade equal
    to its own ledger entries; and exact asset conservation - every balance
    equals its start plus the ledger's movements, and those equal our trades
    plus the attested foreign entries."""
    problems: list[str] = []
    if not activity.complete:
        return [f"run window: activity record incomplete: {activity.incomplete_reason}"]
    foreign = _foreign_items(activity, ours)
    unattested = {i: terms for i, terms in sorted(foreign.items()) if attested.get(i) != terms}
    if unattested:
        problems.append(f"run window: foreign activity not attested {unattested}")
    repeated = repeated_identities(activity)
    if repeated:
        problems.append(f"run window: the venue's record repeats identities {repeated}")
    if [o for o in activity.open_orders if o.client_order_id in ours]:
        problems.append("run window: a run order is open")
    held = {asset: str(b.locked) for asset, b in sorted(end.items()) if b.locked}
    if held:  # a completed run has no order open, so nothing may hold capital: totals alone would not show it
        problems.append(f"run window: capital held by an open order {held}")
    foreign_open = sorted(str(o.exchange_order_id) for o in activity.open_orders if o.client_order_id not in ours)
    if foreign_open:  # not attestable: it can still execute after the verdict
        problems.append(f"run window: foreign order open {foreign_open}")
    moved: dict[str, Decimal] = {}
    for m in activity.movements:
        moved[m.asset] = moved.get(m.asset, Decimal("0")) + m.amount
    explained: dict[str, Decimal] = {}
    trade_ids = set()
    for t in activity.trades:
        if t.client_order_id in ours or f"trade:{t.trade_id}" not in unattested:
            trade_ids.add(t.trade_id)
            mismatch = _leg_problem(t, activity, client.instruments)
            if mismatch:  # totals can hide offsetting errors: each trade stands on its own
                problems.append(f"run window: {mismatch}")
            pair = client.instruments.pair(t.symbol)
            for asset, amount in trade_legs(t, pair.base, pair.quote).items():
                explained[asset] = explained.get(asset, Decimal("0")) + amount
    for m in activity.movements:
        identity = f"movement:{m.movement_id}"
        if identity in foreign and identity not in unattested and not _is_leg(m, trade_ids):
            explained[m.asset] = explained.get(m.asset, Decimal("0")) + m.amount
    for asset in sorted(set(start_totals) | set(end) | set(moved) | set(explained)):
        before = start_totals.get(asset, Decimal("0"))
        after = end[asset].total if asset in end else Decimal("0")
        if after - before != moved.get(asset, Decimal("0")) or moved.get(asset, Decimal("0")) != explained.get(asset, Decimal("0")):
            problems.append(f"run window: {asset} not conserved (start {before}, end {after}, ledger {moved.get(asset)}, explained {explained.get(asset)})")
    return problems


async def _conclude_fill_conflicts(session: Session, activity: Any) -> dict[str, str | None]:
    """Close fill conflicts (--recover only) on the rule the runtime uses: the
    venue's complete record holds the trade, equal to its own ledger entries.
    If its terms equal the booked copy, the other delivery was a defective
    answer; if nothing was booked, the venue's record is booked in the same
    transaction as the conclusion (R255-03). A record that
    contradicts the booked copy stays contained: an investigation, never
    settled by code. Returns why not (None: concluded) per fill id."""
    outcome: dict[str, str | None] = {}
    repeated = repeated_trade_ids(activity)
    for fill_id in sorted(session.orders.conflicting_fills):
        trade = next((t for t in activity.trades if t.trade_id == fill_id), None)
        if not activity.complete:
            outcome[fill_id] = "the venue's record is not complete"
        elif fill_id in repeated:  # R255-02: which of them settles it?
            outcome[fill_id] = "the venue's record holds more than one trade under this id"
        elif trade is None or not trade.client_order_id:
            outcome[fill_id] = "the venue's record holds no attributable trade under this id"
        elif any(m.reference == fill_id and m.kind not in ("trade", "fee") for m in activity.movements):
            outcome[fill_id] = "the venue adjusted this trade later: its record is not settled evidence"
        elif mismatch := _leg_problem(trade, activity, session.client.instruments):
            outcome[fill_id] = mismatch
        else:
            outcome[fill_id] = await session.orders.resolve_fill_conflict(
                fill_from_trade(trade), {"evidence": "complete venue trade record and its ledger entries", "as_of": activity.as_of.isoformat()})
    return outcome


async def _ledger_problems(session: Session, activity: Any, ours: set[str]) -> list[str]:
    """Do the ledger's own booked fills equal the venue's trade record for the
    run's orders (R254-02)? Compared trade by trade on every economic term
    (order, symbol, side, quantity, price, fee, fee asset, liquidity, cost)
    and per order on the filled quantity, in memory and as persisted.

    Each venue trade is first offered to ``OrderManager.book_venue_fills``,
    the one path from history to booking: an exact copy is a no-op, a fill the
    history showed late is booked, and different terms under a known id, or
    an unbooked id the record repeats, are recorded durably as a fill
    conflict. Nothing is ever changed to match here: a
    remaining difference is reported and blocks completion."""
    problems: list[str] = []
    run_trades = [t for t in activity.trades if t.client_order_id in ours]
    repeated = repeated_trade_ids(activity)
    # Converted here, not by the order manager: a fault in its conversion shows as a conflict.
    await session.orders.book_venue_fills((fill_from_trade(t) for t in run_trades), repeated)
    venue = {t.trade_id: t for t in run_trades}
    if again := sorted(repeated & set(venue)):
        problems.append(f"ledger: the venue's record repeats run trades {again}")
    booked = {f.fill_id: f for f in session.ledger.load_fills() if f.client_order_id in ours}
    for trade_id in sorted(set(venue) - set(booked)):
        problems.append(f"ledger: venue trade {trade_id} ({venue[trade_id].client_order_id}) is not booked")
    for fill_id in sorted(set(booked) - set(venue)):
        problems.append(f"ledger: booked fill {fill_id} ({booked[fill_id].client_order_id}) is not in the venue's trade record")
    for trade_id in sorted(set(venue) & set(booked)):
        differences = booked[trade_id].differences(fill_from_trade(venue[trade_id]))
        if differences:
            problems.append(f"ledger: fill {trade_id} differs from the venue's trade (ledger, venue): {differences}")
    persisted = {o.client_order_id: o for o in session.ledger.load_orders()}
    for cid in sorted(ours):
        traded = sum((t.quantity for t in venue.values() if t.client_order_id == cid), Decimal("0"))
        for where, order in (("in memory", session.orders.orders.get(cid)), ("persisted", persisted.get(cid))):
            if order is None:
                problems.append(f"ledger: run order {cid} missing {where}")
            elif order.filled_quantity != traded:
                problems.append(f"ledger: order {cid} filled {order.filled_quantity} {where} != venue trade record {traded}")
    return problems


async def _price_or_none(http: aiohttp.ClientSession, base: str, altname: str) -> Decimal | None:
    try:
        bid, _ = await _best(http, base, altname)
        return bid
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, KeyError):
        return None  # dust falls back to ordermin / lot


@dataclass
class Completion:
    """The single authority on whether a conformance run is finished
    (K252-EXT-02/04). Both the live run and ``--recover`` persist their phase
    from it, never from what the report happened to observe."""

    problems: list[str]
    residual: Decimal | None  # None: the activity record was incomplete - unknown, not zero
    dust: Decimal
    activity: Any
    window: list[str]  # the window reconciliation's own problems (also in ``problems``)
    foreign_out: Decimal  # base asset that attested or other foreign activity took out of the account
    as_of: datetime  # when the evidence was read: the verdict covers everything up to here

    @property
    def complete(self) -> bool:
        return not self.problems


def _account_state(activity: Any, balances: dict[str, Any]) -> dict[str, list[tuple[str, ...]]]:
    """Every record and balance, on its terms, in a form two reads can be compared in (repeats kept)."""
    def row(*values: Any) -> tuple[str, ...]:
        return tuple(str(v) for v in values)

    return {
        "trades": sorted(row(t.trade_id, t.client_order_id, t.exchange_order_id, t.symbol, t.side, t.quantity, t.price, t.cost, t.fee, t.fee_asset, t.timestamp)
                         for t in activity.trades),
        "orders": sorted(row(o.exchange_order_id, o.client_order_id, o.status, o.side, o.order_type, o.quantity, o.filled_quantity, o.created_at, o.updated_at)
                         for o in activity.order_history),
        "open orders": sorted(row(o.exchange_order_id, o.client_order_id, o.filled_quantity) for o in activity.open_orders),
        "movements": sorted(row(m.movement_id, m.kind, m.asset, m.amount, m.reference, m.timestamp) for m in activity.movements),
        "balances": sorted(row(asset, b.free, b.locked) for asset, b in balances.items() if b.total or b.locked),
    }


async def _changed_since(client: KrakenSpotClient, started: datetime, activity: Any, balances: dict[str, Any]) -> list[str]:
    """Confirm a snapshot (R255-01). Kraken offers no atomic read of activity
    and balances, so one pass can mix two states of the account. After the
    venue's history-visibility delay everything is read again: the whole
    window's activity up to now, then balances. Only if both passes agree on
    every record and on every free and held amount did nothing happen between
    the first read and the second - an order placed and cancelled, or
    movements that cancel out, are still in the second pass's history."""
    await asyncio.sleep(client.settings.history_visibility_seconds)
    try:
        again = await client.account_activity(started, datetime.now(timezone.utc))
        after = await client.get_balance_detail()
    except (ConnectionError, asyncio.TimeoutError, aiohttp.ClientError, ValueError) as exc:
        return [f"run window: the account state could not be confirmed ({type(exc).__name__}: {exc})"]
    if not again.complete:
        return [f"run window: the account state could not be confirmed ({again.incomplete_reason})"]
    first, second = _account_state(activity, balances), _account_state(again, after)
    return [f"run window: the account changed while it was reconciled - {part}: before {[r for r in first[part] if r not in second[part]]}, "
            f"after {[r for r in second[part] if r not in first[part]]}" for part in first if first[part] != second[part]]


async def _completion_gate(session: Session, symbol: str, orders: dict[str, str], started: datetime, *,
                           start_totals: dict[str, Decimal] | None, attested_foreign: dict[str, str] | None = None,
                           reconciliation_ok: bool | None = None, attested: dict[str, Any] | None = None,
                           price: Decimal | None = None) -> Completion:
    """A run is complete only if: every run dispatch is concluded; every run
    order is terminal on fresh venue evidence (or concluded as never sent) and
    in the ledger, with the same status;
    the venue's activity record since the run started is complete; every run
    order's identity and fills agree across the order record, the trade
    record and the ledger; no contradictory venue evidence is on record; the
    run window reconciles - nothing foreign unattested, exact conservation of
    every asset; the run's residual inventory is zero, unsellable dust, or
    exactly the quantity an operator attested to keeping; and - for a live
    run - its final reconciliation passed too.

    Everything is judged here, every time, on one snapshot read after the last
    order lookup (R254-01/02), and a verdict of complete is given only once a
    second full read confirms that snapshot (R255-01, ``_changed_since``). The
    verdict covers events up to ``as_of``, the first read's cutoff: they have
    had the history-visibility delay to appear. Another actor's activity
    *after* the second read cannot be excluded from here; account exclusivity
    is the operator's obligation (one lock per account and host).

    No earlier verdict is an input: one that passed before a trade says
    nothing about what happened during or after it.
    ``reconciliation_ok`` can only add a failure, never excuse one."""
    problems: list[str] = []
    client = session.client
    pair = client.instruments.pair(symbol)
    lot = Decimal(1).scaleb(-pair.lot_decimals)
    dust = max(pair.ordermin, lot)
    if price and getattr(pair, "costmin", None):
        dust = max(dust, (pair.costmin / price).quantize(lot, rounding=ROUND_UP))  # below costmin it cannot be sold either
    ours = set(orders.values())
    open_dispatch = sorted({d["client_order_id"] for d in session.ledger.open_dispatches()} & ours)
    if open_dispatch:
        problems.append(f"dispatches not concluded: {open_dispatch}")
    rejected: set[str] = set()
    not_terminal: dict[str, str] = {}
    for key, cid in sorted(orders.items()):
        local = session.orders.orders.get(cid)
        if local is not None and local.status is OrderStatus.REJECTED:
            rejected.add(cid)
            if not session.ledger.dispatch_send_authorized(cid, "submit"):
                continue  # never left this host (journal proof)
        fresh = await _venue_state(session, symbol, cid)
        if not fresh.status.is_terminal:
            not_terminal[cid] = f"{key} not terminal on the venue's record ({fresh.status.value})"
    # The snapshot: activity, then balances. Two reads, not one state: see the confirmation below.
    as_of = datetime.now(timezone.utc)
    activity = await client.account_activity(started, as_of)
    balances = await client.get_balance_detail()
    on_record = {o.client_order_id for o in [*activity.order_history, *activity.open_orders]} | {t.client_order_id for t in activity.trades}
    for cid, problem in not_terminal.items():
        if cid in rejected and activity.complete and activity.order_history_complete and cid not in on_record:
            # The venue answered the AddOrder with a rejection and its complete record holds no
            # order and no trade for it: it never existed (Rev.2.5.3 review D-1). A point lookup
            # cannot find it, by definition.
            continue
        problems.append(problem)
    residual = Decimal("0")
    foreign = _foreign_items(activity, ours)
    foreign_out = -sum((m.amount for m in activity.movements if f"movement:{m.movement_id}" in foreign and m.asset == pair.base and m.amount < 0), Decimal("0"))
    if start_totals is None:
        window = ["run window: start balances not recorded - conservation cannot be established"]
    else:
        window = _window_problems(client, activity, balances, ours, start_totals, attested_foreign or {})
    problems += window
    if activity.complete:
        problems += await _ledger_problems(session, activity, ours)
        for key, cid in sorted(orders.items()):
            trades = [t for t in activity.trades if t.client_order_id == cid]
            records = [o for o in activity.order_history if o.client_order_id == cid]
            local = session.orders.orders.get(cid)
            ids = {t.exchange_order_id for t in trades} | {o.exchange_order_id for o in records if o.exchange_order_id}
            for xid in ids:
                session.orders.record_identity_evidence(cid, xid, "account_activity at completion")  # durable, contained
            if local is not None and local.exchange_order_id:
                ids.add(local.exchange_order_id)
            if len(ids) > 1:
                problems.append(f"{key}: exchange order identity differs across the evidence {sorted(ids)}")
            traded = sum((t.quantity for t in trades), Decimal("0"))
            if not records and cid not in rejected:
                problems.append(f"{key}: no order record in the venue's history")
            for o in records:
                if o.filled_quantity is not None and o.filled_quantity != traded:
                    problems.append(f"{key}: order record filled {o.filled_quantity} != trade record {traded}")
        for t in activity.trades:
            if t.client_order_id in ours:
                residual += t.quantity if t.side is OrderSide.BUY else -t.quantity
                if t.fee_asset == pair.base:
                    residual -= t.fee
        if abs(residual) >= dust:
            kept = (attested or {}).get("quantity")
            if kept is None or Decimal(str(kept)) != residual:
                problems.append(f"residual run inventory {residual} {pair.base} unresolved (sell it with --recover --sell-residual, "
                                f"or attest keeping exactly that quantity with --attest-residual)")
    persisted = {o.client_order_id: o for o in session.ledger.load_orders()}
    for key, cid in sorted(orders.items()):
        # The ledger must have concluded the order too, and alike: it is what the next run and
        # every restart work from (an order left UNKNOWN there blocked both --live and --recover).
        statuses = {o.status for o in (session.orders.orders.get(cid), persisted.get(cid)) if o is not None}
        on_venue = {o.status for o in activity.order_history if o.client_order_id == cid}
        if any(not status.is_terminal for status in statuses) or len(statuses | on_venue) > 1:
            problems.append(f"{key}: ledger status {sorted(x.value for x in statuses)} != venue record {sorted(x.value for x in on_venue)}")
    if not session.orders.is_consistent:
        problems.append(f"contradictory venue evidence on record (identity {sorted(session.orders.identity_conflicts)}, fills {sorted({*session.orders.conflicting_fills, *session.orders.pending_fills})})")
    if reconciliation_ok is False:
        problems.append("final reconciliation failed")
    if not problems:
        changed = await _changed_since(client, started, activity, balances)
        problems += changed
        window += changed
    return Completion(problems, residual if activity.complete else None, dust, activity, window, foreign_out, as_of)


def _persist_completion(session: Session, state: dict[str, Any], completion: Completion, report: Report, done_phase: str, symbol: str) -> None:
    """Record the gate's final verdict (one report check) and persist the phase from it."""
    report.check("run completion gate: every obligation resolved (K252-EXT-02/04)", completion.complete, problems=completion.problems,
                 residual=completion.residual, dust=completion.dust)
    pair = session.client.instruments.pair(symbol)
    residual = completion.residual
    state["residual_inventory"] = {"asset": pair.base, "quantity": None if residual is None else str(residual),
                                   "status": "unknown" if residual is None else "zero" if not residual else
                                   ("dust" if abs(residual) < completion.dust else ("attested" if completion.complete else "open"))}
    state["reconciled_as_of"] = completion.as_of.isoformat()  # the evidence time of this verdict; informational, never reused
    if completion.complete:
        state["phase"] = done_phase
        state.pop("unresolved", None)
    else:
        state["phase"] = "needs-recovery"
        state["unresolved"] = completion.problems
        report.observe("manual_action_required", f"run left needs-recovery: {completion.problems}")
    session.save(state)


async def _sell_residual(http: aiohttp.ClientSession, session: Session, args: argparse.Namespace, report: Report, state: dict[str, Any],
                         residual: Decimal, orders: dict[str, str]) -> None:
    """--recover --sell-residual: the operator-authorised resolution of a run's
    residual inventory. Price-floored IOC sells (best bid x (1 - slippage x
    attempt)), one at a time - never a second while the first is unresolved -
    each within --max-order-notional, fee-inclusive, at most CLEANUP_SLOTS."""
    client = session.client
    pair = client.instruments.pair(state["symbol"])
    lot, tick = Decimal(1).scaleb(-pair.lot_decimals), Decimal(1).scaleb(-pair.pair_decimals)
    taker, maker = await client.fee_rates(state["symbol"])
    fee = max(taker, maker, args.max_fee_rate)
    remaining = residual
    for attempt in range(1, RECOVERY_SELL_SLOTS + 1):
        balances = await client.get_balance_detail()
        free = balances[pair.base].free if pair.base in balances else Decimal("0")
        qty = min(remaining / (1 + fee), free).quantize(lot, rounding=ROUND_DOWN)
        if qty < pair.ordermin:
            break
        bid, ask = await _best(http, args.rest_base, pair.altname)
        floor = (bid * (1 - args.max_slippage * min(attempt, CLEANUP_SLOTS))).quantize(tick, rounding=ROUND_UP)
        # a residual larger than the per-order cap is sold in pieces (each a separate, sequential obligation)
        qty = min(qty, (args.max_order_notional / max(bid, ask)).quantize(lot, rounding=ROUND_DOWN))
        if qty < pair.ordermin:
            report.check(f"recovery sell {attempt}: --max-order-notional admits at least ordermin", False, cap=args.max_order_notional)
            break
        notional = qty * max(bid, ask)
        reservation = Reservation.build(f"conformance recovery: residual sell {attempt}", notional, max_fee_rate=fee,
                                        max_quantity=Reservation.sell_inventory(qty, fee), price_bound=max(bid, ask))
        # Unique across processes and crashes (Rev.2.5.3 review NEW-2): a reused key would
        # overwrite an earlier recovery order in the run record and drop its fills.
        key = f"recovery{int(state.get('recovery_attempts') or 0)}_{uuid.uuid4().hex[:8]}_{attempt}"
        try:
            order = await session.orders.submit(symbol=state["symbol"], intent=f"conformance:{state['run_id']}:{key}", reservation=reservation,
                                                side=OrderSide.SELL, quantity=qty, order_type=OrderType.LIMIT, limit_price=floor,
                                                time_in_force=TimeInForce.IOC)
        except (Fenced, DispatchRefused) as exc:
            report.check(f"recovery sell {attempt} dispatched under current ownership", False, error=str(exc))
            break
        orders[key] = order.client_order_id
        state.setdefault("orders", {})[key] = order.client_order_id
        session.save(state)
        sold = await _settle(session, state["symbol"], order.client_order_id)
        if not sold.status.is_terminal:
            try:
                await session.orders.cancel(order.client_order_id)
            except (Fenced, DispatchRefused) as exc:
                report.check(f"recovery: cancel {key} under current ownership", False, error=str(exc))
            sold = await _settle(session, state["symbol"], order.client_order_id)
        if not report.check(f"recovery sell {attempt} confirmed terminal before any further sell", sold.status.is_terminal, status=sold.status.value):
            break
        remaining -= sold.filled_quantity or Decimal("0")
        await asyncio.sleep(client.settings.history_visibility_seconds)


async def recover(http: aiohttp.ClientSession, session: Session, args: argparse.Namespace, report: Report) -> None:
    """K251-10 / K252-EXT-02: after a hard kill or an unfinished run. Cancel
    every run order the ledger records as possibly live (journaled, fenced);
    then, if the operator authorised it, resolve the run's residual inventory
    (``--sell-residual``) or record the decision to keep it
    (``--attest-residual``). The phase is set only by the completion gate: a
    run stays needs-recovery - and --recover stays available - until every
    obligation is resolved."""
    state = session.state()
    if not state or state.get("phase") in ("done", "recovered"):
        report.check("recovery: an unfinished conformance run is recorded in the ledger", False, state=state)
        return
    report.observe("recovered_run", state)
    started = datetime.fromisoformat(state["started"])
    orders = dict(state.get("orders") or {})
    for order in session.orders.orders.values():  # journaled but not yet in the run record (interrupted submit)
        if order.intent.startswith(f"conformance:{state['run_id']}:") and order.client_order_id not in orders.values():
            orders[order.intent.rsplit(":", 1)[-1]] = order.client_order_id
    state["orders"] = orders
    state["recovery_attempts"] = int(state.get("recovery_attempts") or 0) + 1
    session.save(state)  # durable before anything is sent: keys and attempts survive a crash
    await _await_in_flight(session, set(orders.values()))
    session.ledger.assert_owner()  # the never-signed proof below holds only for the current owner
    conflicted = sorted(set(orders.values()) & set(session.orders.identity_conflicts))
    if conflicted:
        history = await session.client.account_activity(started, datetime.now(timezone.utc))
        for cid in conflicted:
            why_not = session.orders.conclude_identity_conflict(cid, history)
            report.check(f"recovery: identity conflict on {cid} concluded on the venue's complete record", why_not is None, why_not=why_not)
    if session.orders.conflicting_fills:
        history = await session.client.account_activity(started, datetime.now(timezone.utc))
        for fill_id, why_not in (await _conclude_fill_conflicts(session, history)).items():
            report.check(f"recovery: fill conflict on {fill_id} concluded on the venue's complete record", why_not is None, why_not=why_not)
    for key, cid in orders.items():
        if not session.ledger.dispatch_send_authorized(cid, "submit"):
            # No send authorisation journaled: conclude it as never sent (order REJECTED,
            # dispatch sent=False) if the proof holds; otherwise it is treated as possibly live.
            local = session.orders.orders.get(cid)
            if local is not None and local.status is OrderStatus.REJECTED and session.ledger.last_dispatch(cid, "submit") is not None \
                    and not any(d["client_order_id"] == cid for d in session.ledger.open_dispatches()):
                # already concluded unsent (a local refusal, or the takeover reconciliation's proof)
                report.check(f"recovery: {key} order never left this host (no send authorisation journaled)", True, client_order_id=cid)
                continue
            why_not = await session.orders.conclude_never_sent(cid)
            if why_not is None:
                report.check(f"recovery: {key} order never left this host (no send authorisation journaled)", True, client_order_id=cid)
                continue
            report.observe(f"recovery_{key}_not_proven_unsent", why_not)
        result = await _venue_state(session, state["symbol"], cid)
        if result.status.is_open or result.status is OrderStatus.UNKNOWN:
            try:
                await session.orders.cancel(cid)
            except (Fenced, DispatchRefused) as exc:
                report.check(f"recovery: cancel {key} under current ownership", False, error=str(exc))
            result = await _venue_state(session, state["symbol"], cid)
        report.check(f"recovery: {key} order terminal", result.status.is_terminal, status=result.status.value)
    account = session.client.account_id()
    if getattr(args, "attest_foreign", None):
        ids = sorted({i.strip() for i in args.attest_foreign.split(",") if i.strip()})
        window = await session.client.account_activity(started, datetime.now(timezone.utc))
        foreign = _foreign_items(window, set(orders.values()))
        entries, refused = _attested_items(ids, foreign)
        repeated = repeated_identities(window)
        if report.check("recovery: every attested id is foreign activity in the run window", window.complete and not refused and not repeated,
                        unknown=refused, repeated=repeated, complete=window.complete):
            state.setdefault("foreign_attestations", []).append({"ids": ids, "account": account, "entries": entries, "reason": args.attest_reason,
                                                                 "at": _utcnow().isoformat()})
            session.save(state)
            report.observe("foreign_activity_attested", entries)

    attested_foreign: dict[str, str] = {}
    for attestation in state.get("foreign_attestations", []):
        if attestation.get("account") == account:  # Rev.2.5.5 and earlier recorded untyped ids: they cover nothing, attest again
            attested_foreign.update(attestation.get("entries") or {})
    start_totals = {a: Decimal(v) for a, v in state["start_balances"].items()} if "start_balances" in state else None
    altname = session.client.instruments.pair(state["symbol"]).altname

    async def gate() -> Completion:
        """The whole verdict, from fresh evidence, each time it is needed (R254-01)."""
        return await _completion_gate(session, state["symbol"], orders, started, start_totals=start_totals, attested_foreign=attested_foreign,
                                      attested=state.get("residual_attestation"), price=await _price_or_none(http, args.rest_base, altname))

    completion = await gate()
    only_inventory = completion.problems and all(p.startswith("residual run inventory") for p in completion.problems)
    if only_inventory and getattr(args, "sell_residual", False) and completion.foreign_out:
        # Which holding the foreign sale or withdrawal took cannot be known: selling the full residual
        # now could sell inventory that is not the run's.
        report.check("recovery: --sell-residual only while no foreign activity took the asset out of the account", False,
                     foreign_out=completion.foreign_out, resolve="sell by hand if needed, then --attest-residual")
    elif only_inventory and getattr(args, "sell_residual", False):
        await _sell_residual(http, session, args, report, state, completion.residual or Decimal("0"), orders)
        completion = await gate()  # covers every movement up to now, the recovery sells included
    elif only_inventory and getattr(args, "attest_residual", None):
        # The operator's decision to keep exactly this quantity: recorded durably with the run, never a sale.
        state["residual_attestation"] = {"quantity": str(completion.residual), "reason": args.attest_residual, "at": _utcnow().isoformat(),
                                         "asset": session.client.instruments.pair(state["symbol"]).base}
        report.observe("residual_attested", state["residual_attestation"])
        completion = await gate()
    report.check("recovery: run window reconciled from the venue record (K252-EXT-04)", not completion.window, problems=completion.window)
    state["reconciliation"] = "failed" if completion.window else "passed"
    report.observe("recovered_run_inventory", {"quantity": completion.residual})
    _persist_completion(session, state, completion, report, "recovered", state["symbol"])
    if not completion.complete:
        report.observe("recovery_incomplete", f"run left needs-recovery: re-run --recover; unresolved {completion.problems}")


# --------------------------------------------------------------------- run
def new_report(args: argparse.Namespace) -> tuple[Report, str | None, str]:
    refusal, environment = endpoint_policy(args)
    return Report(args.symbol, evidence_class(args, environment), args.rest_base, args.ws_url, provenance(args, environment)), refusal, environment


async def run(args: argparse.Namespace, report: Report | None = None) -> Report:
    """Never raises except on an interrupt: every failure is a failed check in the returned report."""
    if report is None:
        report, refusal, environment = new_report(args)
    else:
        refusal, environment = endpoint_policy(args)
    if refusal:
        report.check("endpoint policy", False, refusal=refusal)
        return report
    # K251-02: the operator authorization and capital policy are enforced here, at execution, not only by the CLI.
    problems = policy_problems(args)
    if problems:
        report.check("operator authorization and capital policy (K251-02)", False, missing=problems)
        report.completed = True
        return report
    key, secret = credentials(environment)
    if not report.check("credentials present", bool(key and secret), env="KRAKEN_SIM_API_*" if environment == "simulated" else "KRAKEN_API_*"):
        report.completed = True
        return report
    session: Session | None = None
    try:
        async with aiohttp.ClientSession() as http:
            instruments = await KrakenInstrumentMap.fetch(http, args.rest_base)
            counter_max, decay = RATE_TIERS[args.rate_tier]
            settings = KrakenSettings(account_history_start=datetime.fromisoformat(args.history_start), history_visibility_seconds=args.visibility,
                                      rate_counter_max=counter_max, rate_decay_per_second=decay, account_label=getattr(args, "account", None),
                                      migrate_host=getattr(args, "migrate_host", False))
            client = KrakenSpotClient(http, key, secret, instruments, settings, args.rest_base)  # no authority until OrderManager binds the journal
            if args.recover:
                session = await Session.open(client, args.ledger, instruments.pair(args.symbol).quote, report)
                if session is not None:
                    await recover(http, session, args, report)
            else:
                state = await preflight(http, client, args, report)
                if args.live:
                    budget = Budget(args)
                    if "balances" in state:
                        quote = state["balances"].get(state["pair"].quote)
                        report.check("free quote covers the session budget", quote is not None and quote.free >= args.max_session_notional,
                                     free=quote.free if quote else 0, session=args.max_session_notional)
                    session = await Session.open(client, args.ledger, state["pair"].quote, report)
                    if session is not None:
                        previous = session.state()
                        report.check("no unfinished conformance run in the account ledger (else --recover)", not previous or previous.get("phase") in ("done", "recovered"),
                                     previous=previous)
                        report.check("the account ledger holds no open orders", not session.orders.open_orders(),
                                     open=[o.client_order_id for o in session.orders.open_orders()])
                    # K25-01: the live phase is entered only if every preflight check passed.
                    if not report.check("preflight gate: every prerequisite passed before any real order", all(c["ok"] for c in report.checks),
                                        failed=[c["check"] for c in report.checks if not c["ok"]]):
                        report.observe("live_phase", "not entered")
                    elif session is not None:
                        await live(http, session, args, report, state, budget)
    except PolicyRefused as exc:
        report.check("operator authorization and capital policy (K251-02)", False, error=str(exc))
    except Exception as exc:
        report.check("tool ran without an unhandled error", False, error=f"{type(exc).__name__}: {exc}")
    finally:
        if session is not None:
            await session.close()
    report.completed = True  # reached only without an interrupt; interrupts propagate and the report never passes
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbol", default="BTCUSD")
    ap.add_argument("--rest-base", default=PRODUCTION_REST)
    ap.add_argument("--ws-url", default=PRODUCTION_WS)
    ap.add_argument("--simulated", action="store_true", help="loopback fake venue (evidence SIMULATED, KRAKEN_SIM_API_* credentials)")
    ap.add_argument("--hours", type=float, default=24.0, help=f"account history window to audit (>= {MIN_EVIDENCE_HOURS})")
    ap.add_argument("--quiet-minutes", type=float, default=10.0, help=f"the account must show no activity for this long (>= {MIN_QUIET_MINUTES})")
    ap.add_argument("--history-start", default="2020-01-01T00:00:00+00:00", help="start of this account's history (ISO, with zone)")
    ap.add_argument("--visibility", type=float, default=10.0, help="assumed history visibility delay (s)")
    ap.add_argument("--ws-seconds", type=float, default=30.0)
    ap.add_argument("--measure-ohlc-lag", action="store_true")
    ap.add_argument("--live", action="store_true", help="place real minimum-size orders (LIVE_CONFORMANCE)")
    ap.add_argument("--recover", action="store_true", help="after a hard kill: cancel the recorded run's live orders and report its inventory")
    ap.add_argument("--account", help="label of the Kraken account the key belongs to (same label for every key of one account); required for --live/--recover")
    ap.add_argument("--ledger", type=Path, help="the account's dedicated ledger (ownership lease, order journal, run record); required for --live/--recover")
    ap.add_argument("--max-order-notional", type=Decimal, default=Decimal("0"), help="cap on capital at risk per order (quote); executed notional verified")
    ap.add_argument("--max-session-notional", type=Decimal, default=Decimal("0"), help="cap on all orders' worst-case notional incl. reserved cleanup")
    ap.add_argument("--max-orders", type=int, default=0, help=f"maximum orders sent, cleanup included ({CLEANUP_SLOTS} reserved for cleanup)")
    ap.add_argument("--max-loss", type=Decimal, default=Decimal("-1"), help="maximum permitted loss (quote), projected before every order")
    ap.add_argument("--max-slippage", type=Decimal, default=Decimal("-1"), help="price cap/floor offset for IOC buys and cleanup sells (e.g. 0.005)")
    ap.add_argument("--max-fee-rate", type=Decimal, default=Decimal("0.004"),
                    help="highest fee rate reserved for (fee-inclusive capital and loss projection); must cover the account's TradeVolume rates")
    ap.add_argument("--migrate-host", action="store_true", help="the account's ledger was last used on another host: take it over here (recorded)")
    ap.add_argument("--sell-residual", action="store_true", help="with --recover: sell the run's residual inventory (price-floored IOC, one at a time)")
    ap.add_argument("--attest-foreign", metavar="IDS", help="with --recover: comma-separated foreign activity in the run window that the "
                    "operator has investigated, as trade:ID, order:ID or movement:ID (an ID alone if only one type of record carries it); needs --attest-reason")
    ap.add_argument("--attest-reason", help="the operator's explanation recorded with --attest-foreign")
    ap.add_argument("--attest-residual", metavar="REASON", help="with --recover: record the operator's decision to keep the run's exact residual inventory")
    ap.add_argument("--rate-tier", choices=sorted(RATE_TIERS), default="starter", help="Kraken verification tier (REST counter); 'unlimited' with --simulated only")
    ap.add_argument("--confirm-live", action="store_true")
    ap.add_argument("--report", type=Path)
    args = ap.parse_args(argv)
    args.symbol = args.symbol.upper()
    args.rest_base = args.rest_base.rstrip("/")
    args.refused = None
    if not args.live and not args.recover and args.max_slippage < 0:
        args.max_slippage = Decimal("0.005")  # read-only: only shapes the validated capped-IOC body
    problems = policy_problems(args)
    if problems:
        args.refused = ("--live trades real funds (AGENTS §6): it requires " if args.live else "refused: requires ") + ", ".join(problems)
    return args


async def _with_termination_signals(coro: Any) -> Any:
    """SIGTERM / SIGHUP (a kill, a dropped ssh session) are handled like
    Ctrl-C: the run is cancelled, cleanup and post-run checks still run, and
    the report is written and fails. A hard kill (SIGKILL, power loss) cannot
    be handled: the ledger's run record and journal remain for --recover."""
    import signal

    task = asyncio.ensure_future(coro)
    loop = asyncio.get_running_loop()
    installed = []
    for sig in (signal.SIGTERM, signal.SIGHUP):
        try:
            loop.add_signal_handler(sig, task.cancel)
            installed.append(sig)
        except (NotImplementedError, RuntimeError, ValueError):  # not on this platform / not the main thread
            pass
    try:
        return await task
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.refused:
        print(args.refused, file=sys.stderr)
        return 2
    report, _, _ = new_report(args)
    report.autosave = args.report  # K251-10: written after every check, so a hard kill leaves the report so far
    try:
        asyncio.run(_with_termination_signals(run(args, report)))
    finally:  # the report is written whatever happens, interrupts included
        if not report.completed:
            report.check("run completed (not interrupted)", False)
            report.observe("manual_action_required", "the run was interrupted: run with --recover, or check open orders and inventory by hand")
        text = json.dumps(report.to_dict(), indent=2, default=str)
        if args.report:
            _atomic_write(args.report, text)
        print(text)
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
