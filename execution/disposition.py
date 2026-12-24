"""Disposition of ambiguous orders (VG-02): the single authority for VOID.

An order is ambiguous when the venue cannot find it and it was never
acknowledged (status PENDING or UNKNOWN, nothing booked). "Not found" is not
evidence; neither is balance equality on its own, because offsetting
activity, delayed fees or incomplete history can hide an execution. The
order may be closed as VOID only when **every** condition below holds; any
missing piece of evidence keeps it UNKNOWN and contained:

0. the order was never acknowledged: no exchange order id and no ledger
   event ever recorded it accepted, partially filled or filled;
1. the venue declares audited account history and its finality rule
   (``VenueCapabilities``), and the request was journaled with the deadline
   the venue enforced (dispatch journal);
2. finality: now >= request deadline + clock skew + history visibility lag,
   so the venue can no longer accept it and any execution must be visible;
3. history covers the whole window [dispatch - skew, now], within retention,
   and its evidence is internally consistent: the client attests every page
   was retrieved (at least one), the account snapshot was taken at the end
   of the window (not before, not in the future), every record falls inside
   the declared window and the open-order list holds only open orders;
4. no trade in the window carries the order's id, and every trade in the
   window is a fill already booked in the ledger with identical terms;
5. every balance movement in the window is attributed: trade and fee legs
   reconcile exactly with booked trades, deposits/withdrawals with ledger
   deposits; any other movement (rebate, delayed fee, adjustment) blocks;
6. the complete open-order list contains neither this order nor any order
   the ledger does not hold as working;
7. venue balances equal ledger balances exactly, and venue locked funds equal
   the reservations of the ledger's working orders exactly;
8. no venue fill is awaiting booking locally.

Trades in the window that belong to known orders but are not yet booked are
returned to the caller to be booked (delayed fills); they block VOID until
booked, and their presence for the candidate order means it executed.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType
from execution.exchange.base import AccountActivity, CapabilityUnavailable, ExchangeClient, LiveOrderResult, VenueTrade
from execution.order_state import _VOID_SEAL, Fill, ManagedOrder, VoidAuthorization

_ZERO = Decimal("0")

ReservationFn = Callable[[ManagedOrder], tuple[str, Decimal]]


@dataclass(frozen=True, slots=True)
class LedgerView:
    """What the ledger asserts, gathered by the caller at decision time."""

    fills: Mapping[str, Fill]  # booked fills by fill_id
    orders: Mapping[str, ManagedOrder]  # every known order by client id
    balances: Mapping[str, Decimal]  # ledger-derived totals
    deposit_references: Mapping[str, tuple[str, Decimal]]  # reference -> (asset, amount)
    pending_fills: int
    instruments: Mapping[str, tuple[str, str]]  # symbol -> (base, quote)
    acknowledged: frozenset[str] = frozenset()  # orders the venue ever acknowledged (ledger events)
    # Ledger balances at the venue's history start, when the venue was created
    # by migrating a pre-v4 ledger: its opening-balance adjustments are
    # attributable to exactly these amounts and to nothing else.
    opening_balances: Mapping[str, Decimal] = field(default_factory=dict)
    sent: frozenset[str] = frozenset()  # orders whose submit request left (or may have left)


@dataclass(frozen=True, slots=True)
class Verdict:
    void: bool
    reasons: tuple[str, ...]
    unbooked_trades: tuple[VenueTrade, ...] = ()
    evidence: dict[str, Any] = field(default_factory=dict)
    awaiting_finality: bool = False  # normal: the venue could still act on it
    authorization: VoidAuthorization | None = None  # issued only with void=True
    venue_record: LiveOrderResult | None = None  # the venue's own historical record of the order
    repeated_trades: frozenset[str] = frozenset()  # trade ids the venue's record holds more than once

    @property
    def executed(self) -> bool:
        return any(t.client_order_id for t in self.unbooked_trades)


def _legs(trade: VenueTrade, base: str, quote: str) -> dict[str, Decimal]:
    """Expected signed total-balance change per asset for one trade."""
    notional = trade.notional
    legs: dict[str, Decimal] = defaultdict(lambda: _ZERO)
    if trade.side is OrderSide.BUY:
        legs[base] += trade.quantity
        legs[quote] -= notional
    else:
        legs[base] -= trade.quantity
        legs[quote] += notional
    legs[trade.fee_asset] -= trade.fee
    return {a: v for a, v in legs.items() if v != 0}


def _repeated(ids: Iterable[str]) -> list[str]:
    return sorted(i for i, count in Counter(ids).items() if count > 1)


def repeated_identities(activity: AccountActivity) -> list[str]:
    """Identities (``trade:``, ``order:`` or ``movement:`` and the venue's id)
    the venue's record holds more than once within one type. One id is one
    event: a second record under it, identical or not, cannot be told apart,
    attested, counted or booked. The one rule for every consumer of account
    history (R255-02, R256-01): never select one of the copies."""
    return [f"{kind}:{i}" for kind, ids in (
        ("movement", [m.movement_id for m in activity.movements]),
        ("order", [o.exchange_order_id for o in activity.order_history if o.exchange_order_id]),
        ("trade", [t.trade_id for t in activity.trades]),
    ) for i in _repeated(ids)]


def repeated_trade_ids(activity: AccountActivity) -> frozenset[str]:
    """The trades among ``repeated_identities``."""
    return frozenset(_repeated(t.trade_id for t in activity.trades))


def _same_terms(trade: VenueTrade, fill: Fill) -> bool:
    """One definition of "same execution" for every path (``Fill.terms``)."""
    return trade.client_order_id is not None and fill_from_trade(trade).terms() == fill.terms()


class DispositionResolver:
    def __init__(self, exchange: ExchangeClient, reservation: ReservationFn, clock: Callable[[], datetime]):
        self.exchange = exchange
        self.reservation = reservation
        self.clock = clock

    async def evaluate(self, order: ManagedOrder, dispatch: Mapping[str, Any] | None, view: LedgerView) -> Verdict:
        reasons: list[str] = []
        cid = order.client_order_id
        if (
            order.status not in (OrderStatus.PENDING, OrderStatus.UNKNOWN)
            or order.filled_quantity != 0
            or order.exchange_order_id is not None
            or cid in view.acknowledged
        ):
            return Verdict(False, ("only never-acknowledged orders with nothing booked can be voided",))
        caps = self.exchange.capabilities()
        if not caps.activity_audit:
            return Verdict(False, (f"venue {caps.venue} provides no audited account history",))
        if not caps.order_history_audit:
            return Verdict(False, (f"venue {caps.venue} provides no complete order history (its terminal record of the order cannot be ruled out)",))
        if not caps.finality_evidence:
            return Verdict(False, (f"venue {caps.venue} finality rule is declared but not independently verified (K25-04)",))
        if dispatch is None or dispatch.get("expires_at") is None:
            return Verdict(False, ("no journaled request deadline for this order (finality cannot be established)",))
        now = self.clock()
        skew = timedelta(seconds=caps.max_clock_skew_seconds)
        final_at = dispatch["expires_at"] + skew + timedelta(seconds=caps.history_visibility_seconds)
        if now < final_at:
            return Verdict(False, (f"not final until {final_at.isoformat()}",), awaiting_finality=True)
        start = dispatch["ts"] - skew
        if caps.history_retention_seconds is not None and (now - start).total_seconds() > caps.history_retention_seconds:
            return Verdict(False, ("ambiguity window extends past the venue's history retention",))
        try:
            activity = await self.exchange.account_activity(start, now)
        except CapabilityUnavailable as exc:
            return Verdict(False, (f"account activity unavailable: {exc}",))
        except Exception as exc:  # transport failure is missing evidence, not proof
            return Verdict(False, (f"account activity request failed: {type(exc).__name__}: {exc}",))
        reasons.extend(self._coverage(activity, start, now, skew, self.clock()))
        # The venue's own record of the order, if it has one, is its
        # disposition (accepted then cancelled, rejected, expired, filled):
        # absence from the open list never makes it VOID (IA-EXT-12).
        records = [o for o in activity.order_history if o.client_order_id == cid]
        venue_record = records[0] if len(records) == 1 else None  # one of several is never selected (R256-01 class)
        if len(records) > 1:
            reasons.append(f"venue order history holds {len(records)} records for the order")
        if not activity.order_history_complete:
            reasons.append("venue order history incomplete")
        if venue_record is not None:
            reasons.append(f"venue order history records the order as {venue_record.status.value}")
        unbooked, trade_problems = self._trades(activity, cid, view)
        reasons.extend(trade_problems)
        reasons.extend(self._movements(activity, view))
        reasons.extend(self._open_orders(activity, cid, view))
        reasons.extend(self._balances(activity, view))
        if view.pending_fills:
            reasons.append(f"{view.pending_fills} venue fill(s) awaiting booking")
        evidence = {
            "window": [start.isoformat(), now.isoformat()],
            "deadline": dispatch["expires_at"].isoformat(),
            "dispatch_token": dispatch.get("token"),
            "pages": activity.pages,
            "trades": len(activity.trades),
            "movements": len(activity.movements),
            "open_orders": len(activity.open_orders),
            "order_history": len(activity.order_history),
            "digest": self._digest(activity),
            "venue": caps.venue,
        }
        if reasons:
            return Verdict(False, tuple(reasons), tuple(unbooked), evidence, venue_record=venue_record,
                           repeated_trades=repeated_trade_ids(activity))
        return Verdict(True, (), tuple(unbooked), evidence, authorization=VoidAuthorization.issue(cid, evidence, seal=_VOID_SEAL))

    # ------------------------------------------------------------- checks
    @staticmethod
    def _coverage(activity: AccountActivity, start: datetime, end: datetime, skew: timedelta, received: datetime | None = None) -> list[str]:
        """The evidence must be internally consistent, not merely flagged
        complete: every metadata field is cross-checked against the others."""
        problems = []
        if not activity.complete:
            problems.append(f"venue history incomplete: {activity.incomplete_reason or 'not all pages retrieved'}")
        elif activity.incomplete_reason:
            problems.append(f"venue history flagged complete but carries an incompleteness reason: {activity.incomplete_reason}")
        if activity.pages < 1:
            problems.append(f"venue history claims completeness from {activity.pages} retrieved pages")
        if activity.as_of < end - skew:
            problems.append(f"account snapshot is stale: taken {activity.as_of.isoformat()}, before the window end {end.isoformat()}")
        if activity.as_of > (received or end) + skew:
            problems.append(f"account snapshot is dated after it was received ({activity.as_of.isoformat()})")
        if activity.end > activity.as_of + skew:
            problems.append("history window ends after the snapshot was taken")
        if activity.history_start > activity.as_of:
            problems.append("venue history begins after the snapshot")
        outside = [t.trade_id for t in activity.trades if not (activity.start - skew <= t.timestamp <= activity.end + skew)]
        outside += [m.movement_id for m in activity.movements if not (activity.start - skew <= m.timestamp <= activity.end + skew)]
        if outside:
            problems.append(f"records outside the declared history window: {outside[:5]}")
        closed = [o.client_order_id for o in activity.open_orders if not o.status.is_open]
        if closed:
            problems.append(f"open-order list contains orders that are not open: {closed[:5]}")
        if activity.start > start or activity.end < end:
            problems.append("venue history does not cover the ambiguity window")
        if activity.history_start > start:
            problems.append("venue history begins after the ambiguity window starts")
        if not activity.open_orders_complete:
            problems.append("open-order list incomplete")
        repeated = repeated_identities(activity)
        if repeated:
            problems.append(f"venue history repeats identities: {repeated[:5]}")
        open_ids = [o.client_order_id for o in activity.open_orders]
        if len(open_ids) != len(set(open_ids)):
            problems.append(f"open-order list contains duplicate order ids: {sorted({i for i in open_ids if open_ids.count(i) > 1})[:5]}")
        venue_ids = [o.exchange_order_id for o in activity.open_orders if o.exchange_order_id]
        if len(venue_ids) != len(set(venue_ids)):
            problems.append("open-order list contains duplicate exchange order ids")
        hist_ids = [o.client_order_id for o in activity.order_history]
        if len(hist_ids) != len(set(hist_ids)):
            problems.append("order history contains duplicate order ids")
        stamped = [o for o in activity.order_history if o.updated_at is None or o.created_at is None]
        if stamped:
            problems.append(f"order history records without venue timestamps: {[o.client_order_id for o in stamped][:5]}")
        late = [o.client_order_id for o in activity.order_history if o.updated_at is not None and not (activity.start - skew <= o.updated_at <= activity.end + skew)]
        if late:
            problems.append(f"order history records outside the declared window: {late[:5]}")
        by_hist = {o.client_order_id: o for o in activity.order_history}
        for o in activity.open_orders:
            h = by_hist.get(o.client_order_id)
            if h is not None and (h.status is not o.status or h.filled_quantity != o.filled_quantity):
                problems.append(f"order history and open-order list disagree on {o.client_order_id}")
        return problems

    @staticmethod
    def _trades(activity: AccountActivity, cid: str, view: LedgerView) -> tuple[list[VenueTrade], list[str]]:
        unbooked: list[VenueTrade] = []
        problems: list[str] = []
        for trade in activity.trades:
            booked = view.fills.get(trade.trade_id)
            if trade.client_order_id == cid:
                problems.append(f"venue history shows execution {trade.trade_id} of this order")
                if booked is None:
                    unbooked.append(trade)
                continue
            if booked is not None:
                if not _same_terms(trade, booked):
                    problems.append(f"venue trade {trade.trade_id} differs from the booked fill")
                continue
            if trade.client_order_id and trade.client_order_id in view.orders:
                unbooked.append(trade)
                problems.append(f"venue trade {trade.trade_id} of {trade.client_order_id} not yet booked")
            else:
                problems.append(f"venue trade {trade.trade_id} not attributable to any ledger order")
        return unbooked, problems

    @staticmethod
    def _movements(activity: AccountActivity, view: LedgerView) -> list[str]:
        problems: list[str] = []
        trades = {t.trade_id: t for t in activity.trades}
        by_trade: dict[str, dict[str, Decimal]] = defaultdict(lambda: defaultdict(lambda: _ZERO))
        for m in activity.movements:
            if m.kind in ("trade", "fee"):
                if m.reference not in trades:
                    problems.append(f"movement {m.movement_id} references trade {m.reference} absent from history")
                    continue
                by_trade[m.reference][m.asset] += m.amount
            elif m.kind in ("deposit", "withdrawal"):
                deposit = view.deposit_references.get(m.reference)
                if deposit is None or deposit[0] != m.asset or deposit[1] != m.amount:
                    problems.append(f"{m.kind} {m.movement_id} not matched by a ledger deposit")
            elif m.kind == "adjustment" and m.reference == "migration-opening-balance":
                if view.opening_balances.get(m.asset) != m.amount:
                    problems.append(f"migration opening balance {m.amount} {m.asset} != ledger balance at migration {view.opening_balances.get(m.asset)}")
            else:
                problems.append(f"unattributed {m.kind} movement {m.movement_id} ({m.amount} {m.asset})")
        for trade_id, trade in trades.items():
            instrument = view.instruments.get(trade.symbol)
            if instrument is None:
                problems.append(f"trade {trade_id} for unknown symbol {trade.symbol}")
                continue
            expected = _legs(trade, *instrument)
            actual = {a: v for a, v in by_trade.get(trade_id, {}).items() if v != 0}
            if expected != actual:
                problems.append(f"balance movements of trade {trade_id} do not reconcile with its terms")
        return problems

    @staticmethod
    def _open_orders(activity: AccountActivity, cid: str, view: LedgerView) -> list[str]:
        problems = []
        for result in activity.open_orders:
            if result.client_order_id == cid:
                problems.append("order is working at the venue")
                continue
            known = view.orders.get(result.client_order_id)
            if known is None or not known.status.is_open:
                problems.append(f"venue holds open order {result.client_order_id} the ledger does not hold as working")
                continue
            problems += order_term_problems(result, known)
        return problems

    def _balances(self, activity: AccountActivity, view: LedgerView) -> list[str]:
        return balance_problems(activity, view, self.reservation)

    @staticmethod
    def _digest(activity: AccountActivity) -> str:
        payload = {
            "trades": sorted(([t.trade_id, t.client_order_id, str(t.quantity), str(t.price), str(t.fee), t.fee_asset] for t in activity.trades),
                             key=lambda row: [str(v) for v in row]),  # a trade may name no order
            "movements": sorted([m.movement_id, m.asset, str(m.amount), m.kind, m.reference] for m in activity.movements),
            "open": sorted(o.client_order_id for o in activity.open_orders),
            "orders": sorted([o.client_order_id, o.status.value, str(o.filled_quantity)] for o in activity.order_history),
            "balances": {a: [str(b.free), str(b.locked)] for a, b in sorted(activity.balances.items())},
            "as_of": activity.as_of.isoformat(),
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def order_history_problems(activity: AccountActivity, view: LedgerView, *, require: bool) -> list[str]:
    """Every order the venue holds a record of must have the same disposition
    in the ledger (IA-EXT-12): the venue's record is authoritative."""
    if not activity.order_history_complete:
        return ["venue order history incomplete"] if require else []
    problems = []
    recorded = {r.client_order_id for r in activity.order_history}
    # ledger -> venue: every order sent in the window that the ledger holds as
    # concluded (other than VOID, which asserts the opposite) must be on the
    # venue's record with that disposition (IA-EXT-11/12/13 class).
    for held in view.orders.values():
        if (
            held.client_order_id in view.sent
            and held.status.is_terminal
            and held.status is not OrderStatus.VOID
            and held.created_at >= activity.start
            and held.client_order_id not in recorded
        ):
            problems.append(f"ledger holds {held.client_order_id} as {held.status.value}, but the venue has no record of it")
    for record in activity.order_history:
        order = view.orders.get(record.client_order_id)
        if order is None:
            problems.append(f"venue order {record.client_order_id} ({record.status.value}) unknown to the ledger")
        elif order.status is OrderStatus.VOID:
            problems.append(f"ledger voided {order.client_order_id}, but the venue records it as {record.status.value}")
        elif record.status.is_terminal and order.status is not record.status:
            problems.append(f"venue records {order.client_order_id} as {record.status.value}, ledger as {order.status.value}")
        elif record.status.is_open and not order.status.is_open:
            problems.append(f"venue records {order.client_order_id} as working, ledger as {order.status.value}")
        elif record.filled_quantity is not None and record.filled_quantity != order.filled_quantity:
            problems.append(f"venue order {order.client_order_id} cumulative filled {record.filled_quantity} != ledger {order.filled_quantity}")
    return problems


def balance_problems(activity: AccountActivity, view: LedgerView, reservation: ReservationFn) -> list[str]:
    """Venue totals equal ledger totals exactly; venue locked equals the
    reservations of the ledger's working (acknowledged) orders exactly."""
    problems = []
    expected_locked: dict[str, Decimal] = defaultdict(lambda: _ZERO)
    for o in view.orders.values():
        if o.status.is_open and o.status not in (OrderStatus.PENDING, OrderStatus.UNKNOWN):
            asset, amount = reservation(o)
            expected_locked[asset] += amount
    for asset in set(activity.balances) | set(view.balances) | set(expected_locked):
        venue = activity.balances.get(asset)
        total = venue.total if venue else _ZERO
        locked = venue.locked if venue else _ZERO
        if total != view.balances.get(asset, _ZERO):
            problems.append(f"{asset}: venue total {total} != ledger total {view.balances.get(asset, _ZERO)}")
        if locked != expected_locked.get(asset, _ZERO):
            problems.append(f"{asset}: venue locked {locked} != working-order reservations {expected_locked.get(asset, _ZERO)}")
    return problems


def fill_from_trade(trade: VenueTrade) -> Fill:
    """The ledger books a venue trade under the venue's trade id."""
    if not trade.client_order_id:
        raise ValueError(f"venue trade {trade.trade_id} has no client order id")
    return Fill(
        fill_id=trade.trade_id,
        client_order_id=trade.client_order_id,
        symbol=trade.symbol,
        side=trade.side,
        quantity=trade.quantity,
        price=trade.price,
        fee=trade.fee,
        fee_asset=trade.fee_asset,
        liquidity=trade.liquidity,
        timestamp=trade.timestamp,
        cost=trade.cost,
    )


REQUIRED_ORDER_EVIDENCE = ("exchange_order_id", "side", "order_type", "quantity", "filled_quantity", "time_in_force")


def order_term_problems(result: LiveOrderResult, order: ManagedOrder, *, required: bool = True) -> list[str]:
    """Every term the venue holds for a working order must equal the
    ledger's (IA-EXT-13): identity, terms, cumulative execution, remaining
    quantity and status. With ``required`` (the consistency authority), a
    term the venue does not report is missing evidence, never a match."""
    cid = order.client_order_id
    problems: list[str] = []
    if required:
        missing = [n for n in REQUIRED_ORDER_EVIDENCE if getattr(result, n) is None]
        if order.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and result.limit_price is None:
            missing.append("limit_price")
        if order.order_type in (OrderType.STOP_LIMIT, OrderType.STOP_MARKET) and result.trigger_price is None:
            missing.append("trigger_price")
        if missing:
            problems.append(f"venue order {cid} lacks required evidence {missing}")
    pairs = (
        ("exchange order id", result.exchange_order_id, order.exchange_order_id),
        ("side", result.side, order.side.value),
        ("type", result.order_type, order.order_type.value),
        ("quantity", result.quantity, order.quantity),
        ("limit", result.limit_price, order.limit_price),
        ("trigger", result.trigger_price, order.trigger_price),
        ("time in force", result.time_in_force, order.time_in_force.value),
        ("cumulative filled", result.filled_quantity, order.filled_quantity),
        ("status", result.status.value, order.status.value),
    )
    problems += [f"venue order {cid} {name} {venue} != ledger {ledger}" for name, venue, ledger in pairs if venue is not None and venue != ledger]
    if result.quantity is not None and result.filled_quantity is not None and result.quantity - result.filled_quantity != order.remaining_quantity:
        problems.append(f"venue order {cid} remaining {result.quantity - result.filled_quantity} != ledger {order.remaining_quantity}")
    return problems


def attribute_history(
    activity: AccountActivity,
    view: LedgerView,
    reservation: ReservationFn,
    *,
    start: datetime,
    end: datetime,
    received: datetime,
    skew: timedelta = timedelta(0),
    require_order_history: bool = False,
) -> tuple[list[str], list[VenueTrade]]:
    """Whole-account consistency of venue evidence against the ledger, with
    the same rules the VOID decision uses (one implementation): coverage and
    internal consistency, trade attribution with identical terms, movement
    attribution, open orders known to the ledger, exact totals and locked
    reservations, nothing held. Returns (problems, unbooked trades).

    ``start``/``end`` are the window the caller *requested*: coverage and
    freshness are judged against it, never against the window the venue's
    answer declares for itself (a stale answer would vouch for itself)."""
    problems = DispositionResolver._coverage(activity, start, end, skew, received)
    unbooked, trade_problems = DispositionResolver._trades(activity, "", view)
    problems += trade_problems
    problems += DispositionResolver._movements(activity, view)
    problems += DispositionResolver._open_orders(activity, "", view)
    problems += order_history_problems(activity, view, require=require_order_history)
    problems += balance_problems(activity, view, reservation)
    if view.pending_fills:
        problems.append(f"{view.pending_fills} venue fill(s) awaiting booking")
    return problems, unbooked
