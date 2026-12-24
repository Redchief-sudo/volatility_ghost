from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Collection, Iterable
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.disposition import DispositionResolver, LedgerView, fill_from_trade, repeated_trade_ids
from execution.exchange.base import ExchangeClient, LiveOrderResult
from execution.fencing import DispatchAuthorization, OwnershipManager
from execution.intent import OrderIntent, Reservation
from execution.order_state import ClientOrderIdFactory, Fill, InvalidTransition, ManagedOrder
from persistence.ledger import DispatchRefused, Fenced, Ledger

logger = logging.getLogger(__name__)

FillListener = Callable[[ManagedOrder, Fill], None]
StatusListener = Callable[[ManagedOrder], None]
IntegrityListener = Callable[[str, dict[str, Any]], None]


def _fmt(value: Decimal) -> str:
    return format(value.normalize(), "f")


class OrderManager:
    """Single owner of order lifecycle, write-ahead persisted and fenced.

    1. Every venue request is authorized by the ``OwnershipManager`` and
       journaled (``Ledger.begin_dispatch``) under the current fencing token
       *before* it is sent, with the deadline the venue will enforce; the
       outcome is journaled after (``end_dispatch``). A crash at any point
       leaves a record that reconciliation resolves by client order ID. A
       stale owner can neither journal nor book anything (``Fenced``).
    2. Venue responses drive the state machine; illegal regressions are
       logged and ignored, never applied.
    3. Fills are applied once (unique fill_id), atomically with the order
       state, then fanned out to listeners (portfolio, position manager).
    4. Fail closed. A venue fill is a fact that cannot be rolled back (on a
       real exchange, or in the simulator that models one). If it cannot be
       booked - persistence error, unknown order, ID collision - it is held
       in ``pending_fills`` (never dropped), in-memory order state is rolled
       back to match the ledger, and integrity listeners are notified so the
       runtime halts trading until ``retry_pending_fills`` succeeds. Listener
       exceptions are isolated per listener and reported the same way.
    """

    def __init__(
        self,
        exchange: ExchangeClient,
        ledger: Ledger,
        *,
        id_factory: ClientOrderIdFactory | None = None,
        fence: OwnershipManager,
        clock: Callable[[], datetime] | None = None,
        fee_asset_resolver: Callable[[str, OrderSide], str] | None = None,
        resolver: DispositionResolver | None = None,
        ledger_view: Callable[[], LedgerView] | None = None,
    ):
        self.exchange = exchange
        self.ledger = ledger
        self.fence = fence
        exchange.bind_dispatch_authority(ledger, fence)  # adapter-side execution authority (Kraken: JournalAuthority)
        self.ids = id_factory or ClientOrderIdFactory()
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.fee_asset_resolver = fee_asset_resolver
        self.orders: dict[str, ManagedOrder] = {}
        self._fill_listeners: list[FillListener] = []
        self._status_listeners: list[StatusListener] = []
        self._integrity_listeners: list[IntegrityListener] = []
        self._unresolved_listeners: list[IntegrityListener] = []
        self.pending_fills: dict[str, Fill] = {}
        self.integrity_failures = 0
        self.unresolved: dict[str, tuple[str, ...]] = {}
        # Deliveries that contradict a recorded fill with the same id (kept as
        # evidence for the investigation; never booked).
        self.conflicting_fills: dict[str, list[dict[str, Any]]] = {}  # fill id -> durable evidence (ledger)
        # Venue evidence naming a different exchange order id for an order whose
        # identity is established (K252-EXT-03): durable, contained, never applied.
        self.identity_conflicts: dict[str, list[dict[str, Any]]] = {}
        # Ambiguous orders (VG-02): "not found" is never proof and neither is
        # balance equality alone. Only ``resolver`` (execution.disposition)
        # may close one as VOID, on complete attributable venue history past
        # the venue's finality rule. Without it orders stay UNKNOWN, contained.
        self.resolver = resolver
        self.ledger_view = ledger_view
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------ listeners
    def add_fill_listener(self, listener: FillListener) -> None:
        self._fill_listeners.append(listener)

    def add_status_listener(self, listener: StatusListener) -> None:
        self._status_listeners.append(listener)

    def add_integrity_listener(self, listener: IntegrityListener) -> None:
        self._integrity_listeners.append(listener)

    def add_unresolved_listener(self, listener: IntegrityListener) -> None:
        self._unresolved_listeners.append(listener)

    @property
    def is_consistent(self) -> bool:
        """True when every venue fill seen has been durably booked and no
        contradictory delivery is under investigation."""
        return not self.pending_fills and not self.conflicting_fills and not self.identity_conflicts

    def _integrity(self, kind: str, detail: dict[str, Any]) -> None:
        self.integrity_failures += 1
        logger.error("ledger_integrity_failure", extra={"kind": kind, **detail})
        for listener in self._integrity_listeners:
            try:
                listener(kind, detail)
            except Exception:
                logger.exception("integrity_listener_failed")

    def _contain_conflict(self, fill: Fill, previous: Fill | None, source: str) -> None:
        """Keep contradictory venue evidence durably and halt (IA-EXT-03)."""
        delivered = _fill_evidence(fill)
        seen = self.conflicting_fills.get(fill.fill_id, [])
        if any(_same_terms(e["delivered"], delivered) or (e.get("previous") and _same_terms(e["previous"], delivered)) for e in seen):
            # A copy already on record, redelivered (stream replay, history
            # poll): nothing new to record or alert; still never booked.
            logger.debug("contested_fill_redelivered", extra={"fill_id": fill.fill_id})
            return
        evidence = {"source": source, "delivered": delivered, "previous": _fill_evidence(previous) if previous else None,
                    "differences": previous.differences(fill) if previous else None}
        self.conflicting_fills.setdefault(fill.fill_id, []).append(evidence)
        try:
            self.ledger.record_fill_conflict(fill.fill_id, evidence)
        except Fenced:
            raise
        except Exception:
            logger.exception("fill_conflict_persist_failed", extra={"fill_id": fill.fill_id})
        self._integrity("fill_conflict", {"fill_id": fill.fill_id, "recorded": source, "differences": evidence["differences"]})

    def _contain_identity(self, order: ManagedOrder, result: LiveOrderResult) -> None:
        evidence = {"established": order.exchange_order_id, "contradicting": result.exchange_order_id, "status": result.status.value,
                    "reason": result.reason, "at": self.clock().isoformat()}
        seen = self.identity_conflicts.get(order.client_order_id, [])
        if any(e["contradicting"] == evidence["contradicting"] for e in seen):
            return  # the same contradiction again: already on record and contained
        self.identity_conflicts.setdefault(order.client_order_id, []).append(evidence)
        self.ledger.record_identity_conflict(order.client_order_id, evidence)
        self._integrity("exchange_order_identity_contradiction", {"client_order_id": order.client_order_id, **evidence})

    def record_identity_evidence(self, client_order_id: str, exchange_order_id: str, source: str) -> bool:
        """Compare an exchange id seen in other venue evidence (order history,
        trade record) with the order's established identity; a mismatch is
        contained exactly like a contradicting point lookup. Returns True if
        consistent (or nothing is established yet)."""
        order = self.orders.get(client_order_id)
        if order is None or not order.exchange_order_id or not exchange_order_id or order.exchange_order_id == exchange_order_id:
            return True
        self._contain_identity(order, LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, exchange_order_id=exchange_order_id, reason=source))
        return False

    def conclude_identity_conflict(self, client_order_id: str, activity: Any) -> str | None:
        """Close an identity conflict on the venue's *complete* record: the
        order history holds exactly one record for the order and it, and every
        trade of the order, name the identity established at acknowledgement.
        The contradiction is then shown to be a defective answer, not the
        order's identity. Returns why not otherwise (the conflict stays open:
        an identity is never replaced by code - that is an investigation)."""
        order = self.orders.get(client_order_id)
        if order is None or client_order_id not in self.identity_conflicts:
            return "no open identity conflict for this order"
        if not (activity.complete and activity.order_history_complete):
            return "the venue's order history is not complete"
        records = [o for o in activity.order_history if o.client_order_id == client_order_id]
        if len(records) != 1:
            return f"the venue's order history holds {len(records)} records for the order"
        ids = {records[0].exchange_order_id} | {t.exchange_order_id for t in activity.trades if t.client_order_id == client_order_id}
        if ids != {order.exchange_order_id}:
            return f"the venue's record names {sorted(i for i in ids if i)}, the established identity is {order.exchange_order_id}"
        self.ledger.conclude_identity_conflict(client_order_id, {
            "outcome": "established_identity_confirmed", "exchange_order_id": order.exchange_order_id,
            "evidence": "complete venue order history and trade record", "at": self.clock().isoformat()})
        self.identity_conflicts.pop(client_order_id, None)
        logger.warning("identity_conflict_concluded", extra={"client_order_id": client_order_id, "exchange_order_id": order.exchange_order_id})
        return None

    async def resolve_fill_conflict(self, venue_fill: Fill, evidence: dict[str, Any]) -> str | None:
        """Close a fill conflict with the venue's settled record of the trade
        (the caller has established that it is authoritative). Returns None
        once the ledger holds the fill on exactly these terms *and* the
        conclusion - written in one transaction (R255-03) - else why not, with
        the conflict still open in memory and in the ledger.

        A booked copy that differs is an incident: never settled by code."""
        fill_id = venue_fill.fill_id
        async with self._lock:
            if fill_id not in self.conflicting_fills:
                return "no open conflict for this fill"
            booked = self.ledger.get_fill(fill_id)
            if booked is not None and booked.terms() != venue_fill.terms():
                return f"the booked fill differs from the venue's settled record (ledger, venue): {booked.differences(venue_fill)}"
            order = self.orders.get(venue_fill.client_order_id)
            if order is None:
                return f"the venue's trade names an order this ledger does not know ({venue_fill.client_order_id})"
            if booked is None and fill_id in order.fill_ids:
                return "the fill is applied in memory but not booked"
            outcome = "venue record booked; delivered copies discarded" if booked is None else "booked copy confirmed by venue history"
            before = order.fill_state()
            try:
                if booked is None:
                    order.apply_fill(venue_fill)
                self.ledger.conclude_fill_conflict(venue_fill, {**evidence, "outcome": outcome}, order=order)
            except InvalidTransition as exc:
                order.restore_fill_state(before)
                return f"the venue's trade does not fit the order: {exc}"
            except Fenced:
                order.restore_fill_state(before)
                raise
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                # Written or rolled back? Only the ledger can say (a ledger listener fails after the commit).
                if self.ledger.get_fill(fill_id) is None or fill_id in self.ledger.fill_conflicts():
                    order.restore_fill_state(before)
                    self._integrity("fill_conflict_conclusion_failed", {"fill_id": fill_id, "error": error})
                    return f"the conclusion could not be written ({error})"
                logger.exception("fill_conflict_post_commit_failure", extra={"fill_id": fill_id})
                self._integrity("fill_conflict_post_commit_failure", {"fill_id": fill_id, "error": error})
            self.conflicting_fills.pop(fill_id, None)
            self.pending_fills.pop(fill_id, None)
        logger.warning("fill_conflict_concluded", extra={"fill_id": fill_id, "booked_now": booked is None})
        if booked is None:
            self._notify_fill(order, venue_fill)
        return None

    async def retry_pending_fills(self) -> int:
        """Re-attempt booking of held fills (oldest first). Returns how many
        succeeded. A held fill whose id is contested stays held, unbooked."""
        booked = 0
        for fill_id, fill in sorted(self.pending_fills.items(), key=lambda kv: kv[1].timestamp):
            if fill_id in self.conflicting_fills:
                continue
            del self.pending_fills[fill_id]
            if await self.on_fill(fill):
                booked += 1
            elif fill_id not in self.pending_fills and self.ledger.has_fill(fill_id) and self.ledger.get_fill(fill_id).terms() == fill.terms():  # type: ignore[union-attr]
                booked += 1  # was booked (identically) by an earlier attempt
        if booked:
            logger.info("pending_fills_booked", extra={"count": booked, "remaining": len(self.pending_fills)})
        return booked

    # -------------------------------------------------------------- restore
    def restore(self) -> list[ManagedOrder]:
        """Load all orders (and recorded fill conflicts) from the ledger;
        returns the orders still open."""
        for order in self.ledger.load_orders():
            self.orders[order.client_order_id] = order
        self.exchange.register_client_orders(self.orders)  # venue records of these orders are attributable after restart
        self.conflicting_fills = {fid: list(evidence) for fid, evidence in self.ledger.fill_conflicts().items()}
        self.identity_conflicts = {cid: list(evidence) for cid, evidence in self.ledger.identity_conflicts().items()}
        return [o for o in self.orders.values() if o.status.is_open]

    def open_orders(self, symbol: str | None = None) -> list[ManagedOrder]:
        return [o for o in self.orders.values() if o.status.is_open and (symbol is None or o.symbol == symbol)]

    # ----------------------------------------------------------- submission
    async def submit(
        self,
        *,
        symbol: str,
        side: OrderSide,
        quantity: Decimal,
        order_type: OrderType,
        intent: str,
        limit_price: Decimal | None = None,
        trigger_price: Decimal | None = None,
        time_in_force: TimeInForce = TimeInForce.GTC,
        strategy: str | None = None,
        stop_loss: Decimal | None = None,
        take_profit: Decimal | None = None,
        reservation: Reservation | None = None,
    ) -> ManagedOrder:
        """``reservation``: the risk budget this order was admitted against.
        It is journaled with the canonical order intent; a venue adapter that
        enforces the execution-authority boundary (Kraken) sends nothing
        without one that covers the order's worst-case notional."""
        order = ManagedOrder(
            client_order_id=self.ids.new(),
            symbol=symbol,
            side=side,
            order_type=order_type,
            quantity=quantity,
            intent=intent,
            limit_price=limit_price,
            trigger_price=trigger_price,
            time_in_force=time_in_force,
            strategy=strategy,
            stop_loss=stop_loss,
            take_profit=take_profit,
            created_at=self.clock(),
            updated_at=self.clock(),
        )
        auth = self.fence.authorize()  # Fenced propagates: this process must stop dispatching
        order_intent = OrderIntent.build(
            venue=self.exchange.capabilities().venue,
            account=self.exchange.account_id(),
            symbol=symbol,
            side=side.value,
            order_type=order_type.value,
            quantity=quantity,
            limit_price=limit_price,
            trigger_price=trigger_price,
            time_in_force=time_in_force.value,
            client_order_id=order.client_order_id,
            expires_at=auth.expires_at,
        )
        if reservation is not None:
            uncovered = reservation.covers(order_intent)
            if uncovered:
                # Refused before anything is journaled or sent: the caller admitted
                # this order against a budget that does not cover it.
                raise ValueError(f"order not covered by its reservation: {uncovered}")
        detail: dict[str, Any] = {
            "intent": intent,
            "order_intent": order_intent.canonical(),
            "intent_digest": order_intent.digest(),
            "reservation": reservation.canonical() if reservation is not None else None,
            # Rev.2.5.2: this dispatch can only be signed after a ledger send authorisation;
            # recovery may rely on its absence only for dispatches carrying this marker.
            "send_authorization": "ledger" if self.exchange.journals_send_authorization() else None,
        }
        async with self._lock:
            dispatch_id = self.ledger.begin_dispatch("submit", order, token=auth.token, expires_at=auth.expires_at, detail=detail)
            self.orders[order.client_order_id] = order
            self.exchange.register_client_orders([order.client_order_id])
        logger.info(
            "order_submit",
            extra={
                "client_order_id": order.client_order_id,
                "symbol": symbol,
                "side": side.value,
                "type": order_type.value,
                "qty": str(quantity),
                "limit": str(limit_price) if limit_price is not None else None,
                "trigger": str(trigger_price) if trigger_price is not None else None,
                "tif": time_in_force.value,
                "intent": intent,
                "token": auth.token,
                "expires_at": auth.expires_at.isoformat(),
            },
        )
        try:
            self._check_send_window(auth)
            self.ledger.assert_owner()  # token and lease, re-checked at the send boundary
            if order_type is OrderType.MARKET:
                result = await self.exchange.place_market_order(symbol, side.value, _fmt(quantity), order.client_order_id, expires_at=auth.expires_at)
            elif order_type in (OrderType.STOP_LIMIT, OrderType.STOP_MARKET):
                assert trigger_price is not None
                result = await self.exchange.place_stop_order(
                    symbol,
                    side.value,
                    _fmt(quantity),
                    _fmt(trigger_price),
                    order.client_order_id,
                    _fmt(limit_price) if limit_price is not None else None,
                    expires_at=auth.expires_at,
                )
            else:
                assert limit_price is not None
                result = await self.exchange.place_limit_order(
                    symbol, side.value, _fmt(quantity), _fmt(limit_price), order.client_order_id, time_in_force.value, expires_at=auth.expires_at
                )
        except (Fenced, DispatchRefused) as exc:
            # Authorization lapsed or ownership was lost before the request left: it was never sent.
            logger.error("order_submit_fenced", extra={"client_order_id": order.client_order_id, "error": str(exc)})
            self._end_unsent(dispatch_id, order.client_order_id, "submit", exc)
            raise
        except Exception as exc:  # transport bug in a client: state is unknown, never assume rejected
            logger.exception("order_submit_exception", extra={"client_order_id": order.client_order_id})
            result = LiveOrderResult(OrderStatus.UNKNOWN, order.client_order_id, reason=f"submit raised: {exc}")
        self.ledger.end_dispatch(dispatch_id, order.client_order_id, "submit", {**result.to_dict(), "sent": not result.not_sent})
        await self.apply_venue_state(result, direct_answer=True)
        return order

    def _end_unsent(self, dispatch_id: str, client_order_id: str, action: str, exc: Exception) -> None:
        """Conclude a request that was never sent. If ownership is already
        lost the journal cannot be written; the next owner concludes it."""
        try:
            self.ledger.end_dispatch(dispatch_id, client_order_id, action, {"sent": False, "reason": str(exc)})
        except Fenced:
            logger.error("unsent_dispatch_left_for_next_owner", extra={"dispatch_id": dispatch_id})

    def _check_send_window(self, auth: DispatchAuthorization) -> None:
        """Refuse to send a request whose authorization is older than its
        deadline budget (the process stalled after authorizing)."""
        if time.monotonic() - auth.issued_monotonic > self.fence.settings.request_deadline_seconds:
            raise DispatchRefused("authorization expired before the request was sent")

    async def cancel(self, client_order_id: str) -> ManagedOrder | None:
        order = self.orders.get(client_order_id)
        if order is None or not order.status.is_open:
            return order
        auth = self.fence.authorize()
        dispatch_id = self.ledger.begin_dispatch(
            "cancel", order, token=auth.token, expires_at=None,
            detail={"venue": self.exchange.capabilities().venue, "account": self.exchange.account_id()},
        )
        try:
            self._check_send_window(auth)
            self.ledger.assert_owner()
            result = await self.exchange.cancel_order(order.symbol, client_order_id)
        except (Fenced, DispatchRefused) as exc:
            self._end_unsent(dispatch_id, client_order_id, "cancel", exc)
            raise
        except Exception as exc:
            logger.exception("order_cancel_exception", extra={"client_order_id": client_order_id})
            result = LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"cancel raised: {exc}")
        self.ledger.end_dispatch(dispatch_id, client_order_id, "cancel", {**result.to_dict(), "sent": not result.not_sent})
        if result.status is OrderStatus.UNKNOWN and result.reason != "order_not_found":
            return order  # outcome unknown: the order stays as it was; reconciliation resolves it
        await self.apply_venue_state(result)
        return order

    async def cancel_all(self, symbol: str | None = None) -> None:
        for order in list(self.open_orders(symbol)):
            try:
                await self.cancel(order.client_order_id)
            except Fenced:
                raise
            except Exception:
                logger.exception("cancel_failed", extra={"client_order_id": order.client_order_id})

    # ---------------------------------------------------------- venue input
    async def on_fill(self, fill: Fill) -> bool:
        """Book a discrete venue fill (simulator or private user stream).

        Returns True if booked now, False if it was a benign duplicate or was
        held for retry (in which case an integrity failure was raised).
        """
        async with self._lock:
            # A fill id seen before is the same execution only if its economic
            # terms are identical. Anything else is contradictory venue
            # evidence: never discarded, never booked over - contained.
            recorded = self.ledger.get_fill(fill.fill_id)
            held = self.pending_fills.get(fill.fill_id)
            previous = recorded or held
            if fill.fill_id in self.conflicting_fills and recorded is None:
                # Contested id under investigation: no copy is ever booked
                # (not the held one on retry, not a redelivery after restart).
                self._contain_conflict(fill, previous, "contested")
                return False
            if previous is not None:
                if previous.terms() == fill.terms():
                    return False  # exact redelivery (stream, REST poll or history): idempotent
                self._contain_conflict(fill, previous, "ledger" if recorded else "held")
                return False
            order = self.orders.get(fill.client_order_id)
            if order is None:
                self.pending_fills[fill.fill_id] = fill
                self._integrity("fill_for_unknown_order", {"fill_id": fill.fill_id, "client_order_id": fill.client_order_id})
                return False
            if fill.fill_id in order.fill_ids:
                # Applied in memory but neither booked nor held: state corruption.
                self._integrity("fill_applied_but_unrecorded", {"fill_id": fill.fill_id, "client_order_id": fill.client_order_id})
                return False
            before = order.fill_state()
            try:
                order.apply_fill(fill)
            except InvalidTransition as exc:
                self.pending_fills[fill.fill_id] = fill
                self._integrity("fill_inconsistent_with_order", {"fill_id": fill.fill_id, "error": str(exc)})
                return False
            try:
                booked = self.ledger.record_fill(order, fill)
                error = None if booked else "ledger reported duplicate"
            except Fenced:
                # Not our ledger any more: the new owner books this fill from
                # venue history. Restore the order and stop.
                order.restore_fill_state(before)
                raise
            except Exception as exc:
                booked, error = False, f"{type(exc).__name__}: {exc}"
            if not booked:
                order.restore_fill_state(before)
                self.pending_fills[fill.fill_id] = fill
                self._integrity("fill_persist_failed", {"fill_id": fill.fill_id, "client_order_id": order.client_order_id, "error": error})
                return False
            self.pending_fills.pop(fill.fill_id, None)
        self._notify_fill(order, fill)
        return True

    def _notify_fill(self, order: ManagedOrder, fill: Fill) -> None:
        """Announce a fill that is now booked."""
        logger.info(
            "order_fill",
            extra={
                "client_order_id": order.client_order_id,
                "fill_id": fill.fill_id,
                "symbol": fill.symbol,
                "side": fill.side.value,
                "qty": str(fill.quantity),
                "price": str(fill.price),
                "fee": str(fill.fee),
                "fee_asset": fill.fee_asset,
                "liquidity": fill.liquidity,
                "status": order.status.value,
            },
        )
        for listener in self._fill_listeners:
            try:
                listener(order, fill)
            except Exception as exc:
                logger.exception("fill_listener_failed", extra={"fill_id": fill.fill_id})
                self._integrity("fill_listener_failed", {"fill_id": fill.fill_id, "listener": getattr(listener, "__qualname__", repr(listener)), "error": str(exc)})
        self._notify_status(order)

    async def _venue_record(self, order: ManagedOrder) -> tuple[LiveOrderResult | None, str | None]:
        """The venue's own order-history record of ``order`` (complete
        history only). Returns (record, problem)."""
        caps = self.exchange.capabilities()
        if not caps.order_history_audit:
            return None, f"venue {caps.venue} provides no order history"
        skew = timedelta(seconds=caps.max_clock_skew_seconds)
        try:
            activity = await self.exchange.account_activity(order.created_at - skew, self.clock())
        except Exception as exc:
            return None, f"venue order history unavailable: {type(exc).__name__}: {exc}"
        if not activity.order_history_complete:
            return None, "venue order history incomplete"
        records = [o for o in activity.order_history if o.client_order_id == order.client_order_id]
        if len(records) > 1:  # which of them is the disposition? never selected (R256-01 class)
            return None, f"venue order history holds {len(records)} records for the order"
        return (records[0] if records else None), None

    async def apply_venue_state(self, result: LiveOrderResult, *, direct_answer: bool = False) -> None:
        """Merge a venue order snapshot into local state.

        Fills are never derived from a snapshot. If the venue reports more
        filled quantity than discrete fills have delivered, the missing
        executions are booked from the venue's trade history (under the
        venue's trade ids) or, failing that, the runtime halts.
        """
        if result.status is OrderStatus.VOID:
            # VOID is an internal disposition (the resolver's), never a venue
            # status: a venue answer claiming it is a protocol violation.
            self._integrity("venue_reported_internal_status", {"client_order_id": result.client_order_id, "status": result.status.value})
            return
        order = self.orders.get(result.client_order_id)
        if order is None:
            logger.error("venue_state_for_unknown_order", extra={"client_order_id": result.client_order_id})
            return
        if result.exchange_order_id and order.exchange_order_id and result.exchange_order_id != order.exchange_order_id:
            # An established exchange identity is immutable (K252-EXT-03). Contradicting
            # evidence is recorded durably, halts (integrity) and is not applied at all -
            # neither its status nor its fills say anything trustworthy about this order.
            self._contain_identity(order, result)
            return
        if (
            not direct_answer
            and order.status in (OrderStatus.PENDING, OrderStatus.UNKNOWN)
            and result.status.is_terminal
            and self.exchange.capabilities().order_history_audit
        ):
            # The first evidence that a never-acknowledged order exists, and
            # how it ended, must be the venue's own record (IA-EXT-11 class):
            # a point lookup or push alone cannot close it, under any status.
            record, problem = await self._venue_record(order)
            if record is None or record.status is not result.status:
                self._integrity(
                    "venue_disposition_without_record",
                    {"client_order_id": order.client_order_id, "reported": result.status.value,
                     "venue_record": record.status.value if record else None, "problem": problem},
                )
                return
        venue_filled = result.filled_quantity or Decimal("0")
        held = sum((f.quantity for f in self.pending_fills.values() if f.client_order_id == order.client_order_id), Decimal("0"))
        if held:
            # Discrete fills for this order are awaiting booking; synthesizing
            # a cumulative delta now would double-count them on retry.
            logger.warning("delta_fill_deferred_pending_fills", extra={"client_order_id": order.client_order_id, "held_qty": str(held)})
        elif venue_filled > order.filled_quantity and self.exchange.capabilities().activity_audit:
            # The venue has trade-level history: book its discrete trades
            # under their venue ids. A synthesized cumulative fill would carry
            # an id the venue never issued and be booked twice once the real
            # trades are recovered from history.
            await self.book_from_venue_history(order)
            if venue_filled > order.filled_quantity:
                # The venue reports executions its history does not show:
                # fail closed (integrity halt) until history and state agree.
                self._integrity("venue_execution_missing_from_history", {"client_order_id": order.client_order_id, "venue_filled": str(venue_filled), "booked": str(order.filled_quantity)})
        elif venue_filled > order.filled_quantity:
            # Executions are booked only from trade-level venue evidence under
            # the venue's own trade ids. An order snapshot's cumulative filled
            # quantity is not such evidence (no trade id, no per-execution
            # price or fee), so nothing is ever synthesized from it: a venue
            # that cannot supply trade history halts instead (IA-EXT-06).
            self._integrity(
                "venue_execution_without_trade_evidence",
                {"client_order_id": order.client_order_id, "venue_filled": str(venue_filled), "booked": str(order.filled_quantity)},
            )
        async with self._lock:
            changed = False
            if result.exchange_order_id and order.exchange_order_id is None:
                order.exchange_order_id = result.exchange_order_id  # first acknowledgement establishes the identity
                changed = True
            elif result.exchange_order_id and order.exchange_order_id != result.exchange_order_id:  # set concurrently
                self._contain_identity(order, result)
                return
            target = result.status
            if target is OrderStatus.UNKNOWN and order.status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED):
                # An ambiguous answer (timeout, not found) says nothing about an
                # acknowledged order: never regress it (it would look
                # never-acknowledged to the disposition resolver).
                logger.warning("ambiguous_answer_for_acknowledged_order", extra={"client_order_id": order.client_order_id, "reason": result.reason})
                target = order.status
            if target in {OrderStatus.FILLED} and order.filled_quantity < order.quantity:
                # Venue says filled but fills not yet delivered: wait for them.
                target = OrderStatus.PARTIALLY_FILLED if order.filled_quantity > 0 else OrderStatus.ACCEPTED
            if target is OrderStatus.PARTIALLY_FILLED and order.status is OrderStatus.PARTIALLY_FILLED:
                target = order.status
            if target is not order.status:
                try:
                    changed |= order.transition(target, reason=result.reason, at=self.clock())
                except InvalidTransition as exc:
                    logger.warning("venue_state_regression_ignored", extra={"client_order_id": order.client_order_id, "error": str(exc)})
            if changed:
                self.ledger.upsert_order(order, {"event": "venue_state", **result.to_dict()})
        if changed:
            logger.info(
                "order_state",
                extra={"client_order_id": order.client_order_id, "status": order.status.value, "reason": order.reason},
            )
            self._notify_status(order)

    async def book_venue_fills(self, fills: Iterable[Fill], repeated: Collection[str]) -> int:
        """Offer fills read from the venue's history to the ledger: the one
        way from history to booking. Returns how many were booked now.

        ``repeated``: the trade ids that history holds more than once, judged
        on the *whole* record (``repeated_trade_ids``), not on ``fills``: a
        copy may name another order. If neither booked nor held, such a trade
        is not booked from any of its copies: each is contained as a fill
        conflict, durably, and the conflict is concluded on the venue's
        record once that holds the trade exactly once (R256-02). A booked or
        held fill is compared with every copy, as with any redelivery."""
        booked = 0
        for fill in fills:
            if fill.fill_id in repeated:
                async with self._lock:
                    if self.ledger.get_fill(fill.fill_id) is None and fill.fill_id not in self.pending_fills:
                        self._contain_conflict(fill, None, "repeated in venue history")
                        continue
            if await self.on_fill(fill):
                booked += 1
        return booked

    async def book_from_venue_history(self, order: ManagedOrder) -> int:
        """Book this order's venue trades that the ledger has not booked."""
        caps = self.exchange.capabilities()
        start = order.created_at - timedelta(seconds=caps.max_clock_skew_seconds)
        try:
            activity = await self.exchange.account_activity(start, self.clock())
        except Exception:
            logger.exception("venue_history_unavailable", extra={"client_order_id": order.client_order_id})
            return 0
        booked = await self.book_venue_fills(
            (fill_from_trade(t) for t in activity.trades if t.client_order_id == order.client_order_id), repeated_trade_ids(activity))
        if booked:
            logger.warning("fills_booked_from_venue_history", extra={"client_order_id": order.client_order_id, "count": booked})
        return booked

    async def reconcile_open_orders(self) -> None:
        """Query the venue for every open order (startup and periodic).

        A venue response that returns the order is applied. "Not found" is
        never concluded from: an acknowledged order that vanished is flagged
        for an operator; a never-acknowledged one goes to the disposition
        resolver, the only path to VOID. Venue trades the resolver finds for
        known orders but not yet booked (delayed fills) are booked here.
        """
        for order in list(self.open_orders()):
            cid = order.client_order_id
            try:
                result = await self.exchange.get_order(order.symbol, cid)
            except Exception:
                logger.exception("reconcile_query_failed", extra={"client_order_id": cid})
                continue
            if result.reason != "order_not_found":
                await self.apply_venue_state(result)
                if order.status in (OrderStatus.PENDING, OrderStatus.UNKNOWN) and self._past_deadline(order):
                    self._flag_unresolved(order, (f"venue cannot report the order's state ({result.reason or result.status.value})",))
                else:
                    self.unresolved.pop(cid, None)
                continue
            if order.status not in (OrderStatus.UNKNOWN, OrderStatus.PENDING) or order.filled_quantity > 0:
                record, problem = await self._venue_record(order)
                if record is not None and record.status.is_terminal:
                    logger.warning("disposition_from_venue_order_history", extra={"client_order_id": cid, "status": record.status.value})
                    await self.apply_venue_state(record, direct_answer=True)  # the venue's own history record
                    if not order.status.is_open:
                        self.unresolved.pop(cid, None)
                        continue
                self._flag_unresolved(order, ("acknowledged order no longer visible at venue" + (f" ({problem})" if problem else ""),))
                continue
            if self.resolver is None or self.ledger_view is None:
                self._flag_unresolved(order, ("no disposition resolver configured",))
                continue
            verdict = await self.resolver.evaluate(order, self.ledger.last_dispatch(cid), self.ledger_view())
            delayed = [t for t in verdict.unbooked_trades if t.client_order_id in self.orders]
            if delayed:
                logger.warning("delayed_fills_in_venue_history", extra={"trade_ids": [t.trade_id for t in delayed], "client_order_id": cid})
                await self.book_venue_fills((fill_from_trade(t) for t in delayed), verdict.repeated_trades)
            if verdict.venue_record is not None:
                # The venue's own historical record is the disposition.
                logger.warning("disposition_from_venue_order_history", extra={"client_order_id": cid, "status": verdict.venue_record.status.value})
                await self.apply_venue_state(verdict.venue_record, direct_answer=True)
                if not order.status.is_open:
                    self.unresolved.pop(cid, None)
                    continue
            if verdict.void:
                async with self._lock:
                    order.transition(
                        OrderStatus.VOID,
                        reason="no venue record; complete attributable venue history past the venue finality rule proves no effect",
                        at=self.clock(),
                        authorization=verdict.authorization,
                    )
                    self.ledger.upsert_order(order, {"event": "voided", "evidence": verdict.evidence})
                self.unresolved.pop(cid, None)
                logger.warning("order_voided", extra={"client_order_id": cid, "intent": order.intent, "evidence": verdict.evidence})
                self._notify_status(order)
            elif not verdict.awaiting_finality:
                self._flag_unresolved(order, verdict.reasons)

    def _past_deadline(self, order: ManagedOrder) -> bool:
        dispatch = self.ledger.last_dispatch(order.client_order_id)
        if dispatch is None or dispatch["expires_at"] is None:
            return True
        skew = timedelta(seconds=self.exchange.capabilities().max_clock_skew_seconds)
        return self.clock() >= dispatch["expires_at"] + skew

    def _flag_unresolved(self, order: ManagedOrder, reasons: tuple[str, ...]) -> None:
        if order.client_order_id not in self.unresolved:
            self._integrity_soft(
                "order_disposition_unresolved",
                {"client_order_id": order.client_order_id, "status": order.status.value, "why": "; ".join(reasons)},
            )
        self.unresolved[order.client_order_id] = reasons

    def _integrity_soft(self, kind: str, detail: dict[str, Any]) -> None:
        """Unresolved disposition: escalate (alert) without halting - the
        order's possible effects are already contained (entries on the
        symbol are blocked by the open order; spot balances bound exits)."""
        logger.error("order_disposition_unresolved", extra=detail)
        for listener in self._unresolved_listeners:
            try:
                listener(kind, detail)
            except Exception:
                logger.exception("unresolved_listener_failed")

    async def record_operator_attestation(self, client_order_id: str, *, operator: str, evidence: str) -> ManagedOrder:
        """Record, in the audited ledger, out-of-band evidence an operator
        supplies about an unresolved order (venue UI record, support ticket).

        This never changes the order's status (IA-EXT-01): every disposition
        goes through the same authoritative evidence path (venue answer,
        venue trade history, or the DispositionResolver). An attestation is
        context for the investigation, not financial proof, so an order that
        automation cannot prove stays open and contained (entries on its
        symbol blocked) until the venue's evidence settles it."""
        order = self.orders.get(client_order_id)
        if order is None:
            raise KeyError(f"{client_order_id} is not a known order")
        if not operator.strip() or not evidence.strip():
            raise ValueError("operator identity and evidence are required")
        self.fence.authorize()  # only the current, reconciled owner may write
        async with self._lock:
            status = order.status
            self.ledger.upsert_order(order, {"event": "operator_attestation", "operator": operator, "evidence": evidence, "status_unchanged": status.value})
        logger.warning("operator_attestation_recorded", extra={"client_order_id": client_order_id, "status": status.value, "operator": operator})
        return order

    async def conclude_never_sent(self, client_order_id: str, *, during_takeover: bool = False) -> str | None:
        """Conclude a submit that provably never left this host; return why not
        otherwise. Proof (all required): this process is the current owner; the
        order's open submit dispatch was journaled for an adapter that signs only
        after a ledger send authorisation (``send_authorization: ledger``); no
        authorisation row exists for it (a stale owner can no longer write one:
        the ledger checks the fencing token); and its request deadline plus clock
        skew has passed. The order becomes REJECTED (never sent) and the dispatch
        is concluded ``sent=False`` - exactly as a local refusal would have.
        ``during_takeover``: called by ``reconcile_dispatch_journal`` before the
        fence is ready to dispatch; ownership is still required."""
        if not during_takeover:
            self.fence.authorize()
        self.ledger.assert_owner()
        order = self.orders.get(client_order_id)
        if order is None:
            return "unknown order"
        record = self.ledger.last_dispatch(client_order_id, "submit")
        if record is None or not any(d["dispatch_id"] == record["dispatch_id"] for d in self.ledger.open_dispatches()):
            return "no open submit dispatch"
        if (record.get("detail") or {}).get("send_authorization") != "ledger":
            return "journaled without ledger send authorisation (legacy or non-enforcing adapter): absence proves nothing"
        if self.ledger.dispatch_send_authorized(client_order_id, "submit"):
            return "a send was authorised"
        deadline = record.get("expires_at")
        skew = timedelta(seconds=self.exchange.capabilities().max_clock_skew_seconds)
        if deadline is None or self.clock() <= deadline + skew:
            return "request deadline not yet passed"
        reason = "never sent: no send authorisation was journaled before the dispatch lapsed"
        self.ledger.end_dispatch(record["dispatch_id"], client_order_id, "submit", {"sent": False, "concluded_by": "never_sent_proof", "reason": reason})
        await self.apply_venue_state(LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=reason, not_sent=True), direct_answer=True)
        return None

    async def reconcile_dispatch_journal(self) -> dict[str, Any]:
        """After a takeover: conclude journaled requests of an earlier owner,
        each on *fresh* venue evidence for its order (K252-EXT-07) - never on
        the local order status alone.

        * a submit that never received a ledger send authorisation is
          concluded as never sent once its deadline has passed
          (``conclude_never_sent``);
        * an order the DispositionResolver closed as VOID (its finality proof)
          is concluded on that evidence;
        * otherwise the venue is asked now; the dispatch is concluded only if
          the answer is authoritative (the venue knows the order: any status
          but UNKNOWN) and is consistent with the ledger (no identity
          contradiction). The answer is applied and recorded with the
          conclusion.

        Anything else stays open and the order contained."""
        concluded, still_open = [], []
        for dispatch in self.ledger.open_dispatches():
            if dispatch["token"] == self.fence.token:
                continue
            cid = dispatch["client_order_id"]
            order = self.orders.get(cid)
            if order is None:
                raise RuntimeError(f"dispatch {dispatch['dispatch_id']} journaled for unknown order {cid}")
            if dispatch["action"] == "submit" and self.exchange.journals_send_authorization() and not self.ledger.dispatch_send_authorized(cid, "submit"):
                why_not = await self.conclude_never_sent(cid, during_takeover=True)
                if why_not is None:
                    concluded.append(dispatch["dispatch_id"])
                    continue
                if "absence proves nothing" not in why_not:
                    still_open.append(dispatch["dispatch_id"])  # deadline ahead: the proof may hold later
                    continue
                # legacy dispatch: absence proves nothing - ask the venue like any other (review D-2)
            if order.status is OrderStatus.VOID:
                # VOID is only ever set by the DispositionResolver, on complete attributable venue
                # history past the venue's finality rule: authoritative evidence the order never existed.
                self.ledger.end_dispatch(dispatch["dispatch_id"], cid, dispatch["action"],
                                         {"concluded_by": "takeover_reconciliation", "previous_token": dispatch["token"],
                                          "evidence": "disposition_resolver_void", "order_status": order.status.value})
                concluded.append(dispatch["dispatch_id"])
                continue
            try:
                answer = await self.exchange.get_order(order.symbol, cid)
            except Exception as exc:  # no fresh evidence: stay open
                logger.warning("takeover_dispatch_lookup_failed", extra={"client_order_id": cid, "error": str(exc)})
                still_open.append(dispatch["dispatch_id"])
                continue
            if answer.status is OrderStatus.UNKNOWN:
                still_open.append(dispatch["dispatch_id"])
                continue
            await self.apply_venue_state(answer)
            if cid in self.identity_conflicts or order.exchange_order_id is None or answer.exchange_order_id != order.exchange_order_id:
                # contradictory, or the answer does not name the identity: no proof, stay open
                still_open.append(dispatch["dispatch_id"])  # contradictory evidence: contained, not concluded
                continue
            self.ledger.end_dispatch(
                dispatch["dispatch_id"],
                cid,
                dispatch["action"],
                {"concluded_by": "takeover_reconciliation", "previous_token": dispatch["token"], "evidence": "fresh_venue_lookup",
                 "venue_status": answer.status.value, "exchange_order_id": answer.exchange_order_id,
                 "venue_filled": str(answer.filled_quantity) if answer.filled_quantity is not None else None, "order_status": order.status.value},
            )
            concluded.append(dispatch["dispatch_id"])
        logger.info("dispatch_journal_reconciled", extra={"concluded": len(concluded), "still_open": still_open})
        return {"concluded": concluded, "still_open": still_open}

    def _notify_status(self, order: ManagedOrder) -> None:
        for listener in self._status_listeners:
            try:
                listener(order)
            except Exception:
                logger.exception("status_listener_failed", extra={"client_order_id": order.client_order_id})

    def snapshot(self) -> dict[str, Any]:
        counts: dict[str, int] = {}
        for order in self.orders.values():
            counts[order.status.value] = counts.get(order.status.value, 0) + 1
        return {"orders_by_status": counts, "open": len(self.open_orders())}


def _fill_evidence(fill: Fill) -> dict[str, Any]:
    return {
        "fill_id": fill.fill_id, "client_order_id": fill.client_order_id, "symbol": fill.symbol, "side": fill.side.value,
        "quantity": str(fill.quantity), "price": str(fill.price), "fee": str(fill.fee), "fee_asset": fill.fee_asset,
        "liquidity": fill.liquidity, "timestamp": fill.timestamp.isoformat(),
    }


def _same_terms(a: dict[str, Any], b: dict[str, Any]) -> bool:
    keys = ("client_order_id", "symbol", "side", "fee_asset", "liquidity")
    nums = ("quantity", "price", "fee")
    return all(a.get(k) == b.get(k) for k in keys) and all(Decimal(str(a.get(k))) == Decimal(str(b.get(k))) for k in nums)
