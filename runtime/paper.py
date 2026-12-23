from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from core.paper_config import PaperConfig
from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, MarketEvent, TradeEvent
from data.feeds.live.service import MarketDataService
from data.indicators.volatility import average_true_range
from execution.intent import Reservation
from execution.disposition import DispositionResolver, LedgerView, attribute_history, fill_from_trade, repeated_trade_ids
from execution.disposition import _legs as trade_legs
from execution.exchange.base import LiveOrderResult
from execution.fencing import OwnershipManager, OwnershipSettings
from execution.order_manager import OrderManager, _fill_evidence
from execution.order_state import ClientOrderIdFactory, Fill, ManagedOrder
from execution.orders import ExchangeRules
from execution.paper_venue_store import PaperVenueStore
from execution.reservations import expected_reservation
from execution.simulator import SimulatedExchange, SimulatorConfig
from persistence.checkpoint import CheckpointManager, checkpoint_authority
from persistence.ledger import DispatchRefused, Fenced, LeaseExpired, Ledger, LedgerIntegrityError, OwnershipError
from portfolio.accounting import Instrument, Portfolio
from risk.anomaly import is_anomalous
from risk.guardian import RiskGuardian
from risk.kill_switch import KillSwitch
from risk.limits import RiskLimits
from risk.pretrade import OrderRequest, PreTradeContext, PreTradeLimits, PreTradeRiskGate
from risk.sizing import RiskManager

logger = logging.getLogger(__name__)

_BPS = Decimal("10000")
_DISPLAY = Decimal("0.0000000001")


def _show(value: Decimal) -> str:
    """Display rounding only; internal accounting stays exact."""
    return str(value.quantize(_DISPLAY).normalize())


Alert = Callable[[str, str, dict[str, Any]], Awaitable[None]]


class RuntimeClock:
    """Wall clock in live paper mode; event-time clock in replay."""

    def __init__(self, *, replay: bool = False):
        self.replay = replay
        self._now: datetime | None = None

    def now(self) -> datetime:
        if self.replay:
            if self._now is None:
                raise RuntimeError("replay clock not started")
            return self._now
        return datetime.now(timezone.utc)

    def observe(self, ts: datetime) -> None:
        if self.replay and (self._now is None or ts > self._now):
            self._now = ts


@dataclass(slots=True)
class Protection:
    stop: Decimal
    take_profit: Decimal | None
    risk_per_unit: Decimal


async def _log_alert(severity: str, title: str, detail: dict[str, Any]) -> None:
    logger.warning("alert", extra={"severity": severity, "title": title, **detail})


class PaperTradingRuntime:
    STUCK_ORDER_SECONDS = 300
    LIQUIDATION_ESCALATION_SECONDS = 30

    """Continuous paper trading against live (or replayed) market data.

    Event flow::

        venue WS -> MarketDataService -> queue -> runtime
            book/trade -> SimulatedExchange (fills) -> OrderManager -> Ledger
                                                    -> Portfolio, protections
            book/trade -> protective stop / take-profit checks -> exits
            closed bar -> strategy -> sizing -> pre-trade gate -> entry order
            timer      -> equity snapshot, risk limits, ledger/venue reconcile
    """

    def __init__(
        self,
        cfg: PaperConfig,
        *,
        market: MarketDataService,
        ledger: Ledger,
        rules: dict[str, ExchangeRules],
        strategy: Any,
        clock: RuntimeClock,
        alert: Alert | None = None,
    ):
        self.cfg = cfg
        self.market = market
        self.ledger = ledger
        self.rules = rules
        self.strategy = strategy
        self.clock = clock
        self.alert = alert or _log_alert
        self.quote = cfg.quote_asset
        self.instruments = {s: Instrument(s, i.base, i.quote) for s, i in cfg.instruments.items()}
        self.portfolio = Portfolio(self.instruments.values())
        self.kill_switch = KillSwitch(store=ledger)
        self.limits = RiskLimits(
            cfg.app.starting_cash,
            cfg.app.risk.max_daily_loss_fraction,
            cfg.app.risk.max_drawdown_fraction,
            clock=clock.now,
            store=ledger,
        )
        self.guardian = RiskGuardian(self.limits, self.kill_switch)
        self.sizer = RiskManager(cfg.app.risk.risk_fraction, cfg.app.risk.max_position_fraction)
        sim = cfg.simulator
        # The paper venue is a separate party with its own durable store, so a
        # restart behaves like reconnecting to a real venue and its history is
        # independent evidence (VG-02).
        self.venue_store = PaperVenueStore(cfg.venue_store_path, now=clock.now)
        self.venue = SimulatedExchange(
            self.instruments,
            rules,
            {},
            market.book,
            config=SimulatorConfig(
                maker_fee_bps=sim.maker_fee_bps,
                taker_fee_bps=sim.taker_fee_bps,
                latency_ms=sim.latency_ms,
                fee_mode=sim.fee_mode,
                queue_participation=sim.queue_participation,
            ),
            clock=clock.now,
            store=self.venue_store,
        )
        self.venue_durable = True
        ops = cfg.ops
        self.ownership = OwnershipManager(
            ledger,
            self.venue.capabilities(),
            settings=OwnershipSettings(
                lease_seconds=float(ops.lease_seconds),
                request_deadline_seconds=float(ops.request_deadline_seconds),
                renew_margin_seconds=float(ops.request_deadline_seconds),
            ),
            clock=clock.now,
        )
        self.checkpoints = CheckpointManager(
            ledger,
            checkpoint_authority(cfg.checkpoint),
            clock=self.clock.now,
            on_unhealthy=self._on_checkpoint_unhealthy,
            expected_ledger_id=cfg.checkpoint.ledger_id,
        )
        self._last_checkpoint_at: datetime | None = None
        self.fenced = False
        self.lease_expired = False  # fenced because our own lease ran out (restart reacquires)
        self.orders = OrderManager(
            self.venue,
            ledger,
            fence=self.ownership,
            id_factory=ClientOrderIdFactory("vgp"),
            clock=clock.now,
            resolver=DispositionResolver(self.venue, self._reservation, clock.now),
            ledger_view=self._ledger_view,
        )
        self.venue.fill_sink = self.orders.on_fill
        self.venue.state_sink = self.orders.apply_venue_state
        self.orders.add_fill_listener(self._on_fill)
        self.orders.add_status_listener(self._on_status)
        self.orders.add_integrity_listener(self._on_integrity_failure)
        self.orders.add_unresolved_listener(self._on_unresolved_order)
        self._integrity_dirty = False
        self.liquidations: dict[str, dict[str, Any]] = {}
        self._stops_dirty: set[str] = set()
        self.event_failures = 0
        self._stop_replaced_at: dict[str, datetime] = {}
        self._stop_breach_since: dict[str, datetime] = {}
        self._last_exit_block: dict[str, str | None] = {}
        self._last_gate_reason: str | None = None
        self._background: set[asyncio.Task[Any]] = set()
        pt = cfg.pretrade
        self.gate = PreTradeRiskGate(
            PreTradeLimits(
                max_order_notional=pt.max_order_notional,
                max_gross_exposure_fraction=pt.max_gross_exposure_fraction,
                max_spread_bps=pt.max_spread_bps,
                max_book_age_seconds=pt.max_book_age_seconds,
                price_band_bps=pt.price_band_bps,
                max_open_orders_per_symbol=pt.max_open_orders_per_symbol,
                max_orders_per_minute=pt.max_orders_per_minute,
            ),
            self.kill_switch,
        )
        self.protections: dict[str, Protection] = {}
        self.bar_index: dict[str, int] = {s: 0 for s in cfg.symbols}
        self.cooldown_until: dict[str, int] = {}
        self.exit_attempts: dict[str, int] = {}
        self.needs_protection: set[str] = set()
        self._equity_returns: deque[Decimal] = deque(maxlen=500)
        self._last_equity: Decimal | None = None
        self._last_equity_at: datetime | None = None
        self._last_reconcile_at: datetime | None = None
        self._final_protection = False
        # symbol -> {since, why}: positions whose venue protection failed or is
        # unconfirmed (IA-EXT-14); cleared when a stop is acknowledged.
        self.protection_failures: dict[str, dict[str, Any]] = {}
        self._stopping = False
        self.started_at = time.monotonic()
        self.metrics: dict[str, float] = {
            "events_processed": 0,
            "bars_processed": 0,
            "signals_buy": 0,
            "signals_sell": 0,
            "entries_submitted": 0,
            "exits_submitted": 0,
            "orders_rejected_pretrade": 0,
            "fills": 0,
            "venue_stops_placed": 0,
            "venue_stops_rejected": 0,
            "venue_stops_ambiguous": 0,
            "venue_stops_cancelled": 0,
            "venue_stop_escalations": 0,
            "reconcile_mismatches": 0,
            "equity": 0.0,
        }

    # ================================================================ startup
    async def restore(self) -> None:
        """Rebuild all state after a start or crash; idempotent and crash-safe.

        Order matters: (1) prove the ledger is not rolled back or truncated
        against its external checkpoints, (2) take ownership with a fencing
        token above any ever anchored, and wait until the previous owner's
        requests are dead at the venue, (3) reconnect to the venue, (4) book
        venue executions the ledger missed, (5) reconcile every open order and
        every unconcluded request against the venue, and only then (6) allow
        dispatch.
        """
        startup = self.checkpoints.verify_startup()
        self.ledger.add_financial_listener(self.checkpoints.on_financial_event)
        grant = self.ownership.acquire(min_token=self.checkpoints.max_anchored_token())
        await self._await_takeover_ready(grant["ready_at"])
        # The new owner is now the paper venue's only writer as well: a stale
        # process's matching engine can no longer write the venue record.
        self._check_venue_identity()
        self.venue_store.claim(grant["token"], self.ledger.ledger_id)
        if self.ledger.seed_deposit_once(self.quote, Decimal(str(self.cfg.app.starting_cash))):
            logger.info("ledger_seeded", extra={"asset": self.quote, "amount": str(self.cfg.app.starting_cash)})
        await self._open_venue()
        for asset, amount in self.ledger.deposits():
            self.portfolio.deposit(asset, amount)
        for fill in self.ledger.load_fills():
            self.portfolio.apply_fill(fill)
        self.orders.restore()
        negative = {a: v for a, v in self.portfolio.nonzero_balances().items() if v < 0}
        if negative:
            raise RuntimeError(f"ledger replay produced negative balances {negative}")
        recovered = await self.recover_venue_fills()
        await self.conclude_fill_conflicts()
        await self.orders.reconcile_open_orders()
        journal = await self.orders.reconcile_dispatch_journal()
        self.ownership.mark_reconciled()
        open_orders = self.orders.open_orders()
        for symbol, job in self.ledger.load_liquidations().items():
            if symbol in self.instruments and self._has_position(symbol):
                self.liquidations[symbol] = job
                logger.warning("liquidation_resumed", extra={"symbol": symbol, "reason": job["reason"], "since": job["since"].isoformat()})
            else:
                self.ledger.save_liquidation(symbol, None)
        for symbol, (stop, tp) in self.ledger.load_protections().items():
            if symbol in self.instruments and self._position_qty(symbol) > 0 and stop is not None:
                avg = self.portfolio.positions[symbol].average_cost
                self.protections[symbol] = Protection(stop, tp, max(avg - stop, Decimal("0")))
        for symbol in self.instruments:
            if self._has_position(symbol) and symbol not in self.protections:
                self.needs_protection.add(symbol)
                logger.warning("position_without_protection", extra={"symbol": symbol})
            if self._has_position(symbol):
                self._stops_dirty.add(symbol)  # re-arm venue stop once market data is live
        logger.info(
            "runtime_restored",
            extra={
                "balances": {a: str(v) for a, v in self.portfolio.nonzero_balances().items()},
                "fills": self.portfolio.fill_count,
                "open_orders": len(open_orders),
                "recovered_venue_fills": recovered,
                "unconcluded_dispatches": journal["still_open"],
                "fencing_token": self.ownership.token,
                "checkpoint": startup,
                "liquidations": sorted(self.liquidations),
                "kill_switch": self.kill_switch.reason if self.kill_switch.engaged else None,
                "protections": {s: str(p.stop) for s, p in self.protections.items()},
            },
        )
        if self.kill_switch.engaged:
            await self.alert("critical", "kill switch engaged at startup", {"reason": self.kill_switch.reason})
        await self.reconcile()

    def _check_venue_identity(self) -> None:
        """Ledger and venue store must belong to each other. Checked before
        claiming the store, so a misconfigured process never touches another
        ledger's venue record."""
        ledger_id = self.ledger.ledger_id
        bound = self.ledger.binding("venue_store_id")
        store = self.venue_store
        store_ledger = store.get_meta("ledger_id")
        if store_ledger is not None and store_ledger != ledger_id:
            raise LedgerIntegrityError(f"paper venue store {self.cfg.venue_store_path} belongs to ledger {store_ledger}, not {ledger_id}")
        if bound is not None and bound != store.store_id:
            if store.is_new:
                raise LedgerIntegrityError(
                    f"paper venue store {self.cfg.venue_store_path} is missing or replaced: this ledger is bound to venue store {bound}, "
                    "whose record cannot be recreated (docs/RUNBOOK_RECOVERY.md section 5)"
                )
            raise LedgerIntegrityError(f"paper venue store {store.store_id} is not the one this ledger is bound to ({bound})")

    async def _open_venue(self) -> None:
        """Reconnect to the paper venue's own record, or create it exactly
        once. A venue record is evidence: if a ledger that is bound to one
        finds it missing, startup is refused (it cannot be recreated)."""
        ledger_id = self.ledger.ledger_id
        bound = self.ledger.binding("venue_store_id")
        store = self.venue_store
        legacy_sim = self.ledger.load_sim_orders()
        if store.is_new:
            activity = bool(self.ledger.load_fills() or self.ledger.load_orders())
            if activity and not (legacy_sim or self.ledger.was_migrated_from(3)):
                raise LedgerIntegrityError("ledger has trading activity but no paper venue record: refusing to rebuild venue evidence from the ledger")
            store.bind_ledger(ledger_id)
            if activity:
                legacy = Portfolio(self.instruments.values())
                for asset, amount in self.ledger.deposits():
                    legacy.deposit(asset, amount)
                for fill in self.ledger.load_fills():
                    legacy.apply_fill(fill)
                legacy_open = [o for o in self.ledger.load_orders() if o.status.is_open]
                self.venue.migrate_from_ledger(legacy.nonzero_balances(), legacy_open, self.ledger.load_fills(), legacy_sim, self.clock.now())
            else:
                self.venue.start_fresh(self.clock.now())
                for deposit in self.ledger.deposit_records():
                    self.venue.fund(deposit["asset"], deposit["amount"], deposit["reference"], self.clock.now())
        else:
            store.bind_ledger(ledger_id)
            self.venue.load()
            if store.get_meta("origin") == "fresh":
                # complete funding interrupted by a crash (idempotent per reference)
                for deposit in self.ledger.deposit_records():
                    self.venue.fund(deposit["asset"], deposit["amount"], deposit["reference"], self.clock.now())
        if bound is None:
            self.ledger.set_binding("venue_store_id", store.store_id)
        if legacy_sim:
            self.ledger.clear_sim_orders()

    async def _await_takeover_ready(self, ready_at: datetime) -> None:
        """Requests the previous owner may have in flight are dead at the
        venue only after ``ready_at``: wait for it (live) or require it
        (replay, where time is event time and cannot be waited for)."""
        wait = (ready_at - self.clock.now()).total_seconds()
        if wait <= 0:
            return
        if self.clock.replay:
            raise OwnershipError(f"takeover not ready until {ready_at.isoformat()} (replay clock is {self.clock.now().isoformat()})")
        logger.warning("ownership_takeover_waiting", extra={"seconds": wait, "ready_at": ready_at.isoformat()})
        await asyncio.sleep(wait)

    async def recover_venue_fills(self) -> int:
        """Book executions recorded by the venue but missing from the ledger
        (the process died between the venue's commit and our booking)."""
        activity = await self.venue.account_activity(self.venue.history_start or self.clock.now(), self.clock.now())
        if not activity.complete:
            self.orders._integrity("venue_history_incomplete", {"reason": activity.incomplete_reason})
            return 0
        attributable = []
        for trade in activity.trades:
            if trade.client_order_id and trade.client_order_id in self.orders.orders:
                attributable.append(fill_from_trade(trade))
            else:
                self.orders._integrity("venue_trade_unattributable", {"trade_id": trade.trade_id, "client_order_id": trade.client_order_id})
        # The one path from history to booking: books a trade, accepts an
        # identical booked copy, or contains a contradiction.
        recovered = await self.orders.book_venue_fills(attributable, repeated_trade_ids(activity))
        if recovered:
            logger.warning("venue_fills_recovered", extra={"count": recovered})
        return recovered

    # ============================================================== main loop
    async def run(self, stop: asyncio.Event, *, drain: bool = False) -> None:
        """Process market events until ``stop``. With ``drain`` (replay), keep
        going after ``stop`` until the queue is empty."""
        queue = self.market.queue
        while not self.fenced:
            if stop.is_set() and (not drain or queue.empty()):
                break
            events = await self.market.take(timeout=0.5)
            if events and not await self._still_owner():
                break
            for event in events:
                if not await self._process_guarded(event):
                    break
            if self.fenced:
                break
            try:
                await self._periodic()
            except Fenced as exc:
                self._on_fenced(exc)

    async def process_event(self, event: MarketEvent) -> None:
        if self.clock.replay and self.ownership.token is not None and self.clock._now is not None and event.timestamp > self.clock._now:
            # Replay advances time itself: cover the jump while the lease is live.
            self.ownership.renew_if_due(through=event.timestamp)
        self.clock.observe(event.timestamp)
        self.metrics["events_processed"] += 1
        if isinstance(event, BookEvent):
            await self.venue.on_book(event.book)
            await self._manage_position(event.symbol)
        elif isinstance(event, TradeEvent):
            await self.venue.on_trade(event.tick)
            await self._manage_position(event.symbol)
        if self.liquidations and isinstance(event, (BookEvent, TradeEvent)) and event.symbol in self.liquidations:
            await self._drive_liquidations()
        if self._stops_dirty and isinstance(event, (BookEvent, TradeEvent)):
            await self._service_stops()
        elif isinstance(event, BarEvent):
            await self._on_bar(event)
        elif isinstance(event, FeedStatusEvent):
            if event.status in {"disconnected", "resync"}:
                logger.warning("feed_degraded", extra={"venue": event.venue, "symbol": event.symbol, "status": event.status, "detail": event.detail})

    async def _still_owner(self) -> bool:
        """Before acting on market data, confirm this process still owns the
        ledger (a process suspended past its lease must not even match)."""
        try:
            self.ledger.assert_owner()
        except Fenced as exc:
            self._on_fenced(exc)
            return False
        return True

    async def _process_guarded(self, event: MarketEvent) -> bool:
        """Process one event; False once the runtime is fenced."""
        try:
            await self.process_event(event)
        except Fenced as exc:
            self._on_fenced(exc)
            if self.fenced:
                return False
            await self._dispatch_refused(event, exc)
        except DispatchRefused as exc:
            await self._dispatch_refused(event, exc)
        except Exception as exc:
            try:
                await self._event_failed(event, exc)
            except Fenced as fenced:
                self._on_fenced(fenced)
                return False
        return True

    async def _dispatch_refused(self, event: MarketEvent, exc: Exception) -> None:
        """A request was refused locally before it was sent (nothing reached
        the venue). Positions keep their venue-held stops; the action is
        retried on the next event. Alert, but do not halt or report split brain."""
        self.metrics["dispatch_refused"] = self.metrics.get("dispatch_refused", 0) + 1
        logger.error("dispatch_refused", extra={"event": type(event).__name__, "error": str(exc)})
        await self.alert("warning", "order request refused before sending", {"error": str(exc)})

    async def _event_failed(self, event: MarketEvent, exc: Exception) -> None:
        """A market event the runtime could not process may have carried a
        stop, fill or risk trigger: fail closed (latch the kill switch)."""
        self.event_failures += 1
        logger.exception("event_processing_failed", extra={"event": type(event).__name__})
        reason = f"event processing failure: {type(event).__name__}: {exc}"
        if self.fenced:
            return
        if not self.kill_switch.engaged:
            self.kill_switch.engage(reason)
            await self.alert("critical", "event processing failure; kill switch engaged", {"event": type(event).__name__, "error": str(exc)})
            await self._cancel_entries()

    # ================================================================== bars
    async def _on_bar(self, event: BarEvent) -> None:
        symbol = event.symbol
        self.bar_index[symbol] += 1
        self.metrics["bars_processed"] += 1
        await self._equity_check(force=True)
        if symbol in self.needs_protection:
            self._attach_recovery_protection(symbol)
        closes = self.market.closes(symbol)
        if len(closes) < self.cfg.warmup_bars // 2:
            return
        decision = self.strategy.generate_signal(closes, volumes=self.market.volumes(symbol))
        signal = getattr(decision, "signal", str(decision))
        logger.info(
            "signal",
            extra={"symbol": symbol, "bar": event.bar.timestamp, "signal": signal, "strength": getattr(decision, "strength", None), "reason": getattr(decision, "reason", None)},
        )
        if signal == "buy":
            self.metrics["signals_buy"] += 1
            await self._try_entry(symbol, decision)
        elif signal == "sell":
            self.metrics["signals_sell"] += 1
            if self._has_position(symbol):
                await self._submit_exit(symbol, "signal")

    def _atr(self, symbol: str) -> Decimal | None:
        bars = self.market.bars(symbol)
        atr = average_true_range([b.high for b in bars], [b.low for b in bars], [b.close for b in bars], self.cfg.entries.atr_period)
        return Decimal(repr(atr)) if atr is not None and atr > 0 else None

    async def _try_entry(self, symbol: str, decision: Any) -> None:
        if not self._risk_permitted():
            return
        if self._has_position(symbol) or self.orders.open_orders(symbol):
            return
        if self.bar_index[symbol] < self.cooldown_until.get(symbol, 0):
            logger.info("entry_skipped_cooldown", extra={"symbol": symbol})
            return
        book = self.market.book(symbol)
        atr = self._atr(symbol)
        if book is None or not book.asks or atr is None:
            logger.info("entry_skipped_no_data", extra={"symbol": symbol, "book": book is not None, "atr": str(atr)})
            return
        rules = self.rules[symbol]
        ent = self.cfg.entries
        ask = book.asks[0].price
        stop = rules.round_price(ask - ent.stop_atr_multiple * atr, up=False)
        if stop <= 0 or stop >= ask:
            return
        take_profit = rules.round_price(ask + ent.take_profit_r * (ask - stop), up=True)
        limit = rules.round_price(ask * (1 + ent.max_entry_slippage_bps / _BPS), up=True)
        equity = self._equity()
        if equity is None:
            return
        risk_qty = Decimal(repr(self.sizer.calculate_position_size(float(equity), float(ask), float(stop), self.cfg.app.risk.risk_fraction)))
        fee_factor = 1 + self.cfg.simulator.taker_fee_bps / _BPS
        caps = [
            risk_qty,
            self.cfg.pretrade.max_order_notional / limit,
            self.venue.free_balance(self.quote) / (limit * fee_factor),
        ]
        quantity = rules.round_quantity(min(caps))
        if quantity < rules.minimum_quantity or quantity * limit < rules.minimum_notional:
            logger.info("entry_skipped_size", extra={"symbol": symbol, "qty": str(quantity), "risk_qty": str(risk_qty)})
            return
        request = OrderRequest(symbol, OrderSide.BUY, quantity, limit, reduces_exposure=False)
        if not await self._gate(request):
            return
        await self.orders.submit(
            symbol=symbol,
            side=OrderSide.BUY,
            quantity=quantity,
            order_type=OrderType.LIMIT,
            limit_price=limit,
            time_in_force=TimeInForce.IOC,
            intent="open_long",
            strategy=getattr(self.strategy, "name", None),
            reservation=self._risk_reservation("entry", symbol, OrderSide.BUY, quantity, limit),
            stop_loss=stop,
            take_profit=take_profit,
        )
        self.metrics["entries_submitted"] += 1
        logger.info(
            "entry_submitted",
            extra={"symbol": symbol, "qty": str(quantity), "limit": str(limit), "stop": str(stop), "take_profit": str(take_profit), "atr": str(atr), "strength": getattr(decision, "strength", None)},
        )

    # ============================================================= positions
    def _position_qty(self, symbol: str) -> Decimal:
        return self.portfolio.positions[symbol].quantity

    def _has_position(self, symbol: str) -> bool:
        """True if the position is large enough to be sold on the venue."""
        qty = self.rules[symbol].round_quantity(self._position_qty(symbol))
        if qty < self.rules[symbol].minimum_quantity:
            return False
        mark = self.market.mark(symbol)
        return mark is None or qty * mark >= self.rules[symbol].minimum_notional

    async def _manage_position(self, symbol: str) -> None:
        if self._stopping or not self._has_position(symbol):
            return
        protection = self.protections.get(symbol)
        book = self.market.book(symbol)
        if protection is None or book is None or not book.bids:
            return
        bid = book.bids[0].price
        if self.cfg.entries.trailing_stop and protection.risk_per_unit > 0:
            trailed = self.rules[symbol].round_price(bid - protection.risk_per_unit, up=False)
            if trailed > protection.stop:
                protection.stop = trailed
                self.ledger.save_protection(symbol, protection.stop, protection.take_profit)
                self._stops_dirty.add(symbol)
        if bid <= protection.stop:
            working = self._working_stop(symbol)
            if working is not None:
                # The venue stop owns this exit. Escalate only if the market
                # stays through it (gap past a stop-limit, missed trigger).
                now = self.clock.now()
                since = self._stop_breach_since.setdefault(symbol, now)
                if (now - since).total_seconds() < float(self.cfg.entries.stop_escalation_seconds):
                    return
                self.metrics["venue_stop_escalations"] += 1
                logger.warning("venue_stop_escalation", extra={"symbol": symbol, "stop": str(protection.stop), "bid": str(bid), "client_order_id": working.client_order_id})
            await self._submit_exit(symbol, "stop_loss")
        else:
            self._stop_breach_since.pop(symbol, None)
            if protection.take_profit is not None and bid >= protection.take_profit:
                await self._submit_exit(symbol, "take_profit")

    async def _submit_exit(self, symbol: str, reason: str) -> bool:
        """Returns True if an exit order was submitted (or one is working).

        Order of operations matters: the exit is first proven admissible
        (pre-trade gate, sized to the position) while the venue stop is still
        in place; only then are the stop and any pending entries cancelled to
        release the reserved base asset, and the exit is sent. A blocked exit
        therefore never leaves the position without its venue stop.
        """
        if self._working_exit(symbol) is not None:
            return True
        book = self.market.book(symbol)
        rules = self.rules[symbol]
        attempts = self.exit_attempts.get(symbol, 0)
        use_market = attempts >= 3 or book is None or not book.bids
        limit = None
        if not use_market:
            assert book is not None
            limit = rules.round_price(book.bids[0].price * (1 - self.cfg.entries.max_exit_slippage_bps / _BPS), up=False)
        planned = rules.round_quantity(self._position_qty(symbol))
        if planned < rules.minimum_quantity:
            self._last_exit_block[symbol] = "quantity below venue minimum (dust)"
            return False
        if not await self._gate(OrderRequest(symbol, OrderSide.SELL, planned, limit, reduces_exposure=True)):
            self._last_exit_block[symbol] = self._last_gate_reason
            return False
        for order in self.orders.open_orders(symbol):
            await self.orders.cancel(order.client_order_id)
            if order.intent == "protective_stop":
                self.metrics["venue_stops_cancelled"] += 1
        if not self._has_position(symbol):
            return True  # a racing stop fill already closed it
        quantity = rules.round_quantity(min(self._position_qty(symbol), self.venue.free_balance(self.instruments[symbol].base)))
        if quantity < rules.minimum_quantity:
            self._last_exit_block[symbol] = "base asset still reserved at venue"
            self._stops_dirty.add(symbol)
            await self._sync_stop(symbol, force=True)  # the stop was cancelled: re-arm it now
            return False
        self.exit_attempts[symbol] = attempts + 1
        exit_order = await self.orders.submit(
            symbol=symbol,
            side=OrderSide.SELL,
            quantity=quantity,
            order_type=OrderType.MARKET if use_market else OrderType.LIMIT,
            limit_price=limit,
            time_in_force=TimeInForce.IOC,
            intent=f"exit:{reason}",
            strategy=getattr(self.strategy, "name", None),
            reservation=self._risk_reservation(f"exit:{reason}", symbol, OrderSide.SELL, quantity, limit),
        )
        self.metrics["exits_submitted"] += 1
        if exit_order.status.is_terminal and self._has_position(symbol):
            # The exit is over (rejected, expired, partly filled) and its stop
            # was cancelled to release the base: re-arm protection now, not on
            # the next market event (IA-EXT-14, exit path).
            self._stops_dirty.add(symbol)
            await self._sync_stop(symbol, force=True)
            if self._working_stop(symbol) is None:
                await self._protection_failed(symbol, f"exit {exit_order.status.value} ({exit_order.reason}) after its stop was cancelled; stop not re-armed")
        self._last_exit_block.pop(symbol, None)
        logger.info("exit_submitted", extra={"symbol": symbol, "reason": reason, "qty": str(quantity), "limit": str(limit) if limit else None, "market": use_market, "attempt": attempts + 1})
        return True

    def _attach_recovery_protection(self, symbol: str) -> None:
        atr = self._atr(symbol)
        if atr is None:
            return
        avg = self.portfolio.positions[symbol].average_cost
        stop = self.rules[symbol].round_price(avg - self.cfg.entries.stop_atr_multiple * atr, up=False)
        tp = self.rules[symbol].round_price(avg + self.cfg.entries.take_profit_r * (avg - stop), up=True)
        self.protections[symbol] = Protection(stop, tp, avg - stop)
        self.ledger.save_protection(symbol, stop, tp)
        self.needs_protection.discard(symbol)
        self._stops_dirty.add(symbol)  # a level now exists: arm the venue stop on the next pass
        logger.warning("recovery_protection_attached", extra={"symbol": symbol, "stop": str(stop), "take_profit": str(tp)})

    # ======================================================= venue stops
    def _working_stop(self, symbol: str) -> ManagedOrder | None:
        return next((o for o in self.orders.open_orders(symbol) if o.intent == "protective_stop"), None)

    def liquidations_blocking(self, symbol: str) -> set[str]:
        """A liquidation suspends stop re-arming only while an exit for it is
        actually working; a blocked liquidation keeps the venue stop."""
        job = self.liquidations.get(symbol)
        if job is None:
            return set()
        return {symbol} if self._working_exit(symbol) is not None else set()

    def _working_exit(self, symbol: str) -> ManagedOrder | None:
        """An exit known to be at the venue. UNKNOWN exits are excluded: they
        must not block retries or stop re-arming. On spot the venue reserves
        base for any live order, so if an UNKNOWN exit is in fact working a
        retry or stop is rejected for insufficient balance - never an oversell."""
        return next(
            (o for o in self.orders.open_orders(symbol) if o.intent.startswith("exit:") and o.status is not OrderStatus.UNKNOWN),
            None,
        )

    async def _service_stops(self, *, force: bool = False) -> None:
        for symbol in list(self._stops_dirty):
            self._stops_dirty.discard(symbol)
            try:
                await self._sync_stop(symbol, force=force)
            except Exception:
                logger.exception("venue_stop_sync_failed", extra={"symbol": symbol})
                self._stops_dirty.add(symbol)

    async def _sync_stop(self, symbol: str, *, force: bool = False) -> None:
        """Converge the venue to exactly one protective stop per position,
        sized to the full sellable quantity at the current protection level.
        ``force`` bypasses the replace throttle (shutdown: the venue must hold
        the intended protection before the runtime stops watching)."""
        if not self.cfg.entries.venue_stops or (self._stopping and not self._final_protection):
            return
        working = self._working_stop(symbol)
        protection = self.protections.get(symbol)
        if not self._has_position(symbol):
            if working is not None:
                await self.orders.cancel(working.client_order_id)
                self.metrics["venue_stops_cancelled"] += 1
            return
        if protection is None:
            # No protection level yet (e.g. restored position awaiting ATR):
            # a stop the venue holds is kept - never removed for lack of a
            # new level - and a position with none is reported (IA-EXT-15)
            # and stays due for a stop pass until one is armed.
            if working is None:
                self._stops_dirty.add(symbol)
                await self._protection_failed(symbol, "position has no protection level yet; no venue stop held")
            return
        exit_ = self._working_exit(symbol)
        if exit_ is not None or symbol in self.liquidations_blocking(symbol):
            self._stops_dirty.add(symbol)  # re-evaluate once the exit resolves
            return  # the exit path owns the position right now
        # An exit in UNKNOWN state does not suspend protection: spot venues
        # reserve the base for a live order, so if that exit is in fact
        # working the venue rejects this stop for insufficient balance (no
        # oversell is possible) and we retry; if it never arrived, the
        # position is protected again immediately.
        rules = self.rules[symbol]
        reserved = working.remaining_quantity if working is not None else Decimal("0")
        quantity = rules.round_quantity(min(self._position_qty(symbol), self.venue.free_balance(self.instruments[symbol].base) + reserved))
        trigger = protection.stop
        if working is not None and working.trigger_price == trigger and working.quantity == quantity:
            return
        now = self.clock.now()
        if working is not None:
            last = self._stop_replaced_at.get(symbol)
            if not force and last is not None and (now - last).total_seconds() < float(self.cfg.entries.stop_replace_min_seconds):
                self._stops_dirty.add(symbol)  # engine-side check covers the interval
                return
        limit = None
        order_type = OrderType.STOP_MARKET
        if self.cfg.entries.protective_stop_type == "stop_limit":
            order_type = OrderType.STOP_LIMIT
            limit = rules.round_price(trigger * (1 - self.cfg.entries.protective_stop_limit_bps / _BPS), up=False)
        request = OrderRequest(symbol, OrderSide.SELL, quantity, limit, reduces_exposure=True, trigger_price=trigger)
        # Gate the replacement BEFORE touching the working stop: a stop is
        # never cancelled unless its replacement may be placed (stale data, a
        # breached level or a risk limit would otherwise leave the position
        # with no venue protection at all).
        if not await self._gate(request, replacing=working is not None):
            self._stops_dirty.add(symbol)
            if working is None:  # nothing at the venue protects this position (IA-EXT-14)
                self.metrics["venue_stops_rejected"] += 1
                await self._protection_failed(symbol, f"protective stop refused by the pre-trade gate: {self._last_gate_reason}")
            return  # else: the working stop stays; the engine-side check covers the gap
        if working is not None:
            try:
                self.ownership.authorize()  # the replacement must be dispatchable too (lease budget, readiness)
            except DispatchRefused as exc:
                self._stops_dirty.add(symbol)
                logger.warning("venue_stop_replace_deferred", extra={"symbol": symbol, "why": str(exc)})
                return
            await self.orders.cancel(working.client_order_id)
            self.metrics["venue_stops_cancelled"] += 1
            if working.filled_quantity > 0 or working.status is not OrderStatus.CANCELED:
                self._stops_dirty.add(symbol)  # it triggered in the race; re-evaluate next event
                return
            # Protect what the cancel released (never more than gated); a
            # smaller size is re-converged on the next pass.
            released = rules.round_quantity(min(self._position_qty(symbol), self.venue.free_balance(self.instruments[symbol].base)))
            if released < quantity:
                # Balance moved during the cancel: re-gate the smaller request.
                quantity = released
                request = OrderRequest(symbol, OrderSide.SELL, quantity, limit, reduces_exposure=True, trigger_price=trigger)
                if not await self._gate(request):
                    self._stops_dirty.add(symbol)
                    self.metrics["venue_stops_rejected"] += 1
                    await self._protection_failed(symbol, f"replacement for {quantity} refused after the stop was cancelled: {self._last_gate_reason}")
                    return
        placed: ManagedOrder | None = None
        for attempt in (1, 2):
            try:
                placed = await self.orders.submit(
                    symbol=symbol,
                    side=OrderSide.SELL,
                    quantity=quantity,
                    order_type=order_type,
                    limit_price=limit,
                    trigger_price=trigger,
                    time_in_force=TimeInForce.GTC,
                    intent="protective_stop",
                    strategy=getattr(self.strategy, "name", None),
                    reservation=self._risk_reservation("protective_stop", symbol, OrderSide.SELL, quantity, limit if limit is not None else trigger),
                )
                break
            except DispatchRefused as exc:
                # A local refusal (send window lapsed): nothing reached the
                # venue, so one immediate retry with a fresh authorization is safe.
                if attempt == 2:
                    self._stops_dirty.add(symbol)
                    self.metrics["venue_stops_rejected"] += 1
                    await self._protection_failed(symbol, f"stop could not be dispatched: {exc}")
                    return
        assert placed is not None
        await self._record_stop_outcome(symbol, placed, now, quantity, trigger, limit)

    async def _record_stop_outcome(
        self, symbol: str, placed: ManagedOrder, now: datetime, quantity: Decimal, trigger: Decimal, limit: Decimal | None
    ) -> None:
        """Report what the venue actually did with a protective stop
        (IA-EXT-14): only an acknowledged stop counts as protection."""
        status = placed.status
        if status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED):
            # FILLED: it triggered on arrival - the position was exited, which
            # is what protection is for.
            self._stop_replaced_at[symbol] = now
            self.metrics["venue_stops_placed"] += 1
            self.protection_failures.pop(symbol, None)
            logger.info("venue_stop_armed", extra={"symbol": symbol, "qty": str(quantity), "trigger": str(trigger), "limit": str(limit) if limit else None, "status": status.value})
        elif status in (OrderStatus.PENDING, OrderStatus.UNKNOWN):
            # It may or may not be live: placing another could double the
            # protection, so reconciliation resolves it; meanwhile the
            # position's venue protection is unconfirmed.
            self.metrics["venue_stops_ambiguous"] += 1
            self.protection_failures[symbol] = {"since": now, "why": f"stop {placed.client_order_id} outcome unknown ({placed.reason})", "ambiguous": True,
                                                "client_order_id": placed.client_order_id}
            logger.critical("venue_stop_ambiguous", extra={"symbol": symbol, "client_order_id": placed.client_order_id, "reason": placed.reason})
            await self.alert("critical", "venue protection unconfirmed", {"symbol": symbol, "client_order_id": placed.client_order_id, "reason": str(placed.reason)})
        else:
            self._stops_dirty.add(symbol)  # recovery obligation: re-attempt on every pass
            self.metrics["venue_stops_rejected"] += 1
            await self._protection_failed(symbol, f"venue {status.value} stop {placed.client_order_id}: {placed.reason}")

    async def _protection_failed(self, symbol: str, why: str) -> None:
        if not self._has_position(symbol):
            return
        first = symbol not in self.protection_failures or self.protection_failures[symbol].get("ambiguous")
        self.protection_failures[symbol] = {"since": self.protection_failures.get(symbol, {}).get("since", self.clock.now()), "why": why}
        if first:
            await self._alert_unprotected(symbol, why)
        else:
            logger.error("position_still_unprotected_at_venue", extra={"symbol": symbol, "why": why})

    async def _alert_unprotected(self, symbol: str, why: str) -> None:
        logger.critical("position_unprotected_at_venue", extra={"symbol": symbol, "why": why})
        await self.alert("critical", "position without venue stop", {"symbol": symbol, "why": why})

    # ============================================================ callbacks
    def _on_fill(self, order: ManagedOrder, fill: Fill) -> None:
        self.portfolio.apply_fill(fill)
        self.metrics["fills"] += 1
        symbol = fill.symbol
        self._stops_dirty.add(symbol)
        if order.intent == "open_long" and order.stop_loss is not None:
            avg = self.portfolio.positions[symbol].average_cost
            existing = self.protections.get(symbol)
            stop = order.stop_loss if existing is None else min(existing.stop, order.stop_loss)
            self.protections[symbol] = Protection(stop, order.take_profit, max(avg - stop, Decimal("0")))
            self.ledger.save_protection(symbol, stop, order.take_profit)
        if fill.side is OrderSide.SELL and not self._has_position(symbol):
            self.protections.pop(symbol, None)
            self.ledger.save_protection(symbol, None, None)
            self.exit_attempts.pop(symbol, None)
            self._stop_breach_since.pop(symbol, None)
            self.cooldown_until[symbol] = self.bar_index[symbol] + self.cfg.entries.reentry_cooldown_bars
            position = self.portfolio.positions[symbol]
            logger.info("position_closed", extra={"symbol": symbol, "realized_pnl": _show(position.realized_pnl), "intent": order.intent})

    def _on_status(self, order: ManagedOrder) -> None:
        if order.intent == "protective_stop":
            failure = self.protection_failures.get(order.symbol)
            if order.status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED) and failure is not None and failure.get("client_order_id") == order.client_order_id:
                # an ambiguous stop confirmed working at the venue (IA-EXT-14)
                self.protection_failures.pop(order.symbol, None)
                logger.warning("venue_stop_confirmed", extra={"symbol": order.symbol, "client_order_id": order.client_order_id})
        if order.status.is_terminal:
            self._stops_dirty.add(order.symbol)  # exits/stops resolving change what must be protected
        if order.status is OrderStatus.REJECTED:
            logger.warning("order_rejected_by_venue", extra={"client_order_id": order.client_order_id, "reason": order.reason, "intent": order.intent})

    # ============================================================ integrity
    def _on_integrity_failure(self, kind: str, detail: dict[str, Any]) -> None:
        """Fail closed: halt new risk immediately; recovery runs in _periodic."""
        self._integrity_dirty = True
        reason = f"ledger integrity failure: {kind}"
        if not self.kill_switch.engaged:
            self.kill_switch.engage(reason)
        loop = asyncio.get_running_loop()
        for coro in (
            self.alert("critical", "ledger integrity failure", {"kind": kind, **{k: str(v) for k, v in detail.items()}}),
            self._cancel_entries(),
        ):
            task = loop.create_task(coro)
            self._background.add(task)
            task.add_done_callback(self._background.discard)

    def _on_unresolved_order(self, kind: str, detail: dict[str, Any]) -> None:
        task = asyncio.get_running_loop().create_task(
            self.alert("critical", "order disposition unresolved - operator review required", {k: str(v) for k, v in detail.items()})
        )
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _reservation(self, order: ManagedOrder) -> tuple[str, Decimal]:
        """Exact venue reservation a working order should hold."""
        fills = [f for f in self.ledger.load_fills() if f.client_order_id == order.client_order_id]
        factor = 1 + self.cfg.simulator.taker_fee_bps / _BPS if self.cfg.simulator.fee_mode == "quote" else Decimal("1")
        return expected_reservation(order, fills, self.instruments[order.symbol], factor)

    def _ledger_view(self) -> LedgerView:
        return LedgerView(
            fills={f.fill_id: f for f in self.ledger.load_fills()},
            orders=dict(self.orders.orders),
            balances=self.portfolio.nonzero_balances(),
            deposit_references={d["reference"]: (d["asset"], d["amount"]) for d in self.ledger.deposit_records()},
            pending_fills=len(self.orders.pending_fills),
            instruments={s: (i.base, i.quote) for s, i in self.instruments.items()},
            acknowledged=self.ledger.acknowledged_orders(),
            opening_balances=self._migration_opening_balances(),
            sent=self.ledger.sent_submissions(),
        )

    def _migration_opening_balances(self) -> dict[str, Decimal]:
        """Ledger balances when a pre-v4 ledger was migrated into the venue
        store (the venue's history starts there, with opening adjustments)."""
        start = self.venue.history_start
        if start is None or not self.ledger.was_migrated_from(3):
            return {}
        opening = Portfolio(self.instruments.values())
        for deposit in self.ledger.deposit_records():
            if deposit["ts"] <= start:
                opening.deposit(deposit["asset"], deposit["amount"])
        for fill in self.ledger.load_fills():
            if fill.timestamp <= start:
                opening.apply_fill(fill)
        return opening.nonzero_balances()

    def _on_checkpoint_unhealthy(self, error: str) -> None:
        """Anchor unavailable: new risk is blocked (``_risk_permitted``);
        protective and risk-reducing actions continue (VG-16)."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = asyncio.ensure_future(self.alert("critical", "ledger checkpoint unavailable - entries blocked", {"error": error}), loop=loop)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    def _risk_permitted(self) -> bool:
        return self.kill_switch.permits_trading() and self.checkpoints.healthy and not self.fenced

    async def _cancel_entries(self) -> None:
        for order in list(self.orders.open_orders()):
            if order.side is OrderSide.BUY:
                try:
                    await self.orders.cancel(order.client_order_id)
                except Fenced as exc:
                    self._on_fenced(exc)
                    return

    def _on_fenced(self, exc: Exception) -> None:
        """Another process owns the ledger: stop all dispatch and all writes.
        Confirmed against the ledger first, so only a real loss of ownership
        is ever reported as one."""
        if not self.fenced:
            try:
                self.ledger.assert_owner()
            except LeaseExpired:
                self.lease_expired = True
            except Fenced:
                pass
            else:
                logger.error("fenced_signal_not_confirmed", extra={"error": str(exc), "token": self.ownership.token})
                return
            self.fenced = True
            logger.critical("ownership_fenced", extra={"error": str(exc), "token": self.ownership.token})

    def rebuild_portfolio_from_ledger(self) -> None:
        """Deterministic recovery: accounting state is a pure function of the ledger."""
        portfolio = Portfolio(self.instruments.values())
        for asset, amount in self.ledger.deposits():
            portfolio.deposit(asset, amount)
        for fill in self.ledger.load_fills():
            portfolio.apply_fill(fill)
        self.portfolio = portfolio
        for symbol, (stop, tp) in self.ledger.load_protections().items():
            if symbol in self.instruments and stop is not None and self._has_position(symbol):
                avg = portfolio.positions[symbol].average_cost
                self.protections[symbol] = Protection(stop, tp, max(avg - stop, Decimal("0")))
        for symbol in self.instruments:
            if not self._has_position(symbol):
                self.protections.pop(symbol, None)
            elif symbol not in self.protections:
                self.needs_protection.add(symbol)
        logger.warning("portfolio_rebuilt_from_ledger", extra={"fills": portfolio.fill_count, "balances": {a: str(v) for a, v in portfolio.nonzero_balances().items()}})

    async def conclude_fill_conflicts(self) -> int:
        """Conclude contested fill ids on authoritative venue evidence only:
        complete history covering [venue history start, now] (the same
        coverage rules as VOID) that holds the trade. If its terms equal the
        booked copy, the stray delivery is concluded; if nothing was booked,
        the venue's own record is booked in the same transaction as the
        conclusion (R255-03). A venue record contradicting a booked copy, or
        no record, stays contained."""
        if not self.orders.conflicting_fills:
            return 0
        snapshot = {fid: len(ev) for fid, ev in self.orders.conflicting_fills.items()}
        now = self.clock.now()
        start = self.venue.history_start or now
        try:
            activity = await self.venue.account_activity(start, now)
        except Exception as exc:
            logger.warning("fill_conflict_evidence_unavailable", extra={"error": f"{type(exc).__name__}: {exc}"})
            return 0
        skew = timedelta(seconds=self.venue.capabilities().max_clock_skew_seconds)
        gaps = DispositionResolver._coverage(activity, start, now, skew, self.clock.now())
        if gaps:
            logger.warning("fill_conflict_evidence_incomplete", extra={"problems": gaps})
            return 0
        # One record per id: coverage above refuses a history that repeats any (R256-01).
        trades = {t.trade_id: t for t in activity.trades}
        concluded = 0
        for fill_id in sorted(self.orders.conflicting_fills):
            trade = trades.get(fill_id)
            if trade is None:
                continue
            if len(self.orders.conflicting_fills.get(fill_id, ())) != snapshot.get(fill_id):
                continue  # new evidence arrived while the venue was queried: evaluate it next pass
            instrument = self.instruments.get(trade.symbol)
            legs = {m.asset: Decimal("0") for m in activity.movements if m.reference == fill_id}
            if any(m.reference == fill_id and m.kind not in ("trade", "fee") for m in activity.movements):
                continue  # the venue adjusted this trade later: its record is not settled evidence
            for m in activity.movements:
                if m.reference == fill_id:
                    legs[m.asset] += m.amount
            expected = {a: v for a, v in trade_legs(trade, instrument.base, instrument.quote).items() if v != 0} if instrument else None
            if expected is None or {a: v for a, v in legs.items() if v != 0} != expected:
                continue  # the venue's own record is not internally consistent: not evidence
            try:
                venue_fill = fill_from_trade(trade)
            except ValueError as exc:
                self.orders._integrity("venue_trade_unattributable", {"trade_id": fill_id, "error": str(exc)})
                continue
            evidence = {"venue_trade": _fill_evidence(venue_fill), "history": [start.isoformat(), now.isoformat()], "as_of": activity.as_of.isoformat()}
            why_not = await self.orders.resolve_fill_conflict(venue_fill, evidence)  # booking and conclusion are one transaction
            if why_not is not None:
                logger.warning("fill_conflict_unresolved", extra={"fill_id": fill_id, "why_not": why_not})
                continue
            concluded += 1
        return concluded

    async def recover_integrity(self) -> bool:
        """Conclude fill conflicts on venue evidence, retry held fills, rebuild
        accounting from the ledger, re-verify. The kill switch stays latched:
        resuming trading is an operator decision."""
        if not self._integrity_dirty:
            return True
        await self.conclude_fill_conflicts()
        await self.orders.retry_pending_fills()
        self.rebuild_portfolio_from_ledger()
        result = await self.reconcile(engage_on_mismatch=False)
        if self.orders.is_consistent and result["status"] == "matched":
            self._integrity_dirty = False
            logger.warning("integrity_recovered", extra={"kill_switch": self.kill_switch.reason})
            await self.alert("warning", "ledger integrity recovered; kill switch remains latched", {"reason": self.kill_switch.reason})
            if self.cfg.ops.flatten_on_kill:
                await self.flatten("kill_switch")  # positions now known exactly
            return True
        return False

    # ================================================================== risk
    async def _gate(self, request: OrderRequest, *, replacing: bool = False) -> bool:
        """Pre-trade gate. ``replacing``: the request replaces a working order
        that will be cancelled first, so it does not add to the open count."""
        symbol = request.symbol
        equity = self._equity() or Decimal("0")
        marks = self._marks()
        ctx = PreTradeContext(
            now=self.clock.now(),
            book=self.market.book(symbol),
            book_age_seconds=self.market.staleness(symbol, self.clock.now()),
            equity=equity,
            gross_exposure=self.portfolio.gross_exposure(marks),
            free_quote=self.venue.free_balance(self.quote),
            position_quantity=self._position_qty(symbol),
            open_orders_for_symbol=len(self.orders.open_orders(symbol)) - (1 if replacing else 0),
            rules=self.rules[symbol],
        )
        ok, reason = self.gate.check(request, ctx)
        self._last_gate_reason = reason
        if not ok:
            self.metrics["orders_rejected_pretrade"] += 1
            logger.warning("pretrade_rejected", extra={"symbol": symbol, "side": request.side.value, "qty": str(request.quantity), "reason": reason})
        return ok

    def _risk_reservation(self, purpose: str, symbol: str, side: OrderSide, quantity: Decimal, price: Decimal | None) -> Reservation:
        """The capital an order was gated against, journaled with it and
        enforced by the venue adapter at the send boundary. Fee-inclusive
        (K252-EXT-06) at the higher of the configured maker/taker rates, in
        whichever asset the venue charges it: a buy reserves quantity x limit
        plus the fee (the most cash it can consume); a sell (exit, protective
        stop) reserves its quantity plus a fee charged in base (the most
        inventory it can consume) - its notional is recorded for audit only."""
        fee = max(self.cfg.simulator.maker_fee_bps, self.cfg.simulator.taker_fee_bps) / _BPS
        reference = price if price is not None else self._marks().get(symbol)
        if side is OrderSide.BUY:
            if price is None:
                raise ValueError("a buy needs a limit price to be reserved")
            return Reservation.build(purpose, Reservation.buy_capital(quantity * price, fee), max_fee_rate=fee, price_bound=price)
        notional = quantity * reference if reference is not None and reference > 0 else self.cfg.pretrade.max_order_notional
        return Reservation.build(purpose, notional, max_fee_rate=fee, max_quantity=Reservation.sell_inventory(quantity, fee), price_bound=reference)

    def _marks(self) -> dict[str, Decimal]:
        marks: dict[str, Decimal] = {}
        for symbol in self.instruments:
            mark = self.market.mark(symbol)
            if mark is None and self._position_qty(symbol) > 0:
                mark = self.portfolio.positions[symbol].average_cost
            if mark is not None:
                marks[symbol] = mark
        return marks

    def _equity(self) -> Decimal | None:
        try:
            return self.portfolio.equity(self._marks(), self.quote)
        except (KeyError, ValueError):
            logger.exception("equity_unavailable")
            return None

    async def _equity_check(self, *, force: bool = False) -> None:
        now = self.clock.now()
        if not force and self._last_equity_at is not None and (now - self._last_equity_at).total_seconds() < self.cfg.ops.equity_interval_seconds:
            return
        equity = self._equity()
        if equity is None:
            return
        self._last_equity_at = now
        self.metrics["equity"] = float(equity)
        if self._last_equity is not None and self._last_equity > 0:
            self._equity_returns.append(equity / self._last_equity - 1)
        self._last_equity = equity
        self.ledger.record_equity(now, equity, {s: str(p.quantity) for s, p in self.portfolio.positions.items() if p.quantity})
        was_engaged = self.kill_switch.engaged
        allowed, reason = self.guardian.assess(float(equity))
        returns = list(self._equity_returns)
        if allowed and len(returns) >= 30 and is_anomalous(float(returns[-1]), [float(r) for r in returns[:-1]], float(self.cfg.ops.anomaly_threshold)):
            reason = f"anomalous equity return {returns[-1]:.6f}"
            self.kill_switch.engage(reason)
            allowed = False
        if not allowed and not was_engaged:
            await self._on_kill(reason or self.kill_switch.reason or "risk limit")

    async def _on_kill(self, reason: str) -> None:
        logger.error("kill_switch_engaged", extra={"reason": reason})
        await self.alert("critical", "kill switch engaged", {"reason": reason, "equity": str(self._last_equity)})
        for order in list(self.orders.open_orders()):
            if order.side is OrderSide.BUY:
                await self.orders.cancel(order.client_order_id)
        if self.cfg.ops.flatten_on_kill:
            await self.flatten("kill_switch")

    async def flatten(self, reason: str) -> None:
        """Register a liquidation obligation per open position and attempt it.

        The obligation persists until the position is flat (or only
        venue-unsellable dust remains); ``_drive_liquidations`` retries it on
        every event/timer and escalates if it stays blocked.
        """
        now = self.clock.now()
        for symbol in self.instruments:
            if self._has_position(symbol) and symbol not in self.liquidations:
                self.liquidations[symbol] = {"reason": reason, "since": now, "attempts": 0, "escalated": False}
                self.ledger.save_liquidation(symbol, self.liquidations[symbol])  # durable before acting
                logger.warning("liquidation_registered", extra={"symbol": symbol, "reason": reason})
        await self._drive_liquidations()

    async def _drive_liquidations(self) -> None:
        if not self.liquidations:
            return
        now = self.clock.now()
        for symbol, job in list(self.liquidations.items()):
            if not self._has_position(symbol):
                dust = self._position_qty(symbol)
                self.liquidations.pop(symbol)
                self.ledger.save_liquidation(symbol, None)
                logger.warning("liquidation_complete", extra={"symbol": symbol, "reason": job["reason"], "residual_dust": str(dust), "attempts": job["attempts"]})
                continue
            if self._working_exit(symbol) is not None:
                continue  # an exit is working
            job["attempts"] += 1
            submitted = await self._submit_exit(symbol, job["reason"])
            if not submitted:
                job["last_block"] = self._last_exit_block.get(symbol)
            age = (now - job["since"]).total_seconds()
            if not submitted and age >= self.LIQUIDATION_ESCALATION_SECONDS and not job["escalated"]:
                job["escalated"] = True
                self.ledger.save_liquidation(symbol, job)
                await self.alert(
                    "critical",
                    "liquidation blocked",
                    {"symbol": symbol, "reason": job["reason"], "blocked_by": str(job.get("last_block")), "age_s": int(age), "position": str(self._position_qty(symbol))},
                )

    async def _periodic(self) -> None:
        if self.clock.replay and self.clock._now is None:
            return
        self.ownership.renew_if_due()
        if self._integrity_dirty:
            await self.recover_integrity()
        if not self.checkpoints.healthy:
            await self._recover_checkpoints()
        now_cp = self.clock.now()
        if self.checkpoints.healthy and (self._last_checkpoint_at is None or (now_cp - self._last_checkpoint_at).total_seconds() >= self.cfg.ops.checkpoint_interval_seconds):
            self._last_checkpoint_at = now_cp
            self.checkpoints.on_financial_event("periodic", now_cp.isoformat())
        if self._stops_dirty:
            await self._service_stops()
        await self._equity_check()
        now = self.clock.now()
        if self._last_reconcile_at is None or (now - self._last_reconcile_at).total_seconds() >= self.cfg.ops.reconcile_interval_seconds:
            self._last_reconcile_at = now
            await self.orders.reconcile_open_orders()
            stuck = [o for o in self.orders.open_orders() if (now - o.created_at).total_seconds() > self.STUCK_ORDER_SECONDS]
            for order in stuck:
                await self.alert("critical", "order unresolved", {"client_order_id": order.client_order_id, "status": order.status.value, "age_s": int((now - order.created_at).total_seconds())})
            await self.reconcile()
        await self._drive_liquidations()

    async def full_reconciliation(self) -> dict[str, Any]:
        """The single authority for "the books are provably consistent".

        Used before re-anchoring an unanchored tail, before an operator kill-
        switch reset, and in the final shutdown verification. It checks, with
        the same rules the VOID decision uses:

        * ledger rebuild == in-memory portfolio == venue totals, exactly;
        * venue locked funds == reservations of the ledger's working orders;
        * the venue's complete open-order list == the ledger's working orders
          (each side knows exactly the other's), protective stops included;
        * every position is covered by exactly one working protective stop
          sized to the position (venue-held protection);
        * every venue trade and balance movement since the venue's history
          start is attributed to the ledger with identical terms, and every
          fill the ledger booked since then exists at the venue;
        * nothing held, contradicted or unresolved.
        """
        problems: list[str] = []
        rebuilt = Portfolio(self.instruments.values())
        for asset, amount in self.ledger.deposits():
            rebuilt.deposit(asset, amount)
        for fill in self.ledger.load_fills():
            rebuilt.apply_fill(fill)
        if rebuilt.nonzero_balances() != self.portfolio.nonzero_balances():
            problems.append("in-memory portfolio differs from ledger rebuild")
        now = self.clock.now()
        start = self.venue.history_start or now
        try:
            activity = await self.venue.account_activity(start, now)
        except Exception as exc:
            return {"ok": False, "problems": [f"venue account history unavailable: {type(exc).__name__}: {exc}"]}
        received = self.clock.now()
        view = self._ledger_view()
        history_problems, _ = attribute_history(
            activity, view, self._reservation, start=start, end=now, received=received,
            skew=timedelta(seconds=self.venue.capabilities().max_clock_skew_seconds),
            require_order_history=self.venue.capabilities().order_history_audit,
        )
        problems += history_problems
        venue_trades = {t.trade_id for t in activity.trades}
        missing = [f.fill_id for f in self.ledger.load_fills() if f.timestamp >= start and f.fill_id not in venue_trades]
        if missing:
            problems.append(f"ledger fills absent from venue history: {missing[:5]}")
        in_doubt = sorted(o.client_order_id for o in self.orders.open_orders() if o.status not in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED))
        if in_doubt:
            # Not yet known to the venue or of unknown disposition: it may still
            # be accepted or execute, so the books cannot be proven yet.
            problems.append(f"orders of undetermined venue disposition: {in_doubt[:5]}")
        venue_open = {o.client_order_id for o in activity.open_orders}
        venue_by_id = {o.client_order_id: o for o in activity.open_orders}
        working = {o.client_order_id for o in self.orders.open_orders() if o.status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED)}
        if venue_open != working:
            problems.append(f"open orders differ: venue only {sorted(venue_open - working)[:5]}, ledger only {sorted(working - venue_open)[:5]}")
        if self.venue_durable and self.cfg.entries.venue_stops:
            for symbol in self.instruments:
                qty = self._position_qty(symbol)
                stops = [o for o in self.orders.open_orders(symbol) if o.intent == "protective_stop"]
                if qty > 0 and self._has_position(symbol) and symbol in self.liquidations:
                    # A liquidation obligation is a responsibility, not
                    # protection (IA-EXT-15): the position must be covered by
                    # a verified venue stop or by a working exit for all of it.
                    exits = [o for o in self.orders.open_orders(symbol) if o.intent.startswith("exit:") and o.status in (OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED)]
                    sellable = self.rules[symbol].round_quantity(qty)
                    if len(stops) == 1 and not exits:
                        problems += self._venue_stop_problems(symbol, stops[0], venue_by_id.get(stops[0].client_order_id))
                        if stops[0].remaining_quantity != sellable:
                            problems.append(f"{symbol}: protective stop for {stops[0].remaining_quantity} does not match position {qty}")
                    elif len(exits) == 1 and not stops and exits[0].remaining_quantity == sellable and venue_by_id.get(exits[0].client_order_id) is not None:
                        pass  # the liquidation's exit is working at the venue for the whole position
                    else:
                        problems.append(
                            f"{symbol}: position {qty} under liquidation is covered by {len(stops)} stop(s) and {len(exits)} working exit(s) (need one verified stop or one exit for the whole position)"
                        )
                elif qty > 0 and self._has_position(symbol):
                    if len(stops) != 1:
                        problems.append(f"{symbol}: position {qty} has {len(stops)} working protective stops (need exactly 1)")
                    elif stops[0].quantity - stops[0].filled_quantity != self.rules[symbol].round_quantity(qty):
                        problems.append(f"{symbol}: protective stop for {stops[0].quantity - stops[0].filled_quantity} does not match position {qty}")
                    else:
                        problems += self._venue_stop_problems(symbol, stops[0], venue_by_id.get(stops[0].client_order_id))
                elif stops and not self._has_position(symbol):
                    problems.append(f"{symbol}: protective stop working without a position")
        failed = {s: f["why"] for s, f in self.protection_failures.items() if self._has_position(s)}
        if failed:
            problems.append(f"venue protection failed or unconfirmed: {failed}")
        if self.orders.conflicting_fills:
            problems.append(f"contradictory fill deliveries under investigation: {sorted(self.orders.conflicting_fills)[:5]}")
        if self.orders.identity_conflicts:
            problems.append(f"contradictory exchange order identities under investigation: {sorted(self.orders.identity_conflicts)[:5]}")
        if self.orders.unresolved:
            problems.append(f"unresolved orders: {sorted(self.orders.unresolved)[:5]}")
        return {"ok": not problems, "problems": problems, "as_of": activity.as_of.isoformat()}

    def _venue_stop_problems(self, symbol: str, stop: ManagedOrder, venue: LiveOrderResult | None) -> list[str]:
        """The stop the venue holds must be the protection the ledger intends:
        a sell, at the current protection level, with the ledger's terms."""
        if venue is None:
            return [f"{symbol}: protective stop {stop.client_order_id} not held by the venue"]
        missing = [n for n in ("side", "order_type", "quantity", "trigger_price") if getattr(venue, n) is None]
        if missing:
            return [f"{symbol}: venue does not report the protective stop's {missing}: protection unproven"]
        problems: list[str] = []  # term mismatches are reported by the open-order check
        if venue.side != OrderSide.SELL.value:
            problems.append(f"{symbol}: venue protective stop is a {venue.side}, not a sell")
        protection = self.protections.get(symbol)
        if protection is None or stop.trigger_price != protection.stop:
            problems.append(f"{symbol}: protective stop trigger {stop.trigger_price} is not the protection level {protection.stop if protection else None}")
        return problems

    async def _recover_checkpoints(self) -> None:
        """Anchor the unanchored tail once the books are proven consistent (VG-16)."""
        if self.orders.pending_fills:
            return
        if not (await self.full_reconciliation())["ok"]:
            return
        if self.checkpoints.recover():
            await self.alert("warning", "ledger checkpoint restored - entries re-enabled", {})

    async def reconcile(self, *, engage_on_mismatch: bool = True) -> dict[str, Any]:
        """Ledger-derived balances must equal venue balances exactly."""
        venue = await self.venue.get_account_balances()
        local = self.portfolio.nonzero_balances()
        diff = {a: str(venue.get(a, Decimal("0")) - local.get(a, Decimal("0"))) for a in set(venue) | set(local) if venue.get(a, Decimal("0")) != local.get(a, Decimal("0"))}
        if diff:
            self.metrics["reconcile_mismatches"] += 1
            logger.error("reconcile_mismatch", extra={"diff": diff})
            if engage_on_mismatch and not self.kill_switch.engaged:
                self.kill_switch.engage("ledger/venue balance divergence")
                await self._on_kill("ledger/venue balance divergence")
        return {"status": "matched" if not diff else "mismatch", "diff": diff}

    # ============================================================== shutdown
    async def drain(self, *, timeout_seconds: float = 5.0, max_events: int = 100_000) -> dict[str, int]:
        """Process events already accepted into the queue, bounded in time and
        count. Whatever cannot be processed is counted and discarded
        explicitly (never silently)."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_seconds
        drained = 0
        failed = 0
        while not self.fenced and not self.market.queue.empty() and drained < max_events and loop.time() < deadline:
            batch = await self.market.take(timeout=0)
            if not await self._still_owner():
                break
            for event in batch:
                before = self.event_failures
                if not await self._process_guarded(event):
                    break
                failed += self.event_failures - before
                drained += 1
        discarded = 0
        while not self.market.queue.empty():
            self.market.queue.get_nowait()
            discarded += 1
        log = logger.warning if discarded else logger.info
        log("shutdown_queue_disposition", extra={"drained_events": drained, "failed_events": failed, "discarded_events": discarded})
        return {"drained_events": drained, "failed_events": failed, "discarded_events": discarded}

    async def verify_accounting(self) -> dict[str, Any]:
        """Final verification: the full reconciliation, plus what a clean
        stop additionally requires (no failed events, nothing still working
        except venue-held protective stops, an intact audit chain)."""
        full = await self.full_reconciliation()
        problems: list[str] = list(full["problems"])
        if self.event_failures:
            problems.append(f"{self.event_failures} market event(s) failed processing; safety checks for them are unproven")
        open_orders = [o for o in self.orders.open_orders() if not (self.venue_durable and o.intent == "protective_stop")]
        if open_orders:
            problems.append(f"{len(open_orders)} order(s) still open: " + ", ".join(f"{o.client_order_id}={o.status.value}" for o in open_orders))
        chain = self.ledger.verify_chain()
        if not chain["ok"]:
            problems.extend(f"audit chain: {p}" for p in chain["problems"])
        venue_balances = await self.venue.get_account_balances()
        report = {
            "ok": not problems,
            "problems": problems,
            "ledger": {a: str(v) for a, v in self.portfolio.nonzero_balances().items()},
            "venue": {a: str(v) for a, v in venue_balances.items()},
            "chain_head": chain["head"],
        }
        (logger.info if report["ok"] else logger.error)("final_accounting_verification", extra=report)
        return report

    async def drain_and_shutdown(self, *, timeout_seconds: float = 5.0) -> dict[str, Any]:
        """Deterministic shutdown barrier. Caller must have stopped the feed.

        1. drain queued events (bounded)   2. cancel working orders
        3. optional flatten                4. book any held fills
        5. equity snapshot + reconcile      6. three-way accounting verification
        """
        if not self.fenced:
            try:
                self.ledger.assert_owner()
            except Fenced as exc:
                self._on_fenced(exc)
        if self.fenced:
            return self._fenced_report()
        try:
            return await self._drain_and_shutdown_owned(timeout_seconds)
        except Fenced as exc:
            self._on_fenced(exc)
            if self.fenced:
                return self._fenced_report()
            return self._refused_report(exc)
        except DispatchRefused as exc:
            return self._refused_report(exc)

    def _refused_report(self, exc: Exception) -> dict[str, Any]:
        """Still the owner, but a shutdown request was refused before sending:
        report it truthfully; the lease is kept until it expires."""
        logger.critical("runtime_shutdown_dispatch_refused", extra={"error": str(exc)})
        problem = f"shutdown incomplete: request refused before sending ({exc}); working orders may remain"
        return {"drained_events": 0, "failed_events": 0, "discarded_events": self.market.queue.qsize(), "verification": {"ok": False, "problems": [problem]}}

    def _fenced_report(self) -> dict[str, Any]:
        """Another process owns the ledger: write nothing, send nothing."""
        problem = (
            "fenced: lease expired; this process stopped without writing and must restart to reacquire ownership"
            if self.lease_expired
            else "fenced: ownership passed to another process; this process stopped without writing"
        )
        logger.critical("runtime_shutdown_fenced", extra={"token": self.ownership.token})
        return {"drained_events": 0, "failed_events": 0, "discarded_events": self.market.queue.qsize(), "verification": {"ok": False, "problems": [problem]}}

    async def _drain_and_shutdown_owned(self, timeout_seconds: float) -> dict[str, Any]:
        disposition = await self.drain(timeout_seconds=timeout_seconds)
        if self.fenced:
            raise Fenced("ownership lost while draining")
        self._stopping = True
        logger.info("runtime_shutdown_begin", extra={"open_orders": len(self.orders.open_orders())})
        for order in list(self.orders.open_orders()):
            if self.venue_durable and order.intent == "protective_stop":
                continue  # venue-held stops keep protecting positions while we are down
            await self.orders.cancel(order.client_order_id)
        if self.cfg.ops.flatten_on_shutdown:
            self._stopping = False
            await self.flatten("shutdown")
            self._stopping = True
        # Final protection pass, after every exit was cancelled (an exit
        # placed earlier had taken the stop's reserved base, and cancelling it
        # released that base) and after any flatten: the venue must hold the
        # intended protection for whatever position remains, because no market
        # event will come to converge it. A trailing stop lagging inside the
        # replace throttle is converged too (force). A replacement that is
        # refused keeps the working stop (see _sync_stop).
        if self.cfg.entries.venue_stops and self.venue_durable:
            self._final_protection = True
            try:
                self._stops_dirty.update(s for s in self.instruments if self._has_position(s))
                await self._service_stops(force=True)
            finally:
                self._final_protection = False
        if self.orders.pending_fills:
            await self.orders.retry_pending_fills()
        if self._integrity_dirty:
            self.rebuild_portfolio_from_ledger()
        if self._background:
            await asyncio.gather(*self._background, return_exceptions=True)
        if not self.clock.replay or self.clock._now is not None:
            await self._equity_check(force=True)
        await self.reconcile(engage_on_mismatch=False)
        verification = await self.verify_accounting()
        if self.checkpoints.healthy:
            self.checkpoints.on_financial_event("shutdown", self.clock.now().isoformat() if not self.clock.replay or self.clock._now else "replay")
        if not self.checkpoints.healthy:
            verification["ok"] = False
            verification["problems"].append(f"ledger tail not externally checkpointed: {self.checkpoints.last_error}")
        mine = [d for d in self.ledger.open_dispatches() if d["token"] == self.ownership.token]
        if not mine:
            self.ownership.release()  # clean handover: nothing of ours in flight
        else:
            logger.warning("ownership_not_released", extra={"open_dispatches": [d["dispatch_id"] for d in mine]})
        logger.info("runtime_shutdown_complete", extra={"equity": str(self._last_equity), "verified": verification["ok"]})
        return {**disposition, "verification": verification}

    def end_maintenance(self) -> None:
        """Close an operator session (scripts.resolve_order) without trading or
        cancelling anything: anchor the ledger head and hand over ownership."""
        self.checkpoints.on_financial_event("maintenance", self.clock.now().isoformat())
        if not self.checkpoints.healthy:
            raise RuntimeError(f"maintenance changes could not be checkpointed: {self.checkpoints.last_error}")
        if not [d for d in self.ledger.open_dispatches() if d["token"] == self.ownership.token]:
            self.ownership.release()

    async def shutdown(self) -> dict[str, Any]:
        return await self.drain_and_shutdown(timeout_seconds=0)

    # ================================================================= state
    def state(self) -> dict[str, Any]:
        marks = self._marks()
        positions = {}
        for symbol, p in self.portfolio.positions.items():
            if p.quantity == 0 and p.realized_pnl == 0:
                continue
            prot = self.protections.get(symbol)
            positions[symbol] = {
                "quantity": str(p.quantity),
                "average_cost": _show(p.average_cost),
                "mark": str(marks.get(symbol)) if symbol in marks else None,
                "unrealized_pnl": _show(p.unrealized_pnl(marks[symbol])) if symbol in marks and p.quantity else "0",
                "realized_pnl": _show(p.realized_pnl),
                "fees_quote": _show(p.fees_quote),
                "stop": str(prot.stop) if prot else None,
                "take_profit": str(prot.take_profit) if prot and prot.take_profit else None,
                "venue_stop": (lambda w: {"client_order_id": w.client_order_id, "trigger": str(w.trigger_price), "qty": str(w.quantity), "status": w.status.value} if w else None)(self._working_stop(symbol)),
            }
        return {
            "equity": str(self._last_equity) if self._last_equity is not None else None,
            "balances": {a: str(v) for a, v in self.portfolio.nonzero_balances().items()},
            "positions": positions,
            "kill_switch": {"engaged": self.kill_switch.engaged, "reason": self.kill_switch.reason},
            "risk": {"peak_equity": str(self.limits.state.peak_equity), "day_start_equity": str(self.limits.state.day_start_equity), "day": self.limits.state.day.isoformat()},
            "orders": self.orders.snapshot(),
            "liquidations": {s: {"reason": j["reason"], "since": j["since"].isoformat(), "attempts": j["attempts"], "blocked_by": j.get("last_block"), "escalated": j["escalated"]} for s, j in self.liquidations.items()},
            "protection_failures": {s: {"since": f["since"].isoformat(), "why": f["why"], "ambiguous": bool(f.get("ambiguous"))} for s, f in self.protection_failures.items()},
            "dust": {s: str(p.quantity) for s, p in self.portfolio.positions.items() if p.quantity > 0 and not self._has_position(s)},
            "integrity": {"consistent": self.orders.is_consistent and not self._integrity_dirty, "pending_fills": len(self.orders.pending_fills), "failures": self.orders.integrity_failures},
            "pretrade_rejections": dict(self.gate.rejections),
            "market": self.market.snapshot(),
            "metrics": dict(self.metrics),
        }
