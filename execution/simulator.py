from __future__ import annotations

import itertools
import logging
import uuid
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from data.tick_normalization import OrderBookSnapshot, Tick
from execution.disposition import fill_from_trade
from execution.exchange.base import (
    AccountActivity,
    AssetBalance,
    BalanceMovement,
    ExchangeClient,
    LiveOrderResult,
    VenueCapabilities,
    VenueTrade,
)
from execution.order_state import Fill
from execution.orders import ExchangeRules
from execution.paper_venue_store import PaperVenueStore, StoredOrder
from persistence.ledger import Fenced
from portfolio.accounting import Instrument

logger = logging.getLogger(__name__)

BookProvider = Callable[[str], OrderBookSnapshot | None]
FillSink = Callable[[Fill], Awaitable[Any]]
StateSink = Callable[[LiveOrderResult], Awaitable[Any]]

_ZERO = Decimal("0")
_BPS = Decimal("10000")
# Longest request deadline the paper venue accepts (mirrors Kraken's 60 s).
MAX_REQUEST_DEADLINE_SECONDS = 60.0


@dataclass(frozen=True, slots=True)
class SimulatorConfig:
    maker_fee_bps: Decimal = Decimal("10")
    taker_fee_bps: Decimal = Decimal("10")
    latency_ms: int = 50
    # "received": fee charged in the asset received (Binance/Bybit spot default)
    # "quote": fee always charged in the quote asset
    fee_mode: str = "received"
    # Fraction of trade volume printed at our price level credited against our
    # queue position (1.0 = we see every print at our level).
    queue_participation: Decimal = Decimal("1")
    market_buy_lock_buffer: Decimal = Decimal("0.05")

    def __post_init__(self) -> None:
        if self.maker_fee_bps < 0 or self.taker_fee_bps < 0:
            raise ValueError("fees cannot be negative")
        if self.latency_ms < 0:
            raise ValueError("latency_ms cannot be negative")
        if self.fee_mode not in {"received", "quote"}:
            raise ValueError("fee_mode must be 'received' or 'quote'")
        if not _ZERO < self.queue_participation <= 1:
            raise ValueError("queue_participation must be in (0, 1]")


@dataclass(slots=True)
class _SimOrder:
    client_order_id: str
    exchange_order_id: str
    instrument: Instrument
    side: OrderSide
    order_type: OrderType
    quantity: Decimal
    limit_price: Decimal | None
    tif: TimeInForce
    effective_at: datetime
    trigger_price: Decimal | None = None
    triggered: bool = False
    status: OrderStatus = OrderStatus.ACCEPTED
    filled: Decimal = _ZERO
    notional: Decimal = _ZERO
    fee: Decimal = _ZERO
    fee_asset: str | None = None
    locked: Decimal = _ZERO  # in lock_asset units
    lock_asset: str = ""
    resting: bool = False
    queue_ahead: Decimal = _ZERO
    reason: str | None = None
    fills: int = 0
    created_at: datetime | None = None  # venue time
    updated_at: datetime | None = None  # venue time of the latest state change

    @property
    def remaining(self) -> Decimal:
        return self.quantity - self.filled

    @property
    def active(self) -> bool:
        return self.status in {OrderStatus.ACCEPTED, OrderStatus.PARTIALLY_FILLED}

    @property
    def pending_stop(self) -> bool:
        return self.trigger_price is not None and not self.triggered

    def to_state(self) -> dict[str, Any]:
        return {
            "exchange_order_id": self.exchange_order_id,
            "symbol": self.instrument.symbol,
            "side": self.side.value,
            "order_type": self.order_type.value,
            "quantity": str(self.quantity),
            "limit_price": str(self.limit_price) if self.limit_price is not None else None,
            "tif": self.tif.value,
            "effective_at": self.effective_at.isoformat(),
            "trigger_price": str(self.trigger_price) if self.trigger_price is not None else None,
            "triggered": self.triggered,
            "status": self.status.value,
            "filled": str(self.filled),
            "notional": str(self.notional),
            "fee": str(self.fee),
            "fee_asset": self.fee_asset,
            "locked": str(self.locked),
            "lock_asset": self.lock_asset,
            "resting": self.resting,
            "queue_ahead": str(self.queue_ahead),
            "reason": self.reason,
            "fills": self.fills,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }

    @classmethod
    def from_state(cls, client_order_id: str, instrument: Instrument, s: dict[str, Any]) -> _SimOrder:
        def dec(v: Any) -> Decimal | None:
            return Decimal(v) if v is not None else None

        return cls(
            client_order_id=client_order_id,
            exchange_order_id=s["exchange_order_id"],
            instrument=instrument,
            side=OrderSide(s["side"]),
            order_type=OrderType(s["order_type"]),
            quantity=Decimal(s["quantity"]),
            limit_price=dec(s["limit_price"]),
            tif=TimeInForce(s["tif"]),
            effective_at=datetime.fromisoformat(s["effective_at"]),
            trigger_price=dec(s["trigger_price"]),
            triggered=bool(s["triggered"]),
            status=OrderStatus(s["status"]),
            filled=Decimal(s["filled"]),
            notional=Decimal(s["notional"]),
            fee=Decimal(s["fee"]),
            fee_asset=s["fee_asset"],
            locked=Decimal(s["locked"]),
            lock_asset=s["lock_asset"],
            resting=bool(s["resting"]),
            queue_ahead=Decimal(s["queue_ahead"]),
            reason=s["reason"],
            fills=int(s["fills"]),
            created_at=datetime.fromisoformat(s["created_at"]) if s.get("created_at") else None,
            updated_at=datetime.fromisoformat(s["updated_at"]) if s.get("updated_at") else None,
        )

    def result(self) -> LiveOrderResult:
        return LiveOrderResult(
            status=self.status,
            client_order_id=self.client_order_id,
            exchange_order_id=self.exchange_order_id,
            reason=self.reason,
            filled_quantity=self.filled,
            average_price=self.notional / self.filled if self.filled > 0 else None,
            cumulative_fee=self.fee,
            fee_asset=self.fee_asset,
            side=self.side.value,
            # the venue reports the order as placed: a triggered stop is still a stop order
            order_type=(
                (OrderType.STOP_LIMIT if self.order_type is OrderType.LIMIT else OrderType.STOP_MARKET).value
                if self.triggered else self.order_type.value
            ),
            quantity=self.quantity,
            limit_price=self.limit_price,
            trigger_price=self.trigger_price,
            time_in_force=self.tif.value,
            created_at=self.created_at,
            updated_at=self.updated_at,
        )


class SimulatedExchange(ExchangeClient):
    """Paper venue that fills against the live (or replayed) L2 order book.

    Model:
    * **Latency** – an order becomes eligible ``latency_ms`` after submission
      and executes against the first book whose timestamp is at or after that.
    * **Taking liquidity** – market and marketable limit orders walk the book
      level by level (one fill per level, taker fee). Liquidity consumed is
      remembered until the venue publishes a newer book, so consecutive
      orders cannot reuse the same depth.
    * **Resting orders** – a GTC remainder joins the back of the queue at its
      price (queue ahead = displayed size at that level). Prints at our price
      reduce the queue; once through it, further prints fill us (maker fee).
      Prints through our price, or the opposite side crossing our price,
      fill the remaining quantity at our price.
    * **TIF** – IOC remainder expires; FOK executes only if fully fillable;
      market orders expire any remainder the visible book cannot fill.
    * **Stops** – venue-held, quantity reserved at placement. Triggered by
      the last trade price (sell: print <= trigger; buy: print >= trigger),
      then executed as a GTC limit (stop-limit) or market (stop-market)
      against the current book. A gap through a stop-limit's price leaves
      it resting unfilled, as on a real venue.
    * **Balances** – venue-style free/locked accounting with lot-size, tick,
      min-qty and min-notional validation; insufficient funds reject.
    * **Request deadlines** – a request carrying ``expires_at`` that reaches
      the venue after it (or asks for more than 60 s) is rejected unexecuted.
    * **Venue record** – every state transition (balances, order, trades,
      balance movements) is committed to the venue's own ``store`` before the
      client is notified, so the venue never loses an execution the client
      failed to book, and ``account_activity`` is independent evidence.
    """

    def __init__(
        self,
        instruments: Mapping[str, Instrument],
        rules: Mapping[str, ExchangeRules],
        balances: Mapping[str, Decimal],
        book_provider: BookProvider,
        *,
        config: SimulatorConfig | None = None,
        clock: Callable[[], datetime] | None = None,
        store: PaperVenueStore | None = None,
    ):
        self.instruments = {k.upper(): v for k, v in instruments.items()}
        self.rules = {k.upper(): v for k, v in rules.items()}
        missing = set(self.instruments) - set(self.rules)
        if missing:
            raise ValueError(f"missing exchange rules for {sorted(missing)}")
        self.free: dict[str, Decimal] = defaultdict(lambda: _ZERO, {k.upper(): Decimal(v) for k, v in balances.items()})
        self.locked: dict[str, Decimal] = defaultdict(lambda: _ZERO)
        self.book_provider = book_provider
        self.config = config or SimulatorConfig()
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.orders: dict[str, _SimOrder] = {}
        self.rejections: dict[str, LiveOrderResult] = {}  # requests rejected at intake (order history)
        self._exchange_ids = itertools.count(1)
        # Venue/fill IDs must be unique across process restarts: the ledger
        # deduplicates fills by ID.
        self.session_id = uuid.uuid4().hex[:10]
        self._consumed: dict[tuple[str, str, Decimal], Decimal] = defaultdict(lambda: _ZERO)
        self._consumed_book_key: dict[str, tuple[datetime, int | None]] = {}
        self.fill_sink: FillSink | None = None
        self.state_sink: StateSink | None = None
        # The venue's own record (VG-02 evidence). Always kept in memory; made
        # durable by ``store`` so it survives restarts of the trading process.
        self.store = store
        self.fenced = False  # another matching engine owns the venue record
        self.trades: list[VenueTrade] = []
        self.movements: list[BalanceMovement] = []
        self.history_start: datetime | None = None  # set by start_fresh / load / migrate_from_ledger

    # =============================================================== API
    def capabilities(self) -> VenueCapabilities:
        # The paper venue shares the runtime clock (no skew) and commits its
        # record before notifying, so executions are visible immediately.
        return VenueCapabilities(
            venue="paper",
            enforces_request_deadline=True,
            max_request_deadline_seconds=MAX_REQUEST_DEADLINE_SECONDS,
            activity_audit=True,
            history_visibility_seconds=0.0,
            history_retention_seconds=None,
            max_clock_skew_seconds=0.0,
            order_history_audit=True,
            # SIMULATED by construction: this process is the venue, commits its
            # record before notifying and shares the runtime clock.
            finality_evidence="SIMULATED: in-process paper venue (finality by construction)",
        )

    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str, *, expires_at: datetime | None = None
    ) -> LiveOrderResult:
        return await self._place(symbol, side, quantity, None, client_order_id, OrderType.MARKET, TimeInForce.IOC, expires_at=expires_at)

    async def place_limit_order(
        self,
        symbol: str,
        side: str,
        quantity: str,
        price: str,
        client_order_id: str,
        time_in_force: str = "GTC",
        *,
        expires_at: datetime | None = None,
    ) -> LiveOrderResult:
        try:
            tif = TimeInForce(time_in_force.upper())
        except ValueError:
            self._require_writer()
            if client_order_id in self.orders:
                return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="duplicate client order id")
            return self._reject_intake(client_order_id, symbol.upper(), f"unsupported time in force {time_in_force}", self.clock())
        return await self._place(symbol, side, quantity, price, client_order_id, OrderType.LIMIT, tif, expires_at=expires_at)

    async def place_stop_order(
        self,
        symbol: str,
        side: str,
        quantity: str,
        trigger_price: str,
        client_order_id: str,
        limit_price: str | None = None,
        *,
        expires_at: datetime | None = None,
    ) -> LiveOrderResult:
        order_type = OrderType.STOP_LIMIT if limit_price is not None else OrderType.STOP_MARKET
        # A venue-held stop rests until triggered (GTC); once triggered a
        # stop-market executes as a market order (remainder expires) by type.
        tif = TimeInForce.GTC
        return await self._place(symbol, side, quantity, limit_price, client_order_id, order_type, tif, trigger_text=trigger_price, expires_at=expires_at)

    async def cancel_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        self._require_writer()
        order = self.orders.get(client_order_id)
        if order is None:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order_not_found")
        if order.active:
            order.status = OrderStatus.CANCELED
            order.reason = "canceled by client"
            self._release(order)
            self._journal(order)
        return order.result()

    async def get_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        order = self.orders.get(client_order_id)
        if order is None:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order_not_found")
        return order.result()

    async def get_exchange_info(self) -> dict[str, Any]:
        return {
            "symbols": [
                {
                    "symbol": s,
                    "status": "TRADING",
                    "baseAsset": i.base,
                    "quoteAsset": i.quote,
                    "filters": [
                        {"filterType": "LOT_SIZE", "stepSize": str(self.rules[s].quantity_step), "minQty": str(self.rules[s].minimum_quantity)},
                        {"filterType": "NOTIONAL", "minNotional": str(self.rules[s].minimum_notional)},
                        {"filterType": "PRICE_FILTER", "tickSize": str(self.rules[s].tick_size)},
                    ],
                }
                for s, i in self.instruments.items()
            ]
        }

    async def get_account_balances(self) -> dict[str, Decimal]:
        assets = set(self.free) | set(self.locked)
        totals = {a: self.free[a] + self.locked[a] for a in assets}
        return {a: v for a, v in totals.items() if v != 0}

    async def get_balance_detail(self) -> dict[str, AssetBalance]:
        assets = set(self.free) | set(self.locked)
        return {
            a: AssetBalance(a, self.free[a], self.locked[a])
            for a in assets
            if self.free[a] + self.locked[a] != 0 or self.locked[a] != 0
        }

    async def account_activity(self, start: datetime, end: datetime) -> AccountActivity:
        """The venue's own record for ``[start, end]``: complete by
        construction (single page, nothing evicted since ``history_start``)."""
        if self.history_start is None:
            raise RuntimeError("paper venue not started (start_fresh, load or migrate_from_ledger)")
        return AccountActivity(
            start=start,
            end=end,
            complete=True,
            pages=1,
            history_start=self.history_start,
            trades=tuple(t for t in self.trades if start <= t.timestamp <= end),
            movements=tuple(m for m in self.movements if start <= m.timestamp <= end),
            open_orders=tuple(o.result() for o in self.orders.values() if o.active),
            open_orders_complete=True,
            balances=await self.get_balance_detail(),
            as_of=self.clock(),
            order_history=self.order_history(start, end),
            order_history_complete=True,
        )

    def free_balance(self, asset: str) -> Decimal:
        return self.free[asset.upper()]

    # ============================================================ intake
    async def _place(
        self,
        symbol: str,
        side_text: str,
        quantity_text: str,
        price_text: str | None,
        client_order_id: str,
        order_type: OrderType,
        tif: TimeInForce,
        *,
        trigger_text: str | None = None,
        expires_at: datetime | None = None,
    ) -> LiveOrderResult:
        self._require_writer()
        symbol = symbol.upper()
        received = self.clock()
        if client_order_id in self.orders:
            # Not a new order: the existing record stands untouched, whatever
            # else is wrong with this request (late, malformed).
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="duplicate client order id")
        if expires_at is not None:
            if received > expires_at:
                return self._reject_intake(client_order_id, symbol, "request deadline passed before the venue received it", received)
            if (expires_at - received).total_seconds() > MAX_REQUEST_DEADLINE_SECONDS:
                return self._reject_intake(client_order_id, symbol, "request deadline beyond venue maximum", received)
        instrument = self.instruments.get(symbol)
        if instrument is None:
            return self._reject_intake(client_order_id, symbol, f"unknown symbol {symbol}", received)
        rules = self.rules[symbol]
        try:
            side = OrderSide(side_text.lower())
            quantity = Decimal(quantity_text)
            limit = Decimal(price_text) if price_text is not None else None
            trigger = Decimal(trigger_text) if trigger_text is not None else None
        except Exception:
            return self._reject_intake(client_order_id, symbol, "malformed order parameters", received)
        reject = self._validate(rules, quantity, limit, order_type, trigger, side)
        if reject:
            return self._reject_intake(client_order_id, symbol, reject, received)

        now = received
        order = _SimOrder(
            client_order_id=client_order_id,
            exchange_order_id=f"sim-{self.session_id}-{next(self._exchange_ids)}",
            instrument=instrument,
            side=side,
            order_type=order_type,
            quantity=quantity,
            limit_price=limit,
            tif=tif,
            effective_at=now + timedelta(milliseconds=self.config.latency_ms),
            trigger_price=trigger,
            created_at=received,
        )
        lock_reject = self._lock(order)
        if lock_reject:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=lock_reject)
        self.orders[client_order_id] = order
        logger.debug("sim_order_accepted", extra={"client_order_id": client_order_id, "effective_at": order.effective_at.isoformat()})
        self._journal(order)
        if self.config.latency_ms == 0 and not order.pending_stop:
            await self._activate(order, self.book_provider(symbol), notify=False)
        return order.result()

    @staticmethod
    def _validate(
        rules: ExchangeRules,
        quantity: Decimal,
        limit: Decimal | None,
        order_type: OrderType,
        trigger: Decimal | None = None,
        side: OrderSide | None = None,
    ) -> str | None:
        if quantity <= 0:
            return "quantity must be positive"
        if quantity < rules.minimum_quantity:
            return "LOT_SIZE: quantity below minimum"
        if not rules.quantity_on_step(quantity):
            return "LOT_SIZE: quantity not a multiple of step size"
        if order_type in (OrderType.STOP_LIMIT, OrderType.STOP_MARKET):
            if trigger is None or trigger <= 0 or not rules.price_on_tick(trigger):
                return "PRICE_FILTER: trigger price invalid or not on tick"
            if quantity * trigger < rules.minimum_notional:
                return "NOTIONAL: order value below minimum"
            if order_type is OrderType.STOP_MARKET and side is OrderSide.BUY:
                return "buy stop-market orders are not supported"
            if order_type is OrderType.STOP_MARKET:
                return None
        if order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT):
            if limit is None or limit <= 0:
                return "limit price must be positive"
            if not rules.price_on_tick(limit):
                return "PRICE_FILTER: price not a multiple of tick size"
            if quantity * limit < rules.minimum_notional:
                return "NOTIONAL: order value below minimum"
        return None

    def _lock(self, order: _SimOrder) -> str | None:
        base, quote = order.instrument.base, order.instrument.quote
        if order.side is OrderSide.SELL:
            amount, asset = order.quantity, base
        elif order.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT):
            assert order.limit_price is not None
            amount, asset = order.quantity * order.limit_price, quote
            if self.config.fee_mode == "quote":
                amount *= 1 + self.config.taker_fee_bps / _BPS
        else:
            book = self.book_provider(order.instrument.symbol)
            if book is None or not book.asks:
                return "no market data available for market order"
            estimate = self._sweep_cost(book.asks, order.quantity)
            if estimate is None:
                estimate = order.quantity * book.asks[-1].price
            amount = estimate * (1 + self.config.market_buy_lock_buffer)
            if self.config.fee_mode == "quote":
                amount *= 1 + self.config.taker_fee_bps / _BPS
            amount = min(amount, self.free[quote])
            asset = quote
            if amount <= 0:
                return "insufficient balance"
        if self.free[asset] < amount:
            return "insufficient balance"
        self.free[asset] -= amount
        self.locked[asset] += amount
        order.locked = amount
        order.lock_asset = asset
        return None

    @staticmethod
    def _sweep_cost(levels: tuple[Any, ...], quantity: Decimal) -> Decimal | None:
        remaining, cost = quantity, _ZERO
        for level in levels:
            take = min(remaining, level.size)
            cost += take * level.price
            remaining -= take
            if remaining == 0:
                return cost
        return None

    def _release(self, order: _SimOrder) -> None:
        if order.locked > 0:
            self.locked[order.lock_asset] -= order.locked
            self.free[order.lock_asset] += order.locked
            order.locked = _ZERO

    # ======================================================== event input
    def _require_writer(self) -> None:
        if self.fenced:
            raise Fenced("paper venue is owned by another matching engine")

    async def on_book(self, book: OrderBookSnapshot) -> None:
        """Advance the simulation on a new venue book (call for every book)."""
        self._require_writer()
        symbol = book.symbol
        key = (book.timestamp, book.last_update_id)
        if self._consumed_book_key.get(symbol) != key:
            self._consumed_book_key[symbol] = key
            for consumed_key in [k for k in self._consumed if k[0] == symbol]:
                del self._consumed[consumed_key]
        for order in [o for o in self.orders.values() if o.instrument.symbol == symbol and o.active and not o.pending_stop]:
            if not order.resting:
                if book.timestamp >= order.effective_at:
                    await self._activate(order, book)
            else:
                await self._check_cross(order, book)

    async def on_trade(self, tick: Tick) -> None:
        self._require_writer()
        # Orders whose latency has elapsed reach the matching engine even if
        # no new book was published: activate them against the current book.
        for order in [o for o in self.orders.values() if o.instrument.symbol == tick.symbol and o.active and o.pending_stop]:
            if tick.timestamp < order.effective_at:
                continue
            assert order.trigger_price is not None
            hit = tick.price <= order.trigger_price if order.side is OrderSide.SELL else tick.price >= order.trigger_price
            if hit:
                await self._trigger(order, tick)
        for order in [o for o in self.orders.values() if o.instrument.symbol == tick.symbol and o.active and not o.resting and not o.pending_stop]:
            if tick.timestamp >= order.effective_at:
                await self._activate(order, self.book_provider(tick.symbol))
        for order in [o for o in self.orders.values() if o.instrument.symbol == tick.symbol and o.active and o.resting]:
            if tick.timestamp < order.effective_at:
                continue
            await self._trade_against_resting(order, tick)

    async def _trigger(self, order: _SimOrder, tick: Tick) -> None:
        order.triggered = True
        order.order_type = OrderType.LIMIT if order.order_type is OrderType.STOP_LIMIT else OrderType.MARKET
        order.effective_at = tick.timestamp
        logger.info("sim_stop_triggered", extra={"client_order_id": order.client_order_id, "trigger": str(order.trigger_price), "print": str(tick.price)})
        self._journal(order)
        await self._activate(order, self.book_provider(order.instrument.symbol))

    # ========================================================= matching
    async def _activate(self, order: _SimOrder, book: OrderBookSnapshot | None, *, notify: bool = True) -> None:
        if book is None:
            if order.order_type is OrderType.MARKET:
                await self._finish(order, OrderStatus.EXPIRED, "no order book at execution time", notify)
            return  # limit order waits for a book
        levels = book.asks if order.side is OrderSide.BUY else book.bids
        crossing = [lvl for lvl in levels if self._crosses(order, lvl.price)]
        if order.tif is TimeInForce.FOK:
            available = sum((self._available(order, lvl) for lvl in crossing), _ZERO)
            if available < order.quantity:
                await self._finish(order, OrderStatus.EXPIRED, "FOK not fully fillable", notify)
                return
        for level in crossing:
            if order.remaining <= 0:
                break
            take = min(order.remaining, self._available(order, level))
            take = self._affordable(order, take, level.price)
            if take <= 0:
                continue
            self._consumed[(order.instrument.symbol, order.side.value, level.price)] += take
            await self._fill(order, take, level.price, "taker", book.timestamp)
        if order.remaining == 0:
            await self._finish(order, OrderStatus.FILLED, None, notify)
        elif order.order_type is OrderType.MARKET or order.tif is TimeInForce.IOC:
            reason = "insufficient visible liquidity" if order.order_type is OrderType.MARKET else "IOC remainder expired"
            await self._finish(order, OrderStatus.EXPIRED, reason, notify)
        else:
            order.resting = True
            same_side = book.bids if order.side is OrderSide.BUY else book.asks
            order.queue_ahead = next((lvl.size for lvl in same_side if lvl.price == order.limit_price), _ZERO)
            self._journal(order)
            if notify:
                await self._notify(order)

    def _crosses(self, order: _SimOrder, price: Decimal) -> bool:
        if order.order_type is OrderType.MARKET:
            return True
        assert order.limit_price is not None
        return price <= order.limit_price if order.side is OrderSide.BUY else price >= order.limit_price

    def _available(self, order: _SimOrder, level: Any) -> Decimal:
        consumed = self._consumed[(order.instrument.symbol, order.side.value, level.price)]
        return max(_ZERO, level.size - consumed)

    def _affordable(self, order: _SimOrder, quantity: Decimal, price: Decimal) -> Decimal:
        """Cap a market buy by its locked quote (venue rejects the excess)."""
        if order.side is OrderSide.SELL or order.order_type is OrderType.LIMIT:
            return quantity
        fee_factor = 1 + self.config.taker_fee_bps / _BPS if self.config.fee_mode == "quote" else Decimal("1")
        max_qty = self.rules[order.instrument.symbol].round_quantity(order.locked / (price * fee_factor))
        return min(quantity, max_qty)

    async def _check_cross(self, order: _SimOrder, book: OrderBookSnapshot) -> None:
        """Opposite side traded through our resting price: we were matched."""
        assert order.limit_price is not None
        levels = book.asks if order.side is OrderSide.BUY else book.bids
        crossing = sum((lvl.size for lvl in levels if self._crosses(order, lvl.price)), _ZERO)
        if crossing <= 0:
            return
        take = min(order.remaining, crossing)
        await self._fill(order, take, order.limit_price, "maker", book.timestamp)
        if order.remaining == 0:
            await self._finish(order, OrderStatus.FILLED, None, True)
        else:
            await self._notify(order)

    async def _trade_against_resting(self, order: _SimOrder, tick: Tick) -> None:
        assert order.limit_price is not None
        through = tick.price < order.limit_price if order.side is OrderSide.BUY else tick.price > order.limit_price
        at_level = tick.price == order.limit_price
        if not (through or at_level):
            return
        # Only prints where the aggressor hit our side can fill us.
        aggressor_hits_us = tick.side == ("sell" if order.side is OrderSide.BUY else "buy") or tick.side == "unknown"
        if not aggressor_hits_us:
            return
        size = tick.size * self.config.queue_participation
        if at_level and not through:
            if order.queue_ahead >= size:
                order.queue_ahead -= size
                return
            size -= order.queue_ahead
            order.queue_ahead = _ZERO
        take = self.rules[order.instrument.symbol].round_quantity(min(order.remaining, size))
        if take <= 0:
            return
        await self._fill(order, take, order.limit_price, "maker", tick.timestamp)
        if order.remaining == 0:
            await self._finish(order, OrderStatus.FILLED, None, True)
        else:
            await self._notify(order)

    async def _fill(self, order: _SimOrder, quantity: Decimal, price: Decimal, liquidity: str, market_at: datetime) -> None:
        """``market_at`` is the market-data time that triggered the match (logged);
        the venue's own record is stamped with venue time."""
        base, quote = order.instrument.base, order.instrument.quote
        rate = (self.config.taker_fee_bps if liquidity == "taker" else self.config.maker_fee_bps) / _BPS
        notional = quantity * price
        if self.config.fee_mode == "quote":
            fee, fee_asset = notional * rate, quote
        elif order.side is OrderSide.BUY:
            fee, fee_asset = quantity * rate, base
        else:
            fee, fee_asset = notional * rate, quote

        if order.side is OrderSide.BUY:
            spend = notional + (fee if fee_asset == quote else _ZERO)
            if spend > order.locked:
                raise RuntimeError(f"simulator invariant: buy spend {spend} exceeds lock {order.locked}")
            order.locked -= spend
            self.locked[quote] -= spend
            self.free[base] += quantity - (fee if fee_asset == base else _ZERO)
        else:
            order.locked -= quantity
            self.locked[base] -= quantity
            self.free[quote] += notional - (fee if fee_asset == quote else _ZERO)
            if fee_asset == base:
                self.free[base] -= fee

        order.filled += quantity
        order.notional += notional
        order.fee += fee
        order.fee_asset = fee_asset
        order.fills += 1
        order.status = OrderStatus.FILLED if order.remaining == 0 else OrderStatus.PARTIALLY_FILLED
        # Venue records carry the venue's clock (match time), not the market
        # data timestamp that drove the match: evidence windows are in venue time.
        at = self.clock()
        logger.debug("sim_fill", extra={"client_order_id": order.client_order_id, "market_at": market_at.isoformat(), "venue_at": at.isoformat()})
        trade = VenueTrade(
            trade_id=f"{order.exchange_order_id}-{order.fills}",
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            symbol=order.instrument.symbol,
            side=order.side,
            quantity=quantity,
            price=price,
            fee=fee,
            fee_asset=fee_asset,
            liquidity=liquidity,
            timestamp=at,
        )
        received_asset, paid_asset = (base, quote) if order.side is OrderSide.BUY else (quote, base)
        received_amount, paid_amount = (quantity, notional) if order.side is OrderSide.BUY else (notional, quantity)
        legs = [
            BalanceMovement(f"{trade.trade_id}:trade:{paid_asset}", paid_asset, -paid_amount, "trade", trade.trade_id, at),
            BalanceMovement(f"{trade.trade_id}:trade:{received_asset}", received_asset, received_amount, "trade", trade.trade_id, at),
        ]
        if fee > 0:
            legs.append(BalanceMovement(f"{trade.trade_id}:fee:{fee_asset}", fee_asset, -fee, "fee", trade.trade_id, at))
        # The venue's record is committed before the client hears of the fill.
        self._journal(order, trades=(trade,), movements=legs)
        if self.fill_sink is not None:
            await self.fill_sink(fill_from_trade(trade))

    async def _finish(self, order: _SimOrder, status: OrderStatus, reason: str | None, notify: bool) -> None:
        order.status = status
        order.reason = reason
        order.resting = False
        self._release(order)
        self._journal(order)
        if notify:
            await self._notify(order)

    async def _notify(self, order: _SimOrder) -> None:
        if self.state_sink is not None:
            await self.state_sink(order.result())

    def _reject_intake(self, client_order_id: str, symbol: str, reason: str, at: datetime) -> LiveOrderResult:
        """A request the venue received and rejected is part of its order
        history (a disposition, not an absence)."""
        if client_order_id in self.orders:  # never overwrite an order's record (defensive: callers check first)
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="duplicate client order id")
        result = LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=reason, filled_quantity=_ZERO, created_at=at, updated_at=at)
        self.rejections[client_order_id] = result
        if self.store is not None:
            state = {"intake_rejected": True, "reason": reason, "created_at": at.isoformat(), "updated_at": at.isoformat()}
            try:
                self.store.commit(balances={}, orders=[StoredOrder(client_order_id, f"rejected-{client_order_id}", symbol or "?", False, state)])
            except Fenced:
                self.fenced = True
                raise
        return result

    def order_history(self, start: datetime, end: datetime) -> tuple[LiveOrderResult, ...]:
        """Every order created or changed in [start, end], terminal included."""
        records = [o.result() for o in self.orders.values() if o.updated_at is not None and start <= o.updated_at <= end]
        records += [r for r in self.rejections.values() if r.updated_at is not None and start <= r.updated_at <= end and r.client_order_id not in self.orders]
        return tuple(sorted(records, key=lambda r: (r.updated_at, r.client_order_id)))

    # ======================================================== durability
    def _journal(self, order: _SimOrder | None, *, trades: tuple[VenueTrade, ...] = (), movements: list[BalanceMovement] | tuple[BalanceMovement, ...] = ()) -> None:
        """Record one venue state transition: durable store first, then the
        in-memory history that ``account_activity`` serves. A commit refused
        because another writer owns the store stops this venue for good."""
        if order is not None:
            order.updated_at = self.clock()
            if order.created_at is None:
                order.created_at = order.updated_at
        if self.store is not None:
            orders = []
            if order is not None:
                orders.append(StoredOrder(order.client_order_id, order.exchange_order_id, order.instrument.symbol, order.active, order.to_state()))
            assets = set(self.free) | set(self.locked)
            try:
                self.store.commit(
                    balances={a: (self.free[a], self.locked[a]) for a in assets},
                    orders=orders,
                    trades=trades,
                    movements=movements,
                )
            except Fenced:
                self.fenced = True
                raise
        self.trades.extend(trades)
        self.movements.extend(movements)

    def start_fresh(self, at: datetime) -> None:
        """Open a new paper account whose history begins at ``at``."""
        self.history_start = at
        if self.store is not None:
            self.store.initialize(at, "fresh")
        self._journal(None)

    def fund(self, asset: str, amount: Decimal, reference: str, at: datetime) -> bool:
        """Credit capital to the paper account once per ``reference``."""
        asset = asset.upper()
        movement_id = f"deposit:{reference}"
        if any(m.movement_id == movement_id for m in self.movements):
            return False
        self.free[asset] += amount
        self._journal(None, movements=(BalanceMovement(movement_id, asset, amount, "deposit", reference, at),))
        return True

    def load(self) -> list[str]:
        """Restore the venue from its own store after a restart.

        Orders that were in flight (accepted, not yet matched, not resting,
        not a pending stop) are expired by the venue, as their execution
        window passed while it was down. Returns their client order IDs.
        """
        if self.store is None:
            raise RuntimeError("paper venue has no store to load from")
        self.free = defaultdict(lambda: _ZERO)
        self.locked = defaultdict(lambda: _ZERO)
        for asset, (free, locked) in self.store.load_balances().items():
            self.free[asset], self.locked[asset] = free, locked
        self.orders.clear()
        self.rejections.clear()
        for stored in self.store.load_orders():
            if stored.state.get("intake_rejected"):
                at = datetime.fromisoformat(stored.state["updated_at"])
                self.rejections[stored.client_order_id] = LiveOrderResult(
                    OrderStatus.REJECTED, stored.client_order_id, reason=stored.state["reason"], filled_quantity=_ZERO, created_at=at, updated_at=at
                )
                continue
            instrument = self.instruments.get(stored.symbol)
            if instrument is None:
                raise RuntimeError(f"paper venue holds order {stored.client_order_id} for unconfigured symbol {stored.symbol}")
            order = _SimOrder.from_state(stored.client_order_id, instrument, stored.state)
            if order.created_at is None:  # stored before venue timestamps were kept
                order.created_at = order.updated_at = order.effective_at
            self.orders[stored.client_order_id] = order
        self.trades = self.store.load_trades()
        self.movements = self.store.load_movements()
        self.history_start = self.store.history_start
        expired = []
        for order in [o for o in self.orders.values() if o.active and not o.resting and not o.pending_stop]:
            order.status = OrderStatus.EXPIRED
            order.reason = "in flight when the venue restarted: expired unexecuted"
            self._release(order)
            self._journal(order)
            expired.append(order.client_order_id)
        self._check_reservations()
        logger.info("paper_venue_loaded", extra={"orders": len(self.orders), "active": sum(o.active for o in self.orders.values()), "trades": len(self.trades), "expired_in_flight": expired})
        return expired

    def _check_reservations(self) -> None:
        """Locked balances must equal the reservations of active orders."""
        held: dict[str, Decimal] = defaultdict(lambda: _ZERO)
        for o in self.orders.values():
            if o.active and o.locked > 0:
                held[o.lock_asset] += o.locked
        for asset in set(held) | {a for a, v in self.locked.items() if v != 0}:
            if self.locked[asset] != held[asset]:
                raise RuntimeError(f"paper venue store inconsistent: locked {self.locked[asset]} {asset} but active orders hold {held[asset]}")

    def migrate_from_ledger(
        self,
        totals: Mapping[str, Decimal],
        open_orders: list[Any],
        fills: list[Fill],
        venue_states: Mapping[str, dict[str, Any]],
        at: datetime,
    ) -> list[str]:
        """One-time creation of the venue store from a pre-Phase-I-A ledger,
        whose paper venue state lived inside the ledger. Balances come from
        the ledger; resting orders and pending stops from their saved venue
        state. Venue history before ``at`` does not exist, so evidence windows
        that start earlier cannot be proven complete. Returns client order IDs
        that were not working at the venue (in flight or unknown to it)."""
        self.free = defaultdict(lambda: _ZERO, {k.upper(): Decimal(v) for k, v in totals.items()})
        self.locked = defaultdict(lambda: _ZERO)
        self.orders.clear()
        by_order: dict[str, list[Fill]] = defaultdict(list)
        for fill in fills:
            by_order[fill.client_order_id].append(fill)
        not_working: list[str] = []
        migrated: list[_SimOrder] = []
        closed: list[_SimOrder] = []
        for managed in open_orders:
            state = venue_states.get(managed.client_order_id)
            instrument = self.instruments.get(managed.symbol)
            if instrument is None:
                raise RuntimeError(f"cannot migrate order {managed.client_order_id}: symbol {managed.symbol} not configured")
            working = state is not None and (bool(state["resting"]) or (managed.trigger_price is not None and not bool(state["triggered"])))
            if not working:
                # The legacy paper venue lived in the ledger, so its absence of
                # a working record is that venue's own verdict (Rev.2.3 rules).
                if state is not None:
                    status, reason = OrderStatus.EXPIRED, "legacy paper venue: in-flight IOC/market expired across restart"
                elif managed.status in (OrderStatus.PENDING, OrderStatus.UNKNOWN) and managed.filled_quantity == 0:
                    status, reason = OrderStatus.REJECTED, "legacy paper venue: never acknowledged before migration"
                else:
                    status, reason = OrderStatus.EXPIRED, "legacy paper venue: closed before migration (terminal state not yet recorded)"
                record = _SimOrder(
                    client_order_id=managed.client_order_id,
                    exchange_order_id=(state or {}).get("exchange_order_id") or f"legacy-{managed.client_order_id}",
                    instrument=instrument,
                    side=managed.side,
                    order_type=managed.order_type,
                    quantity=managed.quantity,
                    limit_price=managed.limit_price,
                    tif=managed.time_in_force,
                    effective_at=at,
                    trigger_price=managed.trigger_price,
                    status=status,
                    filled=managed.filled_quantity,
                    reason=reason,
                )
                self.orders[record.client_order_id] = record
                closed.append(record)
                not_working.append(managed.client_order_id)
                continue
            assert state is not None
            resting, triggered = bool(state["resting"]), bool(state["triggered"])
            order_fills = by_order.get(managed.client_order_id, [])
            order = _SimOrder(
                client_order_id=managed.client_order_id,
                exchange_order_id=state["exchange_order_id"],
                instrument=instrument,
                side=managed.side,
                order_type=OrderType(state["order_type"]),
                quantity=managed.quantity,
                limit_price=managed.limit_price,
                tif=managed.time_in_force,
                effective_at=datetime.fromisoformat(state["effective_at"]),
                trigger_price=managed.trigger_price,
                triggered=triggered,
                status=OrderStatus.PARTIALLY_FILLED if managed.filled_quantity > 0 else OrderStatus.ACCEPTED,
                filled=managed.filled_quantity,
                notional=sum((f.quantity * f.price for f in order_fills), _ZERO),
                fee=sum((f.fee for f in order_fills), _ZERO),
                fee_asset=order_fills[-1].fee_asset if order_fills else None,
                resting=resting,
                queue_ahead=Decimal(state["queue_ahead"]),
                fills=int(state.get("fills", 0)),
            )
            if order.side is OrderSide.SELL:
                asset, amount = instrument.base, order.remaining
            else:
                assert order.limit_price is not None
                factor = 1 + self.config.taker_fee_bps / _BPS if self.config.fee_mode == "quote" else Decimal("1")
                spent = sum((f.quantity * f.price + (f.fee if f.fee_asset == instrument.quote else _ZERO) for f in order_fills), _ZERO)
                asset, amount = instrument.quote, order.quantity * order.limit_price * factor - spent
            if amount < 0 or self.free[asset] < amount:
                raise RuntimeError(f"cannot migrate reservation for {order.client_order_id}: needs {amount} {asset}, free {self.free[asset]}")
            self.free[asset] -= amount
            self.locked[asset] += amount
            order.locked, order.lock_asset = amount, asset
            self.orders[order.client_order_id] = order
            migrated.append(order)
        opening = tuple(
            BalanceMovement(f"migration-opening-balance:{asset}", asset, amount, "adjustment", "migration-opening-balance", at)
            for asset, amount in sorted(totals.items())
            if amount != 0
        )
        self.history_start = at
        for o in migrated + closed:
            o.created_at = o.updated_at = at  # the venue's record of these orders begins at migration
        if self.store is not None:
            # One transaction: the venue is fully migrated or not created at all.
            assets = set(self.free) | set(self.locked)
            try:
                self.store.commit(
                    balances={a: (self.free[a], self.locked[a]) for a in assets},
                    orders=[StoredOrder(o.client_order_id, o.exchange_order_id, o.instrument.symbol, o.active, o.to_state()) for o in migrated + closed],
                    movements=opening,
                    initialize=(at, "migrated-from-ledger"),
                )
            except Fenced:
                self.fenced = True
                raise
        self.movements.extend(opening)
        logger.warning("paper_venue_migrated_from_ledger", extra={"working_orders": len(migrated), "not_working": not_working, "history_start": at.isoformat()})
        return not_working

