from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from core.constants import OrderSide
from data.tick_normalization import OrderBookSnapshot
from execution.orders import ExchangeRules
from risk.kill_switch import KillSwitch

_BPS = Decimal("10000")


@dataclass(frozen=True, slots=True)
class OrderRequest:
    symbol: str
    side: OrderSide
    quantity: Decimal
    limit_price: Decimal | None
    reduces_exposure: bool
    trigger_price: Decimal | None = None  # set for venue-held conditional (stop) orders

    @property
    def conditional(self) -> bool:
        return self.trigger_price is not None


@dataclass(frozen=True, slots=True)
class PreTradeLimits:
    max_order_notional: Decimal
    max_gross_exposure_fraction: Decimal
    max_spread_bps: Decimal
    max_book_age_seconds: Decimal
    price_band_bps: Decimal
    max_open_orders_per_symbol: int
    max_orders_per_minute: int


@dataclass(frozen=True, slots=True)
class PreTradeContext:
    now: datetime
    book: OrderBookSnapshot | None
    book_age_seconds: float | None
    equity: Decimal
    gross_exposure: Decimal
    free_quote: Decimal
    position_quantity: Decimal
    open_orders_for_symbol: int
    rules: ExchangeRules


class PreTradeRiskGate:
    """Hard checks every order must pass before reaching the venue.

    Exposure-reducing orders (exits) bypass the kill switch, exposure and
    notional caps, so a halted system can still flatten, but are still held
    to market-data integrity and price-band checks.
    """

    def __init__(self, limits: PreTradeLimits, kill_switch: KillSwitch):
        self.limits = limits
        self.kill_switch = kill_switch
        self._recent: deque[datetime] = deque()
        self.rejections: dict[str, int] = {}

    def check(self, request: OrderRequest, ctx: PreTradeContext) -> tuple[bool, str | None]:
        reason = self._evaluate(request, ctx)
        if reason is not None:
            key = reason.split(":")[0]
            self.rejections[key] = self.rejections.get(key, 0) + 1
            return False, reason
        self._recent.append(ctx.now)
        return True, None

    def _evaluate(self, request: OrderRequest, ctx: PreTradeContext) -> str | None:
        lim = self.limits
        if not request.reduces_exposure and not self.kill_switch.permits_trading():
            return f"kill_switch: {self.kill_switch.reason}"
        if ctx.book is None or not ctx.book.bids or not ctx.book.asks:
            return "market_data: no synchronized order book"
        if ctx.book_age_seconds is None or Decimal(str(ctx.book_age_seconds)) > lim.max_book_age_seconds:
            return f"market_data: book stale ({ctx.book_age_seconds}s)"
        bid, ask = ctx.book.bids[0].price, ctx.book.asks[0].price
        mid = (bid + ask) / 2
        spread_bps = (ask - bid) / mid * _BPS
        if not request.reduces_exposure and spread_bps > lim.max_spread_bps:
            return f"spread: {spread_bps:.1f}bps > {lim.max_spread_bps}bps"
        if request.quantity <= 0 or not ctx.rules.quantity_on_step(request.quantity):
            return "lot_size: quantity not on step"
        if request.quantity < ctx.rules.minimum_quantity:
            return "lot_size: below minimum quantity"
        if request.conditional:
            assert request.trigger_price is not None
            if not ctx.rules.price_on_tick(request.trigger_price):
                return "price_filter: trigger not on tick"
            if request.limit_price is not None and not ctx.rules.price_on_tick(request.limit_price):
                return "price_filter: limit not on tick"
            # A sell stop must sit below the market, else it triggers at once.
            if request.side is OrderSide.SELL and request.trigger_price >= bid:
                return "stop: sell trigger at or above best bid"
            if request.side is OrderSide.BUY and request.trigger_price <= ask:
                return "stop: buy trigger at or below best ask"
            if request.quantity * request.trigger_price < ctx.rules.minimum_notional:
                return "notional: below venue minimum at trigger"
            if request.side is OrderSide.SELL and request.quantity > ctx.position_quantity:
                return "position: sell exceeds long position (spot is long-only)"
            return None if request.reduces_exposure else "stop: only protective (exposure-reducing) stops are supported"
        reference = request.limit_price if request.limit_price is not None else (ask if request.side is OrderSide.BUY else bid)
        if request.limit_price is not None:
            if not ctx.rules.price_on_tick(request.limit_price):
                return "price_filter: limit not on tick"
            deviation = abs(request.limit_price - mid) / mid * _BPS
            if deviation > lim.price_band_bps:
                return f"price_band: limit {deviation:.1f}bps from mid > {lim.price_band_bps}bps"
        notional = request.quantity * reference
        if notional < ctx.rules.minimum_notional:
            return "notional: below venue minimum"
        if request.side is OrderSide.SELL and request.quantity > ctx.position_quantity:
            return "position: sell exceeds long position (spot is long-only)"
        if request.reduces_exposure:
            # Exits are never throttled or capped by order count: the runtime
            # bounds them itself (one working exit per symbol, attempt
            # escalation). Market-data, lot/tick and min-notional checks still
            # apply: a venue rejects those orders anyway, and pricing an exit
            # off a stale book is unsafe. Blocked exits are retried and
            # escalated by the runtime's liquidation driver.
            return None
        if self._rate_exceeded(ctx.now):
            return f"throttle: more than {lim.max_orders_per_minute} orders/minute"
        if ctx.open_orders_for_symbol >= lim.max_open_orders_per_symbol:
            return "open_orders: per-symbol limit reached"
        if notional > lim.max_order_notional:
            return f"order_notional: {notional:.2f} > {lim.max_order_notional}"
        if ctx.equity <= 0:
            return "equity: non-positive"
        if (ctx.gross_exposure + notional) / ctx.equity > lim.max_gross_exposure_fraction:
            return "exposure: gross exposure limit"
        if request.side is OrderSide.BUY and notional > ctx.free_quote:
            return "balance: insufficient free quote"
        return None

    def _rate_exceeded(self, now: datetime) -> bool:
        horizon = now - timedelta(minutes=1)
        while self._recent and self._recent[0] < horizon:
            self._recent.popleft()
        return len(self._recent) >= self.limits.max_orders_per_minute
