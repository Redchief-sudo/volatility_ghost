from __future__ import annotations

from collections.abc import Iterable

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus


class CapabilityUnavailable(RuntimeError):
    """The venue (or this client for it) does not provide a capability.

    Raised instead of returning a guess: callers that need the capability
    must treat its absence as missing evidence and fail closed.
    """


@dataclass(frozen=True, slots=True)
class LiveOrderResult:
    """Normalized snapshot of one order's state at a venue.

    ``cumulative_fee`` is expressed in ``fee_asset`` units. ``average_price``
    is the volume-weighted fill price of ``filled_quantity``.
    """

    status: OrderStatus
    client_order_id: str
    exchange_order_id: str | None = None
    reason: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)
    filled_quantity: Decimal | None = None
    average_price: Decimal | None = None
    cumulative_fee: Decimal | None = None
    fee_asset: str | None = None
    # Order terms as the venue holds them (None: the venue did not report it).
    # Reconciliation compares them with the ledger's order: protection is
    # proven by what the venue holds, not by an order id (IA-EXT-09).
    side: str | None = None
    order_type: str | None = None
    quantity: Decimal | None = None
    limit_price: Decimal | None = None
    trigger_price: Decimal | None = None
    time_in_force: str | None = None
    created_at: datetime | None = None  # venue time the order was created
    updated_at: datetime | None = None  # venue time of its latest state change
    # True only when the adapter refused the request locally: it never left
    # this process (journaled as sent=False, Rev.2.5.2 review).
    not_sent: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "client_order_id": self.client_order_id,
            "exchange_order_id": self.exchange_order_id,
            "reason": self.reason,
            "filled_quantity": str(self.filled_quantity) if self.filled_quantity is not None else None,
            "average_price": str(self.average_price) if self.average_price is not None else None,
            "cumulative_fee": str(self.cumulative_fee) if self.cumulative_fee is not None else None,
            "fee_asset": self.fee_asset,
            "side": self.side,
            "order_type": self.order_type,
            "quantity": str(self.quantity) if self.quantity is not None else None,
            "limit_price": str(self.limit_price) if self.limit_price is not None else None,
            "trigger_price": str(self.trigger_price) if self.trigger_price is not None else None,
            "time_in_force": self.time_in_force,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
            "not_sent": self.not_sent,
        }


@dataclass(frozen=True, slots=True)
class AssetBalance:
    asset: str
    free: Decimal
    locked: Decimal

    @property
    def total(self) -> Decimal:
        return self.free + self.locked


@dataclass(frozen=True, slots=True)
class VenueCapabilities:
    """What a venue client can prove. Declared by each implementation and
    read by the runtime instead of branching on venue names.

    * ``enforces_request_deadline``: the venue itself rejects an order request
      that reaches it after the ``expires_at`` the client sent (for example
      Kraken ``deadline``). Required for fenced dispatch (VG-10): it bounds
      how late a request sent by a stale owner can still take effect.
    * ``max_request_deadline_seconds``: the longest deadline the venue accepts.
    * ``activity_audit``: ``account_activity`` returns complete, paginated,
      attributable trade and balance-movement history (VG-02).
    * ``history_visibility_seconds``: after this delay an executed trade is
      guaranteed to appear in ``account_activity`` (venue finality rule).
    * ``history_retention_seconds``: history older than this may be gone
      (``None`` = retained indefinitely).
    * ``max_clock_skew_seconds``: bound on venue-vs-local clock difference
      that deadline reasoning must allow for.
    * ``order_history_audit``: ``account_activity`` also returns the complete,
      paginated record of every order created or changed in the window,
      terminal ones included (IA-EXT-12). Required for VOID.
    * ``finality_evidence``: reference to independent evidence that the
      finality rule above holds for this venue - ``None`` while the rule is
      only declared (K25-04); VOID is never authorised without it. A venue
      that documents no bound on history visibility (Kraken) never sets it
      (K251-09): its UNKNOWN orders stay contained until resolved by the
      venue's own record.
    """

    venue: str
    enforces_request_deadline: bool
    max_request_deadline_seconds: float | None
    activity_audit: bool
    history_visibility_seconds: float
    history_retention_seconds: float | None
    max_clock_skew_seconds: float
    order_history_audit: bool = False
    finality_evidence: str | None = None


@dataclass(frozen=True, slots=True)
class VenueTrade:
    """One execution as recorded by the venue. ``trade_id`` is the venue's
    identifier and is the ``fill_id`` the ledger books it under."""

    trade_id: str
    client_order_id: str | None
    exchange_order_id: str
    symbol: str
    side: OrderSide
    quantity: Decimal
    price: Decimal
    fee: Decimal
    fee_asset: str
    liquidity: str
    timestamp: datetime
    cost: Decimal | None = None  # the venue's quote amount, when it reports one

    @property
    def notional(self) -> Decimal:
        return self.cost if self.cost is not None else self.quantity * self.price


@dataclass(frozen=True, slots=True)
class BalanceMovement:
    """A signed change to an asset's total balance (free + locked).

    ``kind`` is one of ``trade`` (the base/quote legs of a trade), ``fee``,
    ``deposit``, ``withdrawal``, ``adjustment`` (rebates, delayed fees,
    corrections). Transfers between free and locked are not movements.
    ``reference`` is the trade id for trade/fee legs, else the venue's
    reference for the event.
    """

    movement_id: str
    asset: str
    amount: Decimal
    kind: str
    reference: str
    timestamp: datetime


@dataclass(frozen=True, slots=True)
class AccountActivity:
    """Venue account history for ``[start, end]`` plus current state.

    ``complete`` is the client's attestation that every page was retrieved
    and the venue answered for the whole window; ``history_start`` is the
    earliest instant the venue holds history for. Callers must check both
    before treating absence of a trade as evidence.
    """

    start: datetime
    end: datetime
    complete: bool
    pages: int
    history_start: datetime
    trades: tuple[VenueTrade, ...]
    movements: tuple[BalanceMovement, ...]
    open_orders: tuple[LiveOrderResult, ...]
    open_orders_complete: bool
    balances: dict[str, AssetBalance]
    as_of: datetime
    incomplete_reason: str | None = None
    # Every order the venue created or changed in [start, end], terminal ones
    # included, with venue timestamps; ``order_history_complete`` attests that
    # all pages were retrieved.
    order_history: tuple[LiveOrderResult, ...] = ()
    order_history_complete: bool = False


class ExchangeClient(ABC):
    """Venue interface. Implemented by live clients and by the paper simulator,
    so the runtime is identical in both modes.

    ``expires_at`` on order placement is the latest instant the venue may
    accept the request. Clients whose venue cannot enforce it raise
    ``CapabilityUnavailable`` when one is given (never ignore it silently).
    """

    def account_id(self) -> str:
        """Stable, non-secret identity of the venue account this client acts
        for (bound into every journaled order intent)."""
        return "unspecified"

    def journals_send_authorization(self) -> bool:
        """True if this adapter records, in the ledger and before signing, that a
        journaled dispatch authorised a send (``Ledger.authorize_dispatch_send``).
        Only then does the absence of that record prove a request never left."""
        return False

    def bind_dispatch_authority(self, ledger: Any, fence: Any) -> None:
        """Called by ``OrderManager`` with its ledger and fence. Venues whose
        adapter enforces dispatch authority at the submission boundary (Kraken)
        bind it here; others rely on ``OrderManager``'s own fencing."""
        return None  # deliberate default

    def register_client_orders(self, client_order_ids: Iterable[str]) -> None:
        """Declare client order ids as ours. Venues that echo our id verbatim
        need nothing; venues that map it (Kraken: UUIDv5 ``cl_ord_id``)
        attribute only registered ids, so an unregistered id fails closed.
        ``OrderManager`` calls this on restore and before every dispatch."""
        return None  # deliberate default: nothing to map

    @abstractmethod
    def capabilities(self) -> VenueCapabilities:
        raise NotImplementedError

    @abstractmethod
    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str, *, expires_at: datetime | None = None
    ) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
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
        raise NotImplementedError

    @abstractmethod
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
        """Venue-held conditional order. With ``limit_price`` it becomes a GTC
        limit at that price when the last trade reaches ``trigger_price``;
        without, a market order. The quantity is reserved at placement so the
        stop can always execute."""
        raise NotImplementedError

    @abstractmethod
    async def cancel_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
    async def get_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
    async def get_exchange_info(self) -> dict[str, Any]:
        """Return raw exchange metadata used to refresh trading rules."""
        raise NotImplementedError

    @abstractmethod
    async def get_balance_detail(self) -> dict[str, AssetBalance]:
        """Free and locked (reserved by working orders) amount per asset.
        Used as independent evidence when an order's disposition is unknown."""
        raise NotImplementedError

    @abstractmethod
    async def get_account_balances(self) -> dict[str, Decimal]:
        """Return total (free + locked) balance per asset from the account."""
        raise NotImplementedError

    @abstractmethod
    async def account_activity(self, start: datetime, end: datetime) -> AccountActivity:
        """Complete trade and balance-movement history for ``[start, end]``.
        Raises ``CapabilityUnavailable`` if ``capabilities().activity_audit``
        is false."""
        raise NotImplementedError
