from __future__ import annotations

import itertools
import os
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from core.exceptions import ExecutionError

_ALLOWED: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.PENDING: frozenset(
        {
            OrderStatus.VOID,
            OrderStatus.ACCEPTED,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.REJECTED,
            OrderStatus.CANCELED,
            OrderStatus.EXPIRED,
            OrderStatus.UNKNOWN,
        }
    ),
    OrderStatus.ACCEPTED: frozenset(
        {OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.UNKNOWN}
    ),
    OrderStatus.PARTIALLY_FILLED: frozenset(
        {OrderStatus.PARTIALLY_FILLED, OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.UNKNOWN}
    ),
    OrderStatus.UNKNOWN: frozenset(
        {
            OrderStatus.VOID,
            OrderStatus.ACCEPTED,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.REJECTED,
            OrderStatus.CANCELED,
            OrderStatus.EXPIRED,
            OrderStatus.UNKNOWN,
        }
    ),
}


class InvalidTransition(ExecutionError):
    """Raised when a venue update would move an order backwards."""


# --------------------------------------------------------------- VOID seal
# VOID ("this order provably never had an effect at the venue") is an
# internal disposition, never a venue status. It is issued only by the
# DispositionResolver (execution/disposition.py), which alone holds this seal;
# ManagedOrder refuses VOID without an authorization carrying it, and the
# ledger refuses to persist a VOID that lacks the resolver's evidence
# (IA-EXT-11).
_VOID_SEAL = object()


@dataclass(frozen=True, slots=True)
class VoidAuthorization:
    client_order_id: str
    evidence: dict[str, Any]
    _seal: object = field(repr=False, compare=False)

    @classmethod
    def issue(cls, client_order_id: str, evidence: dict[str, Any], *, seal: object) -> VoidAuthorization:
        if seal is not _VOID_SEAL:
            raise InvalidTransition("only the disposition resolver can authorize VOID")
        if not evidence.get("digest"):
            raise InvalidTransition("a VOID authorization must carry the resolver's evidence digest")
        return cls(client_order_id, dict(evidence), seal)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ClientOrderIdFactory:
    """Unique, sortable, venue-safe client order IDs.

    Format ``<prefix>-<ms epoch base36>-<pid base36>-<seq base36>``; <=36
    chars (Binance limit) and restart-safe because the epoch component
    advances across process restarts.
    """

    _ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyz"

    def __init__(self, prefix: str = "vg"):
        if not prefix.isalnum() or len(prefix) > 8:
            raise ValueError("prefix must be alphanumeric and at most 8 characters")
        self.prefix = prefix
        self._seq = itertools.count()
        self._pid = self._b36(os.getpid())

    @classmethod
    def _b36(cls, value: int) -> str:
        if value == 0:
            return "0"
        digits = []
        while value:
            value, rem = divmod(value, 36)
            digits.append(cls._ALPHABET[rem])
        return "".join(reversed(digits))

    def new(self) -> str:
        cid = f"{self.prefix}-{self._b36(time.time_ns() // 1_000_000)}-{self._pid}-{self._b36(next(self._seq))}"
        if len(cid) > 36:
            raise ExecutionError("client order id exceeds 36 characters")
        return cid


@dataclass(frozen=True, slots=True)
class Fill:
    fill_id: str
    client_order_id: str
    symbol: str
    side: OrderSide
    quantity: Decimal
    price: Decimal
    fee: Decimal
    fee_asset: str
    liquidity: str  # "maker" | "taker"
    timestamp: datetime
    # The venue's own quote amount for the execution, when it reports one
    # (Kraken ``cost``, rounded to the pair's cost decimals). Balances move by
    # this amount, so accounting uses it instead of quantity x price.
    cost: Decimal | None = None

    def __post_init__(self) -> None:
        if self.quantity <= 0 or self.price <= 0 or not self.fee.is_finite():
            raise ValueError("fill quantity/price must be positive and fee finite (a negative fee is a rebate)")
        if self.cost is not None and self.cost <= 0:
            raise ValueError("fill cost must be positive")
        if self.liquidity not in {"maker", "taker"}:
            raise ValueError("liquidity must be maker or taker")

    @property
    def notional(self) -> Decimal:
        return self.cost if self.cost is not None else self.quantity * self.price

    def terms(self) -> tuple[Any, ...]:
        """The execution's economic identity. Two deliveries under one fill id
        are the same execution only if these are identical. The timestamp is
        excluded: venues report it at different precision per channel."""
        return (self.client_order_id, self.symbol, self.side, self.quantity, self.price, self.fee, self.fee_asset, self.liquidity, self.notional)

    def differences(self, other: Fill) -> dict[str, tuple[str, str]]:
        names = ("client_order_id", "symbol", "side", "quantity", "price", "fee", "fee_asset", "liquidity", "notional")
        return {n: (str(a), str(b)) for n, a, b in zip(names, self.terms(), other.terms(), strict=True) if a != b}


@dataclass(slots=True)
class ManagedOrder:
    client_order_id: str
    symbol: str
    side: OrderSide
    order_type: OrderType
    quantity: Decimal
    intent: str
    limit_price: Decimal | None = None
    trigger_price: Decimal | None = None
    time_in_force: TimeInForce = TimeInForce.GTC
    status: OrderStatus = OrderStatus.PENDING
    filled_quantity: Decimal = Decimal("0")
    average_price: Decimal | None = None
    fee: Decimal = Decimal("0")
    fee_asset: str | None = None
    exchange_order_id: str | None = None
    reason: str | None = None
    strategy: str | None = None
    stop_loss: Decimal | None = None
    take_profit: Decimal | None = None
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    fill_ids: set[str] = field(default_factory=set)
    void_evidence: dict[str, Any] | None = None  # set only through a VoidAuthorization

    def __post_init__(self) -> None:
        if self.quantity <= 0:
            raise ValueError("order quantity must be positive")
        if self.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) and (self.limit_price is None or self.limit_price <= 0):
            raise ValueError("limit and stop-limit orders require a positive limit_price")
        if self.order_type in (OrderType.STOP_LIMIT, OrderType.STOP_MARKET) and (self.trigger_price is None or self.trigger_price <= 0):
            raise ValueError("stop orders require a positive trigger_price")

    @property
    def remaining_quantity(self) -> Decimal:
        return self.quantity - self.filled_quantity

    def transition(
        self, new_status: OrderStatus, *, reason: str | None = None, at: datetime | None = None, authorization: VoidAuthorization | None = None
    ) -> bool:
        """Apply a status change. Returns False for idempotent repeats.

        VOID requires the disposition resolver's ``authorization`` for this
        very order; no other caller (venue state, fills, restore) can reach it."""
        if new_status is OrderStatus.VOID and self.status is not OrderStatus.VOID:
            if (
                not isinstance(authorization, VoidAuthorization)
                or authorization._seal is not _VOID_SEAL
                or authorization.client_order_id != self.client_order_id
            ):
                raise InvalidTransition(f"{self.client_order_id}: VOID is decided only by the disposition resolver")
        if new_status is self.status and new_status is not OrderStatus.PARTIALLY_FILLED:
            return False
        if self.status.is_terminal:
            if new_status is self.status:
                return False
            raise InvalidTransition(f"{self.client_order_id}: {self.status.value} is terminal, cannot become {new_status.value}")
        if new_status not in _ALLOWED[self.status]:
            raise InvalidTransition(f"{self.client_order_id}: {self.status.value} -> {new_status.value} not allowed")
        self.status = new_status
        if new_status is OrderStatus.VOID and authorization is not None:
            self.void_evidence = dict(authorization.evidence)
        if reason is not None:
            self.reason = reason
        self.updated_at = at or utc_now()
        return True

    def fill_state(self) -> tuple[Any, ...]:
        """Everything ``apply_fill`` changes, to undo it if booking fails."""
        return (self.filled_quantity, self.average_price, self.fee, self.fee_asset, self.status, self.updated_at, set(self.fill_ids))

    def restore_fill_state(self, state: tuple[Any, ...]) -> None:
        (self.filled_quantity, self.average_price, self.fee, self.fee_asset, self.status, self.updated_at, self.fill_ids) = state

    def apply_fill(self, fill: Fill) -> bool:
        """Accumulate a fill idempotently. Returns False if already applied."""
        if fill.fill_id in self.fill_ids:
            return False
        if fill.client_order_id != self.client_order_id or fill.symbol != self.symbol or fill.side is not self.side:
            raise InvalidTransition(f"fill {fill.fill_id} does not belong to order {self.client_order_id}")
        # A fill may legitimately arrive after a cancel ack (race at the
        # venue); it is accepted, bounded by the order quantity, and the
        # terminal status is preserved.
        new_filled = self.filled_quantity + fill.quantity
        if new_filled > self.quantity:
            raise InvalidTransition(f"fill {fill.fill_id} overfills {self.client_order_id}: {new_filled} > {self.quantity}")
        prior_value = (self.average_price or Decimal("0")) * self.filled_quantity
        self.filled_quantity = new_filled
        self.average_price = (prior_value + fill.notional) / new_filled
        if self.fee_asset in (None, fill.fee_asset):
            self.fee += fill.fee
            self.fee_asset = fill.fee_asset
        else:
            self.fee_asset = "MIXED"
        self.fill_ids.add(fill.fill_id)
        self.updated_at = fill.timestamp
        if not self.status.is_terminal:
            target = OrderStatus.FILLED if new_filled == self.quantity else OrderStatus.PARTIALLY_FILLED
            self.transition(target, at=fill.timestamp)
        return True

    def to_record(self) -> dict[str, Any]:
        data = asdict(self)
        data["fill_ids"] = sorted(self.fill_ids)
        return data
