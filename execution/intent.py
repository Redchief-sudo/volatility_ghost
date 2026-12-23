"""Canonical order intent and risk reservation (Rev.2.5.2, audit K251-01/-07).

The execution-authority boundary: an order may reach a venue only if the
exact request leaving the adapter - venue, account, symbol, side, type,
quantity, limit, trigger, time in force, client order id, deadline - equals
an intent that was journaled, under the current fencing token, together with
a risk reservation that covers it. ``OrderManager`` journals the intent and
reservation (write-ahead, hash-chained); a venue adapter that enforces the
boundary rebuilds the intent from its *outgoing request* and asks the
journal authority (``execution.exchange.kraken.JournalAuthority``) to approve
it immediately before signing. Any difference is refused and nothing is sent.

Cancels pass the same authority: a journaled ``cancel`` under the current
token, for an order this ledger owns, once.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any


def _dec(value: Decimal | str | None) -> str | None:
    if value is None:
        return None
    number = Decimal(str(value))
    if not number.is_finite():
        raise ValueError(f"non-finite order term {value!r}")
    return format(number.normalize(), "f") if number != 0 else "0"


@dataclass(frozen=True, slots=True)
class OrderIntent:
    """Every term that decides what an order can do, in canonical form."""

    venue: str
    account: str
    symbol: str
    side: str  # buy | sell
    order_type: str  # OrderType value
    quantity: str
    limit_price: str | None
    trigger_price: str | None
    time_in_force: str | None  # GTC | IOC | FOK; None for market / stop-market
    client_order_id: str
    expires_at: str  # ISO-8601 UTC, millisecond precision

    @classmethod
    def build(
        cls,
        *,
        venue: str,
        account: str,
        symbol: str,
        side: str,
        order_type: str,
        quantity: Decimal | str,
        limit_price: Decimal | str | None,
        trigger_price: Decimal | str | None,
        time_in_force: str | None,
        client_order_id: str,
        expires_at: datetime,
    ) -> OrderIntent:
        if expires_at.tzinfo is None:
            raise ValueError("intent deadline without a time zone")
        side = side.lower()
        if side not in ("buy", "sell"):
            raise ValueError(f"side {side!r}")
        tif = time_in_force.upper() if time_in_force and order_type in ("limit", "stop_limit") else None
        return cls(
            venue=venue,
            account=account,
            symbol=symbol.upper(),
            side=side,
            order_type=order_type,
            quantity=_dec(quantity) or "0",
            limit_price=_dec(limit_price) if order_type in ("limit", "stop_limit") else None,
            trigger_price=_dec(trigger_price) if order_type in ("stop_limit", "stop_market") else None,
            time_in_force=tif,
            client_order_id=client_order_id,
            expires_at=expires_at.astimezone(timezone.utc).isoformat(timespec="milliseconds"),
        )

    def canonical(self) -> dict[str, Any]:
        return asdict(self)

    def digest(self) -> str:
        return hashlib.sha256(json.dumps(self.canonical(), sort_keys=True).encode()).hexdigest()

    def venue_bounded_notional(self) -> Decimal | None:
        """Quote amount the *venue* guarantees the order cannot exceed: a
        limit or stop-limit buy cannot execute through its limit. A market or
        stop-market buy has no such bound (``None``); a sell's proceeds are not
        a risk bound (its limit is a floor) - sells are bounded by quantity."""
        if self.side == "buy" and self.limit_price is not None:
            return Decimal(self.quantity) * Decimal(self.limit_price)
        return None

    @classmethod
    def from_canonical(cls, data: dict[str, Any]) -> OrderIntent:
        return cls(**{k: data[k] for k in cls.__dataclass_fields__})


@dataclass(frozen=True, slots=True)
class Reservation:
    """The capital an order was admitted against - fee included (Rev.2.5.3,
    K252-EXT-06). ``max_fee_rate`` is the highest fee rate the admission
    allowed for; the venue adapter refuses it below the account's actual rate.
    No fee asset is assumed: the worst case of either is reserved.

    * A buy is covered only if the venue bounds its notional (a limit or
      stop-limit buy: quantity x limit) and that notional *plus a fee at
      max_fee_rate charged in quote* is within ``max_notional`` (the most cash
      it can consume). A market or stop-market buy is never covered: a price
      the caller merely *declares* bounds nothing (Rev.2.5.2 review).
    * A sell is covered if its quantity *plus a fee at max_fee_rate charged in
      base* is within ``max_quantity`` (the most inventory it can consume).
      Its proceeds cannot be capped in advance; the executed notional is
      verified afterwards.

    ``price_bound`` records the price the admission assumed (informational)."""

    purpose: str
    max_notional: str
    max_quantity: str | None = None
    price_bound: str | None = None
    max_loss: str | None = None
    max_fee_rate: str | None = None

    @classmethod
    def build(cls, purpose: str, max_notional: Decimal, *, max_fee_rate: Decimal, max_quantity: Decimal | None = None,
              price_bound: Decimal | None = None, max_loss: Decimal | None = None) -> Reservation:
        if max_notional <= 0 or not max_notional.is_finite():
            raise ValueError("a reservation needs a positive, finite max_notional")
        if max_quantity is not None and (max_quantity <= 0 or not max_quantity.is_finite()):
            raise ValueError("max_quantity must be positive and finite")
        if not (max_fee_rate.is_finite() and Decimal("0") <= max_fee_rate < Decimal("1")):
            raise ValueError("max_fee_rate must be in [0, 1)")
        return cls(purpose, _dec(max_notional) or "0", _dec(max_quantity), _dec(price_bound), _dec(max_loss), _dec(max_fee_rate) or "0")

    @staticmethod
    def buy_capital(notional: Decimal, fee_rate: Decimal) -> Decimal:
        """Most cash a buy of ``notional`` can consume at ``fee_rate``."""
        return notional * (1 + fee_rate)

    @staticmethod
    def sell_inventory(quantity: Decimal, fee_rate: Decimal) -> Decimal:
        """Most inventory a sell of ``quantity`` can consume at ``fee_rate``."""
        return quantity * (1 + fee_rate)

    def canonical(self) -> dict[str, Any]:
        return asdict(self)

    def covers(self, intent: OrderIntent) -> str | None:
        """None if this reservation covers the intent, else why not."""
        if self.max_fee_rate is None:
            return "the reservation declares no max_fee_rate: fee-inclusive capital cannot be bounded"
        fee = Decimal(self.max_fee_rate)
        if intent.side == "buy":
            bounded = intent.venue_bounded_notional()
            if bounded is None:
                return f"a {intent.order_type} buy has no venue-enforced price limit: its notional is unbounded and cannot be reserved"
            capital = self.buy_capital(bounded, fee)
            if capital > Decimal(self.max_notional):
                return f"worst-case cash {capital} (notional {bounded} + fee at {fee}) exceeds the reserved {self.max_notional}"
            return None
        if self.max_quantity is None:
            return "a sell must be reserved by quantity (max_quantity): its limit is a floor, not a ceiling"
        consumed = self.sell_inventory(Decimal(intent.quantity), fee)
        if consumed > Decimal(self.max_quantity):
            return f"sell quantity {intent.quantity} + fee at {fee} ({consumed}) exceeds the reserved {self.max_quantity}"
        return None
