"""Kraken Spot REST client on the full Phase I-A venue contract (Rev.2.5).

Every behaviour is tied to Kraken's documentation (docs.kraken.com/api,
checked 2026-11-24); what the documentation leaves open is marked
**I-B** and must be confirmed by the conformance run on real endpoints
before this venue is accepted (AGENTS.md / Phase Plan v3.1, Phase I-B).

* **Signing** - ``API-Sign = base64(HMAC-SHA512(b64decode(secret), path +
  SHA256(nonce + postdata)))``; verified against Kraken's published worked
  example. Private calls are serialized so nonces arrive strictly increasing.
* **Request deadline** - every order carries the fenced dispatch deadline
  (``deadline``, RFC3339; Kraken accepts now+2 s .. now+60 s). A deadline
  outside that window is refused locally, never sent.
* **Client order ids** - ``cl_ord_id`` accepts a UUID or <= 18 ASCII
  characters. Ours are longer, so each maps to a deterministic UUIDv5. The
  reverse map (Kraken -> ours) is the set of ids the runtime registers, so a
  venue record carrying a ``cl_ord_id`` we never issued stays unattributed.
* **Fees** - every order sends ``oflags=fciq`` (fee in quote currency on both
  sides). A trade's fee is therefore in the pair's quote asset.
* **Ambiguity** - transport errors, HTTP 5xx, non-JSON bodies (Cloudflare),
  ``EService:Unavailable``, ``EService:Busy``, ``EGeneral:Internal error`` and
  ``EService:Deadline elapsed`` (Kraken: "the order may have been placed
  despite the timeout") are UNKNOWN, never REJECTED, and are resolved by
  lookup, never by blind resubmission.
* **Evidence** (``account_activity``) - complete, cursor-paginated
  ``TradesHistory``, ``Ledgers`` and ``ClosedOrders`` (``closetime=close``)
  for the window, every ``OpenOrders`` record and ``BalanceEx`` (``hold_trade``
  is locked). Any page error, missing cursor protocol or page limit makes the
  answer ``complete=False``. Trades are attributed through their order's
  ``cl_ord_id``; balances move by the venue's ``cost`` (rounded to
  ``cost_decimals``), carried on each trade and fill.
* **Status mapping** - ``pending``/``open`` -> ACCEPTED (PARTIALLY_FILLED if
  ``vol_exec`` > 0); ``closed`` -> FILLED when fully executed, else EXPIRED
  (remainder not executed); ``canceled`` -> CANCELED; ``expired`` -> EXPIRED.
  The status of an unfilled IOC and of a partly filled market order is
  **I-B**.

Evidence class of everything this module has been tested with: SIMULATED
(protocol-level fake venue, documented known-answer vectors).
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import math
import re
import time
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol
from urllib.parse import urlencode

import aiohttp

from core.constants import OrderSide, OrderStatus, OrderType
from data.feeds.live.kraken import canonical_asset, canonical_symbol, kraken_public_result
from execution.account_lock import AccountLock, bind_ledger_to_account
from execution.intent import OrderIntent, Reservation
from execution.exchange.base import (
    AccountActivity,
    AssetBalance,
    BalanceMovement,
    CapabilityUnavailable,
    ExchangeClient,
    LiveOrderResult,
    VenueCapabilities,
    VenueTrade,
)

logger = logging.getLogger(__name__)

_CL_ORD_NAMESPACE = uuid.UUID("6b3f6a0e-2d1c-5c7e-9a43-6f1d2b8e4c11")
# Rev.2.5.2 review: an order body is canonical and strict. Every number is a
# plain unsigned decimal (Kraken reads a leading "+"/"-" on a price as an
# offset from the last trade, and accepts other notations); every key is one
# this adapter sets for that order type - no leverage, close[...], or any
# override of pair / cl_ord_id / oflags.
_PLAIN_DECIMAL = re.compile(r"^(0|[1-9][0-9]*)(\.[0-9]+)?$")
_BODY_KEYS = {
    "market": {"pair", "cl_ord_id", "oflags", "type", "ordertype", "volume", "deadline"},
    "limit": {"pair", "cl_ord_id", "oflags", "type", "ordertype", "volume", "deadline", "price", "timeinforce"},
    "stop-loss": {"pair", "cl_ord_id", "oflags", "type", "ordertype", "volume", "deadline", "price", "trigger", "timeinforce"},
    "stop-loss-limit": {"pair", "cl_ord_id", "oflags", "type", "ordertype", "volume", "deadline", "price", "price2", "trigger", "timeinforce"},
}
_ORDER_TYPES = {"market": OrderType.MARKET, "limit": OrderType.LIMIT, "stop-loss": OrderType.STOP_MARKET, "stop-loss-limit": OrderType.STOP_LIMIT}
# Rev.2.5.2 review: the signed transport reaches only these endpoints. Writes
# need an execution-authority verdict; AddOrder without one only as a strict
# ``validate=true`` body (the venue places nothing).
_READ_PATHS = frozenset({
    "/0/private/BalanceEx", "/0/private/OpenOrders", "/0/private/ClosedOrders", "/0/private/QueryOrders",
    "/0/private/TradesHistory", "/0/private/Ledgers", "/0/private/TradeVolume", "/0/private/WithdrawMethods",
})
_WRITE_PATHS = frozenset({"/0/private/AddOrder", "/0/private/CancelOrder"})


def check_order_body(body: dict[str, Any]) -> str | None:
    """None if ``body`` is a canonical AddOrder body this adapter would build."""
    kind = body.get("ordertype")
    if kind not in _BODY_KEYS:
        return f"order type {kind!r} is not one this adapter sends"
    extra, missing = set(body) - _BODY_KEYS[kind], _BODY_KEYS[kind] - set(body)
    if extra or missing:
        return f"order body keys not canonical (unexpected {sorted(extra)}, missing {sorted(missing)})"
    for key in ("volume", "price", "price2"):
        if key in body and not (isinstance(body[key], str) and _PLAIN_DECIMAL.match(body[key]) and Decimal(body[key]) > 0):
            return f"{key} {body[key]!r} is not a plain positive decimal"
    if body["type"] not in {"buy", "sell"}:
        return f"side {body['type']!r} is not buy or sell"
    if body["oflags"] != "fciq":
        return f"oflags {body['oflags']!r} is not the adapter's fciq"
    if "trigger" in body and body["trigger"] != "last":
        return f"trigger {body['trigger']!r} is not last"
    if "timeinforce" in body and body["timeinforce"] not in ({"GTC"} if kind.startswith("stop") else {"GTC", "IOC", "FOK"}):
        return f"time in force {body['timeinforce']!r} not allowed for {kind}"
    if not isinstance(body["cl_ord_id"], str) or not isinstance(body["pair"], str) or not isinstance(body["deadline"], str):
        return "pair, cl_ord_id and deadline must be strings"
    return None


_UNCERTAIN_ERRORS = ("EService:Unavailable", "EService:Busy", "EGeneral:Internal error", "EService:Deadline elapsed")
# K25-06: an AddOrder answer is a definitive rejection only if every error is
# one of these (each documented by Kraken as refusing the request before an
# order exists) and the answer carries no acceptance evidence. Anything else
# - an undocumented error such as a duplicate client id, a mix of error and
# txid, an unexpected shape - is UNKNOWN and resolved by lookup.
DEFINITIVE_REJECTIONS = (
    "EGeneral:Invalid arguments",
    "EGeneral:Permission denied",
    "EGeneral:Temporary lockout",
    "EQuery:Unknown asset pair",
    "EAPI:Invalid key",
    "EAPI:Invalid signature",
    "EAPI:Invalid nonce",
    "EAPI:Rate limit exceeded",
    "EAPI:Feature disabled",
    "EAuth:Rate limit exceeded",
    "EAuth:Too many requests",
    "EOrder:Insufficient funds",
    "EOrder:Order minimum not met",
    "EOrder:Cost minimum not met",
    "EOrder:Tick size check failed",
    "EOrder:Orders limit exceeded",
    "EOrder:Rate limit exceeded",
    "EOrder:Domain rate limit exceeded",
    "EService:Market in cancel_only mode",
    "EService:Market in post_only mode",
    "EService:Market in limit_only mode",
)
_BACKOFF_ERRORS = {
    "EAPI:Rate limit exceeded": 15.0,
    "EOrder:Rate limit exceeded": 5.0,
    "EOrder:Domain rate limit exceeded": 5.0,
    "EAuth:Rate limit exceeded": 60.0,
    "EAuth:Too many requests": 60.0,
    "EGeneral:Temporary lockout": 900.0,
}
LEDGER_MATCH_MARGIN = timedelta(seconds=60)  # a trade's ledger entries are looked up this far either side of the window
MIN_DEADLINE_SECONDS = 2.0
MAX_DEADLINE_SECONDS = 60.0
PAGE_SIZE = 50
_ORDER_TYPES = {"market": OrderType.MARKET, "limit": OrderType.LIMIT, "stop-loss": OrderType.STOP_MARKET, "stop-loss-limit": OrderType.STOP_LIMIT}


def _d(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _when(value: Any) -> datetime | None:
    seconds = _d(value)
    if seconds is None or seconds <= 0:
        return None
    return datetime.fromtimestamp(float(seconds), tz=timezone.utc)


class ExecutionAuthority(Protocol):
    """Approves the exact request about to be signed (see ``execution.intent``)."""

    def authorize_submit(self, intent: OrderIntent) -> str | None: ...

    def authorize_cancel(self, venue: str, account: str, client_order_id: str) -> str | None: ...


class JournalAuthority:
    """The execution-authority boundary for a venue client, bound by
    ``OrderManager`` (``ExchangeClient.bind_dispatch_authority``).

    Submit: this process still holds the current fencing token
    (``ledger.assert_owner``); the dispatch journal holds an open ``submit``
    record for the client order id, written under that token, whose
    canonical order intent equals - field for field - the intent rebuilt from
    the request being signed (venue, account, symbol, side, type, quantity,
    limit, trigger, time in force, deadline); the journaled risk reservation
    covers the intent's worst-case notional; and the record has not
    authorised a send before.

    Cancel: current owner; an open ``cancel`` record for the order under the
    current token, journaled for this venue and account; a ``submit`` of that
    order by this ledger for the same venue and account; once per record."""

    def __init__(self, ledger: Any, fence: Any, fee_floor: Callable[[str], Decimal | None] | None = None):
        self.ledger = ledger
        self.fence = fence
        # The account's current fee rate for a symbol (TradeVolume, refreshed by the
        # client before signing); a reservation below it is refused (K252-EXT-06).
        self.fee_floor = fee_floor

    def _record(self, client_order_id: str, action: str) -> tuple[dict[str, Any] | None, str | None]:
        try:
            self.ledger.assert_owner()
        except Exception as exc:  # Fenced / LeaseExpired: a stale owner sends nothing
            return None, f"not the current owner ({type(exc).__name__}: {exc})"
        record = self.ledger.last_dispatch(client_order_id, action)
        if record is None:
            return None, f"no journaled {action} for this order"
        if record.get("token") != self.fence.token:
            return None, f"journaled under fencing token {record.get('token')}, current is {self.fence.token}"
        if not any(d["dispatch_id"] == record["dispatch_id"] for d in self.ledger.open_dispatches()):
            return None, f"the journaled {action} is already concluded"
        return record, None

    def _consume(self, record: dict[str, Any], action: str) -> str | None:
        """One send per journaled dispatch, recorded durably in the ledger
        (any process, any client instance) before the request is signed."""
        try:
            self.ledger.authorize_dispatch_send(record["dispatch_id"])
        except Exception as exc:  # DispatchRefused / Fenced / integrity: nothing is sent
            return f"the journaled {action} cannot authorise a send ({type(exc).__name__}: {exc})"
        return None

    def authorize_submit(self, intent: OrderIntent) -> str | None:
        record, refusal = self._record(intent.client_order_id, "submit")
        if refusal or record is None:
            return refusal
        detail = record.get("detail") or {}
        journaled = detail.get("order_intent")
        if journaled != intent.canonical():
            differing = sorted(k for k in intent.canonical() if (journaled or {}).get(k) != intent.canonical()[k])
            return f"outgoing terms differ from the journaled intent: {differing}"
        journaled_deadline = record.get("expires_at")
        if journaled_deadline is None or journaled_deadline.astimezone(timezone.utc).isoformat(timespec="milliseconds") != intent.expires_at:
            return "deadline differs from the journaled dispatch"
        reservation = detail.get("reservation")
        if not isinstance(reservation, dict):
            return "no risk reservation journaled with the order"
        try:
            uncovered = Reservation(**reservation).covers(intent)
        except (TypeError, ValueError, ArithmeticError) as exc:
            return f"malformed journaled reservation: {exc}"
        if uncovered:
            return uncovered
        if self.fee_floor is not None:
            actual = self.fee_floor(intent.symbol)
            if actual is None:
                return "the account's fee rate is unknown (TradeVolume): fee-inclusive capital cannot be verified"
            if Decimal(reservation["max_fee_rate"]) < actual:
                return f"the reservation allows fees at {reservation['max_fee_rate']}, the account pays up to {actual}"
        return self._consume(record, "submit")

    def authorize_cancel(self, venue: str, account: str, client_order_id: str) -> str | None:
        record, refusal = self._record(client_order_id, "cancel")
        if refusal or record is None:
            return refusal
        detail = record.get("detail") or {}
        if detail.get("venue") != venue or detail.get("account") != account:
            return "the journaled cancel names a different venue or account"
        submitted = self.ledger.last_dispatch(client_order_id, "submit")
        submitted_intent = ((submitted or {}).get("detail") or {}).get("order_intent") or {}
        if submitted is not None and not submitted_intent and self.ledger.get_meta("venue_account") == account:
            # A submit journaled before order intents existed (legacy): the ledger itself is bound
            # to this venue account, so an order it submitted is this account's (Rev.2.5.3 review D-2).
            return self._consume(record, "cancel")
        if submitted_intent.get("venue") != venue or submitted_intent.get("account") != account:
            return "this ledger never submitted that order to this venue account"
        return self._consume(record, "cancel")


RATE_COSTS = {"Ledgers": 2.0, "QueryLedgers": 2.0, "TradesHistory": 2.0, "QueryTrades": 2.0, "AddOrder": 0.0, "CancelOrder": 0.0}

PRODUCTION_REST = "https://api.kraken.com"
FEE_REFRESH_MARGIN_SECONDS = 120.0


def endpoint_allowed(url: str) -> bool:
    """Credentials are only ever sent to Kraken's production REST endpoint,
    or to a loopback host (a local test venue)."""
    import ipaddress
    from urllib.parse import urlparse

    if url.rstrip("/") == PRODUCTION_REST:
        return True
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or parsed.username or parsed.password or parsed.path not in ("", "/"):
        return False
    host = parsed.hostname or ""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False
PRODUCTION_WS = "wss://ws.kraken.com/v2"
MIN_EVIDENCE_HOURS = 1.0
MIN_QUIET_MINUTES = 10.0



class MalformedVenueData(ValueError):
    """Venue evidence that is missing, malformed, non-finite or contradictory."""


def _strict(entry: dict[str, Any], key: str, where: str) -> Decimal:
    value = entry.get(key)
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise MalformedVenueData(f"{where}: {key} missing or not a number ({value!r})")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise MalformedVenueData(f"{where}: {key} is not a number ({value!r})") from None
    if not number.is_finite():
        raise MalformedVenueData(f"{where}: {key} is not finite ({value!r})")
    return number


def _required_time(value: Any) -> datetime:
    when = _when(value)
    if when is None:
        raise ValueError(f"missing or invalid venue time {value!r}")
    return when


def _floor_epoch(value: datetime) -> int:
    return math.floor(value.timestamp())


def _ceil_epoch(value: datetime) -> int:
    return math.ceil(value.timestamp())


def sign(path: str, nonce: str, postdata: str, secret_b64: str) -> str:
    message = path.encode() + hashlib.sha256((nonce + postdata).encode()).digest()
    return base64.b64encode(hmac.new(base64.b64decode(secret_b64), message, hashlib.sha512).digest()).decode()


def kraken_client_id(client_order_id: str) -> str:
    """Deterministic Kraken-acceptable cl_ord_id (long UUID) for our id."""
    return str(uuid.uuid5(_CL_ORD_NAMESPACE, client_order_id))


# ------------------------------------------------------------ instruments
@dataclass(frozen=True, slots=True)
class KrakenPair:
    symbol: str  # canonical, e.g. BTCUSD
    pair_id: str  # REST key, e.g. XXBTZUSD
    altname: str  # e.g. XBTUSD
    wsname: str  # e.g. XBT/USD (legacy codes) - canonicalized for identity
    base_id: str  # e.g. XXBT
    quote_id: str  # e.g. ZUSD
    base: str  # canonical, e.g. BTC
    quote: str  # canonical, e.g. USD
    status: str
    pair_decimals: int
    lot_decimals: int
    cost_decimals: int
    ordermin: Decimal = Decimal("0")  # base
    costmin: Decimal = Decimal("0")  # quote


class KrakenInstrumentMap:
    """Canonical symbol / asset <-> Kraken pair and asset ids, from AssetPairs."""

    def __init__(self, pairs: dict[str, KrakenPair]):
        self.pairs = pairs
        self.by_name: dict[str, KrakenPair] = {}
        for p in pairs.values():
            for name in (p.pair_id, p.altname, p.wsname, p.symbol):
                self.by_name[name.upper()] = p
        self.asset_canonical: dict[str, str] = {}
        for p in pairs.values():
            self.asset_canonical[p.base_id] = p.base
            self.asset_canonical[p.quote_id] = p.quote

    @classmethod
    def from_asset_pairs(cls, result: dict[str, Any]) -> KrakenInstrumentMap:
        pairs: dict[str, KrakenPair] = {}
        for pair_id, entry in result.items():
            wsname = entry.get("wsname")
            if not wsname or "/" not in wsname:
                continue
            base, quote = wsname.split("/", 1)
            symbol = canonical_symbol(wsname)
            pairs[symbol] = KrakenPair(
                symbol, str(pair_id), str(entry["altname"]), wsname, str(entry["base"]), str(entry["quote"]),
                canonical_asset(base), canonical_asset(quote), str(entry.get("status", "")),
                int(entry.get("pair_decimals", 8)), int(entry.get("lot_decimals", 8)), int(entry.get("cost_decimals", 8)),
                _d(entry.get("ordermin")) or Decimal("0"), _d(entry.get("costmin")) or Decimal("0"),
            )
        return cls(pairs)

    @classmethod
    async def fetch(cls, session: aiohttp.ClientSession, base_url: str = "https://api.kraken.com") -> KrakenInstrumentMap:
        async with session.get(f"{base_url.rstrip('/')}/0/public/AssetPairs", timeout=aiohttp.ClientTimeout(total=20), allow_redirects=False) as response:
            status, payload = response.status, _json(await response.text())
        return cls.from_asset_pairs(kraken_public_result(status, payload, "AssetPairs"))

    def pair(self, name: str) -> KrakenPair:
        try:
            return self.by_name[name.upper()]
        except KeyError as exc:
            raise KeyError(f"{name} is not a Kraken pair (AssetPairs)") from exc

    def asset(self, asset_id: str) -> str:
        """Kraken asset id (``XXBT``, ``ZUSD``, ``USDT``) -> canonical code."""
        if asset_id in self.asset_canonical:
            return self.asset_canonical[asset_id]
        code = asset_id.upper()
        if len(code) == 4 and code[0] in "XZ" and code[1:] in ("XBT", "USD", "EUR", "GBP", "ETH", "XDG", "CAD", "JPY"):
            code = code[1:]
        return canonical_asset(code)


# -------------------------------------------------------------- transport
class _Response:
    __slots__ = ("http_status", "payload", "transport_error", "not_sent")

    def __init__(self, http_status: int | None, payload: Any, transport_error: str | None, *, not_sent: bool = False):
        self.http_status = http_status
        self.payload = payload
        self.transport_error = transport_error
        self.not_sent = not_sent  # refused locally: the request never left this process

    @classmethod
    def refused(cls, reason: str) -> _Response:
        return cls(400, {"error": [f"EGeneral:Invalid arguments:dispatch not authorised: {reason} (not sent)"]}, None, not_sent=True)

    @property
    def well_formed(self) -> bool:
        """Kraken's envelope: a JSON object whose ``error`` is a list of
        strings (K251-08) - anything else is never read as "no errors"."""
        return (
            isinstance(self.payload, dict)
            and isinstance(self.payload.get("error"), list)
            and all(isinstance(e, str) for e in self.payload["error"])
        )

    @property
    def errors(self) -> list[str]:
        return list(self.payload["error"]) if self.well_formed else []

    @property
    def uncertain(self) -> bool:
        if self.transport_error is not None or self.http_status is None or self.http_status >= 500:
            return True
        if 300 <= self.http_status < 400:
            return True  # a redirect is never followed (K251-04); the request's fate is unknown
        if not self.well_formed:
            return True  # non-JSON (e.g. Cloudflare page) or a malformed envelope: request fate unknown
        return any(e.startswith(_UNCERTAIN_ERRORS) for e in self.errors)

    @property
    def ok(self) -> bool:
        return (not self.uncertain and self.errors == [] and "result" in self.payload
                and not set(self.payload) - {"error", "result"} and self.http_status == 200)

    @property
    def result(self) -> Any:
        return self.payload.get("result") if isinstance(self.payload, dict) else None

    @property
    def definitive_rejection(self) -> bool:
        """See ``DEFINITIVE_REJECTIONS``: refused before an order existed."""
        if self.uncertain or not self.errors or self.http_status is None or not 200 <= self.http_status < 500:
            return False
        if set(self.payload) - {"error", "result"}:
            return False  # unexpected shape
        result = self.payload.get("result")
        if result not in (None, {}, []):
            return False  # acceptance evidence alongside an error: contradictory
        return all(e.startswith(DEFINITIVE_REJECTIONS) for e in self.errors)

    def describe(self) -> str:
        if self.transport_error:
            return self.transport_error
        if self.http_status is not None and 300 <= self.http_status < 400:
            return f"HTTP {self.http_status} redirect refused (not followed)"
        if self.payload is not None and not self.well_formed:
            return f"malformed response envelope (HTTP {self.http_status})"
        return "; ".join(self.errors) or f"HTTP {self.http_status}"


class _Incomplete(Exception):
    pass


@dataclass
class KrakenSettings:
    """Venue facts the documentation does not state, set per deployment and
    verified in Phase I-B (defaults are conservative)."""

    account_history_start: datetime  # when this dedicated account's history begins
    history_visibility_seconds: float = 10.0  # I-B: delay until a trade is in TradesHistory
    history_retention_seconds: float | None = None  # I-B: Kraken retains account history
    max_clock_skew_seconds: float = 2.0
    request_timeout: float = 10.0
    max_pages: int = 2000
    # Kraken REST API counter (docs, Spot REST rate limits): Starter max 15,
    # decay 0.33/s; Intermediate 20 / 0.5; Pro 20 / 1. Ledger and trade
    # history calls cost 2, AddOrder/CancelOrder use a separate limiter.
    # The client never sends a call that would exceed the counter.
    rate_counter_max: float = 15.0
    rate_decay_per_second: float = 0.33
    # Kraken's counter decays from each request's *arrival*, ours from its
    # send, so the venue's count runs slightly ahead (decay x latency jitter).
    rate_safety_margin: float = 1.0
    known_client_ids: Iterable[str] = field(default_factory=tuple)
    fee_rate_max_age_seconds: float = 300.0  # TradeVolume rate older than this is re-read before an order is signed
    account_lock_dir: str | None = None  # None: $VG_ACCOUNT_LOCK_DIR or ~/.volatility_ghost/locks
    account_label: str | None = None  # operator-declared Kraken account (see KrakenSpotClient.account_id)
    migrate_host: bool = False  # operator's explicit decision to move this account's ledger to this host

    def __post_init__(self) -> None:
        if self.account_label is not None and not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", self.account_label):
            raise ValueError("account_label must be 1-64 characters of [A-Za-z0-9_.-]")


class KrakenSpotClient(ExchangeClient):
    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_key: str,
        api_secret: str,
        instruments: KrakenInstrumentMap,
        settings: KrakenSettings,
        base_url: str = "https://api.kraken.com",
        *,
        clock: Any = None,
        dispatch_authority: ExecutionAuthority | None = None,
    ):
        """``dispatch_authority`` approves every AddOrder and CancelOrder
        immediately before it is signed (K251-01/-07): the runtime's
        ``OrderManager`` binds a :class:`JournalAuthority`. Without an
        authority no order is placed and no order is cancelled. Only Kraken's
        production endpoint or a loopback host (tests) is accepted."""
        if not api_key or not api_secret:
            raise ValueError("Kraken credentials are required")
        base64.b64decode(api_secret, validate=True)  # fail fast on a malformed secret
        if settings.account_history_start.tzinfo is None:
            raise ValueError("account_history_start must carry a time zone")
        self.session = session
        self.api_key = api_key
        self._secret = api_secret
        self.instruments = instruments
        self.settings = settings
        self.base_url = base_url.rstrip("/")
        if not endpoint_allowed(self.base_url):
            raise ValueError(f"{self.base_url} is neither Kraken's production REST endpoint nor a loopback test venue")
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.history_start = settings.account_history_start
        self.dispatch_authority = dispatch_authority
        self._fee_ceiling: dict[str, tuple[Decimal, float]] = {}  # symbol -> (max(taker, maker), monotonic time read)
        self._nonce = 0
        self._private_lock = asyncio.Lock()
        self._banned_until = 0.0
        self._counter = 0.0
        self._counter_at = time.monotonic()
        self._txids: dict[str, str] = {}  # our id -> Kraken txid
        self._ours: dict[str, str] = {}  # Kraken cl_ord_id -> our id
        self.register_client_ids(settings.known_client_ids)

    # ----------------------------------------------------------- identity
    def bind_dispatch_authority(self, ledger: Any, fence: Any) -> None:
        """Called by ``OrderManager``: every order this client sends or cancels
        must pass a :class:`JournalAuthority` on that ledger and fence.
        Rebinding to the same journal keeps it (and its one-send record);
        any other authority is never silently replaced."""
        current = self.dispatch_authority
        if isinstance(current, JournalAuthority) and current.ledger is ledger and current.fence is fence:
            return
        if current is not None:
            raise RuntimeError("this Kraken client already has a different dispatch authority")
        # Rev.2.5.2 review: exclusivity is per venue account, not per ledger file.
        account = self.account_id()
        simulated = self.base_url.rstrip("/") != PRODUCTION_REST
        lock = AccountLock(account, self.settings.account_lock_dir, simulated=simulated).acquire()
        try:
            bind_ledger_to_account(ledger, account, migrate_host=self.settings.migrate_host)
        except Exception:
            lock.release()
            raise
        self._account_lock: AccountLock | None = lock
        self.dispatch_authority = JournalAuthority(ledger, fence, fee_floor=self.known_fee_ceiling)

    def release_account(self) -> None:
        """Give up the account: the execution authority is unbound first, then
        the lock released - this client sends nothing afterwards until it is
        bound (and the lock re-taken) again."""
        self.dispatch_authority = None
        lock = getattr(self, "_account_lock", None)
        if lock is not None:
            lock.release()
            self._account_lock = None

    def account_id(self) -> str:
        """Non-secret identity of the Kraken account this client acts for.

        Kraken's API does not expose an account identifier, and one account can
        hold many API keys. The operator therefore declares the account
        (``KrakenSettings.account_label``; every key of one account must use the
        same label); the identity, the account lock and the ledger binding follow
        the account, not the key, so a key rotation keeps its ledger and its
        orders. Without a label the identity falls back to a hash of the key,
        which excludes only processes using that same key."""
        if self.settings.account_label:
            return "kraken:" + self.settings.account_label
        return "kraken:key-" + hashlib.sha256(self.api_key.encode()).hexdigest()[:16]

    def journals_send_authorization(self) -> bool:
        return True  # JournalAuthority writes the ledger authorisation before signing

    def register_client_orders(self, client_order_ids: Iterable[str]) -> None:
        """Make our order ids attributable. ``OrderManager`` registers every
        ledger order on restore and each new order before dispatch; a lookup
        or cancel by id registers that id too."""
        for cid in client_order_ids:
            self._ours[kraken_client_id(cid)] = cid

    register_client_ids = register_client_orders

    def capabilities(self) -> VenueCapabilities:
        return VenueCapabilities(
            venue="kraken",
            enforces_request_deadline=True,
            max_request_deadline_seconds=MAX_DEADLINE_SECONDS - self.settings.max_clock_skew_seconds,
            activity_audit=True,
            history_visibility_seconds=self.settings.history_visibility_seconds,
            history_retention_seconds=self.settings.history_retention_seconds,
            max_clock_skew_seconds=self.settings.max_clock_skew_seconds,
            order_history_audit=True,
            # K251-09: Kraken documents no maximum delay before an order or fill is visible in its
            # history; measured samples cannot establish one. Authoritative VOID is unavailable for
            # Kraken: an UNKNOWN order stays UNKNOWN and contained until the venue's own record resolves it.
            finality_evidence=None,
        )

    # ------------------------------------------------------------- orders
    async def place_market_order(self, symbol: str, side: str, quantity: str, client_order_id: str, *, expires_at: datetime | None = None) -> LiveOrderResult:
        return await self._add(symbol, client_order_id, {"type": side.lower(), "ordertype": "market", "volume": quantity}, expires_at)

    async def place_limit_order(
        self, symbol: str, side: str, quantity: str, price: str, client_order_id: str, time_in_force: str = "GTC", *, expires_at: datetime | None = None
    ) -> LiveOrderResult:
        tif = time_in_force.upper()
        if tif not in {"GTC", "IOC", "FOK"}:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=f"unsupported time in force {time_in_force} (not sent)", not_sent=True)
        return await self._add(symbol, client_order_id, {"type": side.lower(), "ordertype": "limit", "volume": quantity, "price": price, "timeinforce": tif}, expires_at)

    async def place_stop_order(
        self, symbol: str, side: str, quantity: str, trigger_price: str, client_order_id: str, limit_price: str | None = None, *, expires_at: datetime | None = None
    ) -> LiveOrderResult:
        params: dict[str, Any] = {"type": side.lower(), "volume": quantity, "price": trigger_price, "trigger": "last", "timeinforce": "GTC"}
        if limit_price is not None:
            params.update({"ordertype": "stop-loss-limit", "price2": limit_price})
        else:
            params["ordertype"] = "stop-loss"
        return await self._add(symbol, client_order_id, params, expires_at)

    def _intent_from_body(self, client_order_id: str, body: dict[str, Any]) -> OrderIntent:
        """The canonical intent of exactly this request (what would be signed)."""
        problem = check_order_body(body)
        if problem:
            raise ValueError(problem)
        if body["cl_ord_id"] != kraken_client_id(client_order_id):
            raise ValueError("cl_ord_id does not belong to this client order id")
        pair = self.instruments.pair(str(body["pair"]))
        if body["pair"] != pair.altname:
            raise ValueError(f"pair {body['pair']!r} is not the canonical name {pair.altname}")
        kind = str(body["ordertype"])
        order_type = _ORDER_TYPES[kind]
        limit = trigger = None
        if kind == "limit":
            limit = body["price"]
        elif kind == "stop-loss":
            trigger = body["price"]
        elif kind == "stop-loss-limit":
            trigger, limit = body["price"], body["price2"]
        return OrderIntent.build(
            venue="kraken", account=self.account_id(), symbol=pair.symbol, side=str(body["type"]), order_type=order_type.value,
            quantity=body["volume"], limit_price=limit, trigger_price=trigger, time_in_force=body.get("timeinforce"),
            client_order_id=client_order_id, expires_at=datetime.fromisoformat(str(body["deadline"]).replace("Z", "+00:00")),
        )

    def _order_body(self, symbol: str, client_order_id: str, params: dict[str, Any], expires_at: datetime | None) -> dict[str, Any] | str:
        """The exact AddOrder body, or why it must not be sent. A body is never
        built without a deadline (K25-05)."""
        if expires_at is None:
            return "no dispatch deadline (expires_at) - every Kraken order must carry one (not sent)"
        if params.get("type") not in {"buy", "sell"}:
            return "side must be buy or sell (not sent)"
        try:
            pair = self.instruments.pair(symbol)
        except KeyError as exc:
            return f"{exc} (not sent)"
        if pair.status != "online":
            return f"{pair.symbol} is {pair.status} on Kraken (not sent)"
        if expires_at.tzinfo is None:
            return "dispatch deadline without a time zone (not sent)"
        remaining = (expires_at - self.clock()).total_seconds()
        if not MIN_DEADLINE_SECONDS + self.settings.max_clock_skew_seconds <= remaining <= MAX_DEADLINE_SECONDS - self.settings.max_clock_skew_seconds:
            return f"request deadline {remaining:.1f}s ahead is outside Kraken's accepted window (not sent)"
        # Fixed keys always win over caller parameters; the result must then be
        # exactly the canonical body of the intent it expresses.
        body: dict[str, Any] = {k: (str(v) if isinstance(v, (int, Decimal)) and not isinstance(v, bool) else v) for k, v in params.items()}
        body.update({"pair": pair.altname, "cl_ord_id": kraken_client_id(client_order_id), "oflags": "fciq"})
        body["deadline"] = expires_at.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        problem = check_order_body(body)
        if problem:
            return f"{problem} (not sent)"
        try:
            rebuilt = self.body_from_intent(self._intent_from_body(client_order_id, body))
        except (KeyError, ValueError, ArithmeticError) as exc:
            return f"order body cannot be expressed as an intent: {exc} (not sent)"
        if set(rebuilt) != set(body) or any(
            (Decimal(rebuilt[k]) != Decimal(body[k])) if k in ("volume", "price", "price2") else rebuilt[k] != body[k] for k in body
        ):
            return "order body does not express its intent exactly (not sent)"
        return rebuilt  # what is signed is always the canonical rendering of the intent

    def body_from_intent(self, intent: OrderIntent) -> dict[str, Any]:
        """The one AddOrder body that expresses ``intent`` (key order fixed)."""
        kind = {v.value: k for k, v in _ORDER_TYPES.items()}[intent.order_type]
        body: dict[str, Any] = {"type": intent.side, "ordertype": kind, "volume": intent.quantity}
        if kind == "limit":
            body.update({"price": intent.limit_price, "timeinforce": intent.time_in_force})
        elif kind == "stop-loss":
            body.update({"price": intent.trigger_price, "trigger": "last", "timeinforce": "GTC"})
        elif kind == "stop-loss-limit":
            body.update({"price": intent.trigger_price, "trigger": "last", "timeinforce": "GTC", "price2": intent.limit_price})
        body.update({"pair": self.instruments.pair(intent.symbol).altname, "cl_ord_id": kraken_client_id(intent.client_order_id), "oflags": "fciq"})
        body["deadline"] = datetime.fromisoformat(intent.expires_at).astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return body

    async def validate_order(self, symbol: str, client_order_id: str, params: dict[str, Any], expires_at: datetime | None) -> tuple[bool, str]:
        """Kraken ``validate=true``: the venue checks the exact body this
        client would send, and places nothing (conformance, Phase I-B)."""
        body = self._order_body(symbol, client_order_id, params, expires_at)
        if isinstance(body, str):
            return False, body
        response = await self._private("/0/private/AddOrder", {**body, "validate": "true"})
        return response.ok, response.describe() if not response.ok else json.dumps(response.result, default=str)

    async def _add(self, symbol: str, client_order_id: str, params: dict[str, Any], expires_at: datetime | None) -> LiveOrderResult:
        if expires_at is None:
            # K25-05: every Kraken order carries a bounded dispatch deadline, whoever calls the adapter.
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="no dispatch deadline (expires_at) - every Kraken order must carry one (not sent)", not_sent=True)
        body = self._order_body(symbol, client_order_id, params, expires_at)
        if isinstance(body, str):
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=body, not_sent=True)
        authority = self.dispatch_authority
        if authority is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="dispatch not authorised: no execution authority configured (not sent)", not_sent=True)
        # Refreshed with a margin, so the rate cannot expire between here and the
        # authority's check at the send boundary (rate-limit waits included).
        if isinstance(authority, JournalAuthority) and authority.fee_floor is not None and self.known_fee_ceiling(symbol, margin=FEE_REFRESH_MARGIN_SECONDS) is None:
            try:
                await self.refresh_fee_ceiling(symbol)
            except (ConnectionError, MalformedVenueData, KeyError) as exc:
                return LiveOrderResult(OrderStatus.REJECTED, client_order_id, not_sent=True,
                                       reason=f"dispatch not authorised: account fee rate unavailable ({exc}) (not sent)")
        self.register_client_ids([client_order_id])

        def approve(sent: dict[str, Any]) -> str | None:
            # The verdict is on the exact parameters about to be encoded and signed.
            try:
                intent = self._intent_from_body(client_order_id, sent)
            except (KeyError, ValueError, ArithmeticError) as exc:
                return f"the outgoing body is not a canonical order: {exc}"
            if urlencode(self.body_from_intent(intent)) != urlencode(sent):
                return "the outgoing body is not the canonical rendering of its intent"
            return authority.authorize_submit(intent)

        response = await self._private("/0/private/AddOrder", body, authorize=approve)
        if response.not_sent:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=response.describe().split(":", 2)[-1], not_sent=True)
        if response.uncertain:
            logger.warning("order_submit_uncertain", extra={"exchange": "kraken", "client_order_id": client_order_id, "detail": response.describe()})
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"submit outcome unknown: {response.describe()}")
        if response.errors:
            if response.definitive_rejection:
                return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason=response.describe(), raw=response.payload)
            logger.warning("order_submit_uncertain", extra={"exchange": "kraken", "client_order_id": client_order_id, "detail": response.describe()})
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"submit answer not a definitive rejection: {response.describe()}", raw=response.payload)
        result = response.result
        txids = result.get("txid") if isinstance(result, dict) else None
        if not isinstance(txids, list) or len(txids) != 1 or not isinstance(txids[0], str) or not txids[0]:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"AddOrder answer without exactly one txid: {result!r}"[:300], raw=response.payload)
        self._txids[client_order_id] = str(txids[0])
        state = await self.get_order(symbol, client_order_id)
        if state.status is OrderStatus.UNKNOWN:
            # The venue issued a txid: the order exists. Its state lookup
            # lagged; report it accepted (terms from our request).
            return LiveOrderResult(OrderStatus.ACCEPTED, client_order_id, exchange_order_id=str(txids[0]), raw=response.payload)
        return state

    async def cancel_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        self.register_client_orders([client_order_id])
        authority = self.dispatch_authority
        if authority is None:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="cancel not authorised: no execution authority configured (not sent)", not_sent=True)
        venue, account = "kraken", self.account_id()
        response = await self._private(
            "/0/private/CancelOrder", {"cl_ord_id": kraken_client_id(client_order_id)},
            authorize=lambda _sent: authority.authorize_cancel(venue, account, client_order_id),
        )
        if response.not_sent:
            # Never sent: the order is exactly as it was. Report its state, flagged.
            state = await self.get_order(symbol, client_order_id)
            # (an UNKNOWN lookup keeps its UNKNOWN status; the reason always says the cancel was not sent)
            return replace(state, reason=f"cancel not sent: {response.describe().split(':', 2)[-1]}", not_sent=True)
        if response.errors and not response.uncertain:
            logger.info("cancel_not_applied", extra={"client_order_id": client_order_id, "detail": response.describe()})
        # A cancel may race a fill or be pending: the order record is the truth.
        return await self.get_order(symbol, client_order_id)

    async def get_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        self.register_client_orders([client_order_id])
        cl = kraken_client_id(client_order_id)
        txid = self._txids.get(client_order_id)
        if txid is not None:
            response = await self._private("/0/private/QueryOrders", {"txid": txid})
            if response.ok and txid in (response.result or {}):
                return self._result(response.result[txid], txid)
            if response.uncertain:
                return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"order status unavailable: {response.describe()}")
        for path, key in (("/0/private/OpenOrders", "open"), ("/0/private/ClosedOrders", "closed")):
            response = await self._private(path, {"cl_ord_id": cl})
            if not response.ok:
                return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason=f"order status unavailable: {response.describe()}")
            for found_txid, order in ((response.result or {}).get(key) or {}).items():
                if order.get("cl_ord_id") == cl:  # never trust that the server applied the filter
                    self._txids[client_order_id] = str(found_txid)
                    return self._result(order, str(found_txid))
        return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order_not_found")

    def _result(self, order: dict[str, Any], txid: str) -> LiveOrderResult:
        """Kraken order record -> result. Every economic field is parsed
        strictly; a record that is missing, malformed, non-finite or
        internally inconsistent maps to UNKNOWN with no economic fields at all
        (K25-03 class) - never a FILLED with a guessed price or fee."""
        raw = {"venue": "kraken", "txid": txid, "order": dict(order) if isinstance(order, dict) else order}  # K25-15
        cl = order.get("cl_ord_id") if isinstance(order, dict) else None
        cid = self._ours.get(str(cl)) if cl else None
        name = cid or f"kraken:{cl or txid}"
        try:
            fields = self._order_fields(order, txid)
        except MalformedVenueData as exc:
            return LiveOrderResult(OrderStatus.UNKNOWN, name, exchange_order_id=txid, reason=f"malformed venue order record: {exc}", raw=raw)
        return LiveOrderResult(client_order_id=name, exchange_order_id=txid, raw=raw, **fields)

    def _order_fields(self, order: Any, txid: str) -> dict[str, Any]:
        if not isinstance(order, dict) or not isinstance(order.get("descr"), dict):
            raise MalformedVenueData(f"order {txid}: not an object with descr")
        descr = order["descr"]
        where = f"order {txid}"
        vol, executed = _strict(order, "vol", where), _strict(order, "vol_exec", where)
        cost, fee = _strict(order, "cost", where), _strict(order, "fee", where)
        if vol <= 0 or executed < 0 or executed > vol:
            raise MalformedVenueData(f"{where}: vol {vol}, vol_exec {executed} inconsistent")
        if cost < 0 or (executed > 0) != (cost > 0):
            raise MalformedVenueData(f"{where}: cost {cost} inconsistent with vol_exec {executed}")
        if abs(fee) > cost:
            raise MalformedVenueData(f"{where}: fee {fee} exceeds the executed cost {cost}")
        status_text = order.get("status")
        if status_text == "closed":
            status = OrderStatus.FILLED if executed == vol else OrderStatus.EXPIRED
        elif status_text in ("pending", "open"):
            status = OrderStatus.PARTIALLY_FILLED if executed > 0 else OrderStatus.ACCEPTED
        elif status_text == "canceled":
            status = OrderStatus.CANCELED
        elif status_text == "expired":
            status = OrderStatus.EXPIRED
        else:
            raise MalformedVenueData(f"{where}: unknown status {status_text!r}")
        side = descr.get("type")
        if side not in ("buy", "sell"):
            raise MalformedVenueData(f"{where}: side {side!r}")
        try:
            pair = self.instruments.pair(str(descr.get("pair", "")))
        except KeyError:
            raise MalformedVenueData(f"{where}: unknown pair {descr.get('pair')!r}") from None
        order_type = _ORDER_TYPES.get(str(descr.get("ordertype", "")))
        limit = trigger = None
        if order_type is OrderType.LIMIT:
            limit = _strict(descr, "price", where)
        elif order_type is OrderType.STOP_MARKET:
            trigger = _strict(descr, "price", where)
        elif order_type is OrderType.STOP_LIMIT:
            trigger, limit = _strict(descr, "price", where), _strict(descr, "price2", where)
        for value in (limit, trigger):
            if value is not None and value <= 0:
                raise MalformedVenueData(f"{where}: non-positive price {value}")
        if executed > 0 and limit is not None:
            # A limit order cannot execute through its limit (cost rounded to cost_decimals).
            # cost is a sum of per-fill rounded costs: allow rounding per fill (bounded at 1 bp)
            slack = Decimal(1).scaleb(-pair.cost_decimals) + executed * limit * Decimal("0.0001")
            if (side == "buy" and cost > executed * limit + slack) or (side == "sell" and cost < executed * limit - slack):
                raise MalformedVenueData(f"{where}: cost {cost} for {executed} is through the {side} limit {limit}")
        opened = _when(order.get("opentm"))
        if opened is None:
            raise MalformedVenueData(f"{where}: no opentm")
        closed = _when(order.get("closetm")) if status_text not in ("pending", "open") else None
        if status_text not in ("pending", "open") and closed is None:
            raise MalformedVenueData(f"{where}: terminal without closetm")
        tif = order.get("time_in_force")
        return {
            "status": status,
            "reason": str(order["reason"]) if order.get("reason") else None,
            "filled_quantity": executed,
            "average_price": cost / executed if executed > 0 else None,
            "cumulative_fee": fee,
            # The order record's fee is stated in quote (docs). The asset actually
            # charged is only on the Ledgers entry; fills are booked from there.
            "fee_asset": pair.quote,
            "side": side,
            "order_type": order_type.value if order_type else None,
            "quantity": vol,
            "limit_price": limit,
            "trigger_price": trigger,
            "time_in_force": str(tif).upper() if tif else None,
            "created_at": opened,
            "updated_at": closed or opened,
        }

    # ----------------------------------------------------------- balances
    async def get_balance_detail(self) -> dict[str, AssetBalance]:
        response = await self._private("/0/private/BalanceEx", {})
        if not response.ok:
            raise ConnectionError(f"kraken balances unavailable: {response.describe()}")
        return self._balances(response.result)

    def _balances(self, result: Any) -> dict[str, AssetBalance]:
        """BalanceEx -> balances. Every spot entry must carry a finite,
        non-negative ``balance`` and ``hold_trade`` with ``hold_trade <=
        balance``; one canonical asset may not appear twice. Anything else is
        malformed venue evidence and raises (K25-03) - never a zero."""
        if not isinstance(result, dict):
            raise MalformedVenueData(f"BalanceEx result is not an object: {type(result).__name__}")
        detail: dict[str, AssetBalance] = {}
        for asset_id, entry in result.items():
            if not isinstance(asset_id, str) or not asset_id:
                raise MalformedVenueData(f"BalanceEx asset id {asset_id!r}")
            if "." in asset_id:
                continue  # earn/staking sub-balances (.F/.S/.M/.B/.T) are read-only, not spot-tradable
            if not isinstance(entry, dict):
                raise MalformedVenueData(f"BalanceEx {asset_id}: entry is not an object")
            total, held = _strict(entry, "balance", asset_id), _strict(entry, "hold_trade", asset_id)
            if total < 0 or held < 0 or held > total:
                raise MalformedVenueData(f"BalanceEx {asset_id}: balance {total}, hold_trade {held} is inconsistent")
            name = self.instruments.asset(asset_id)
            if not name or not name.isalnum():
                raise MalformedVenueData(f"BalanceEx {asset_id}: no canonical asset code")
            if name in detail:
                raise MalformedVenueData(f"BalanceEx reports {name} twice ({asset_id})")
            if total != 0:
                detail[name] = AssetBalance(name, total - held, held)
        return detail

    async def fee_rates(self, symbol: str) -> tuple[Decimal, Decimal]:
        """(taker, maker) fee rate for ``symbol`` from TradeVolume (Kraken
        reports percentages; AssetPairs fee tables are deprecated)."""
        pair = self.instruments.pair(symbol)
        response = await self._private("/0/private/TradeVolume", {"pair": pair.altname})
        if not response.ok or not isinstance(response.result, dict):
            raise ConnectionError(f"kraken TradeVolume unavailable: {response.describe()}")
        rates = []
        for key in ("fees", "fees_maker"):
            table = response.result.get(key)
            entry = table.get(pair.pair_id) or table.get(pair.altname) if isinstance(table, dict) else None
            if not isinstance(entry, dict):
                raise MalformedVenueData(f"TradeVolume: no {key} entry for {pair.altname}")
            percent = _strict(entry, "fee", f"TradeVolume {key}")
            if not Decimal("0") <= percent < Decimal("100"):
                raise MalformedVenueData(f"TradeVolume {key}: fee {percent}% out of range")
            rates.append(percent / 100)
        return rates[0], rates[1]

    async def refresh_fee_ceiling(self, symbol: str) -> Decimal:
        """Read the account's current fee rates for ``symbol`` (TradeVolume) and
        keep the higher one as the floor every reservation must allow for."""
        taker, maker = await self.fee_rates(symbol)
        ceiling = max(taker, maker)
        self._fee_ceiling[symbol] = (ceiling, time.monotonic())
        return ceiling

    def known_fee_ceiling(self, symbol: str, margin: float = 0.0) -> Decimal | None:
        """The account's fee ceiling for ``symbol`` if read within the maximum
        age (less ``margin``), else None."""
        entry = self._fee_ceiling.get(symbol)
        if entry is None or time.monotonic() - entry[1] > self.settings.fee_rate_max_age_seconds - margin:
            return None
        return entry[0]

    async def get_account_balances(self) -> dict[str, Decimal]:
        return {asset: b.total for asset, b in (await self.get_balance_detail()).items() if b.total > 0}

    async def get_exchange_info(self) -> dict[str, Any]:
        response = await self._public("/0/public/AssetPairs", {})
        return response.payload if response.ok else {}

    async def sync_time(self) -> int:
        """Venue clock minus ours (ms), against the request's midpoint.
        ``unixtime`` has 1 s resolution: the answer is good to +-1000 ms plus
        half the round trip (:meth:`clock_offset` reports both). Raises if the
        venue time is unavailable - never a fabricated zero."""
        offset, _ = await self.clock_offset()
        return offset

    async def clock_offset(self) -> tuple[int, int]:
        sent = time.time_ns() // 1_000_000
        response = await self._public("/0/public/Time", {})
        received = time.time_ns() // 1_000_000
        try:
            venue_ms = int(response.result["unixtime"]) * 1000 if response.ok else None
        except (KeyError, TypeError, ValueError):
            venue_ms = None
        if venue_ms is None:
            raise ConnectionError(f"kraken time unavailable: {response.describe()}")
        offset = venue_ms + 500 - (sent + received) // 2  # unixtime truncates: its midpoint is +500 ms
        uncertainty = 500 + (received - sent) // 2
        logger.info("exchange_time_checked", extra={"exchange": "kraken", "offset_ms": offset, "uncertainty_ms": uncertainty})
        return offset, uncertainty

    # ----------------------------------------------------------- evidence
    async def account_activity(self, start: datetime, end: datetime) -> AccountActivity:
        """Complete venue record for ``[start, end]``; see module docstring.

        Ordering matters: ``OpenOrders`` is read first, then ``ClosedOrders``
        up to *after* that read, so an order that was live in the window and
        closed at any time before the snapshot is in one list or the other.
        History endpoints take whole seconds, so bounds are widened outward
        and records are filtered here."""
        if start < self.history_start:
            raise CapabilityUnavailable(f"window starts before this account's history ({self.history_start.isoformat()})")
        pages = 0
        problems: list[str] = []
        lo, hi = _floor_epoch(start) - 1, _ceil_epoch(end)  # Kraken: start exclusive, end inclusive, integers
        ledger_lo, ledger_hi = _floor_epoch(start - LEDGER_MATCH_MARGIN) - 1, _ceil_epoch(end + LEDGER_MATCH_MARGIN)
        try:
            open_raw = await self._open_orders()
            pages += 1
            snapshot = self.clock()
            closed_raw, n = await self._paged("/0/private/ClosedOrders", "closed", {"start": str(lo), "end": str(_ceil_epoch(snapshot) + 1), "closetime": "close"})
            pages += n
            trades_raw, n = await self._paged("/0/private/TradesHistory", "trades", {"start": str(lo), "end": str(hi), "consolidate_taker": "true"})
            pages += n
            ledger_raw, n = await self._paged("/0/private/Ledgers", "ledger", {"start": str(ledger_lo), "end": str(ledger_hi)})
            pages += n
            balances_resp = await self._private("/0/private/BalanceEx", {})
            if not balances_resp.ok:
                raise _Incomplete(f"BalanceEx: {balances_resp.describe()}")
            try:
                balances = self._balances(balances_resp.result)
            except MalformedVenueData as exc:
                raise _Incomplete(f"BalanceEx: {exc}") from None
            pages += 1
            missing = sorted({str(t.get("ordertxid")) for t in trades_raw.values()} - set(closed_raw) - set(open_raw))
            known = await self._query_orders(missing)
            pages += (len(missing) + 49) // 50
        except _Incomplete as exc:
            problems.append(str(exc))
            trades_raw, ledger_raw, closed_raw, open_raw, known, balances = {}, {}, {}, {}, {}, {}
        as_of = self.clock()
        open_raw = {txid: o for txid, o in open_raw.items() if txid not in closed_raw}  # closed after the snapshot: closed wins
        orders = {**known, **open_raw, **closed_raw}

        movements: list[BalanceMovement] = []
        fees_by_ref: dict[str, list[BalanceMovement]] = {}
        legs_by_ref: dict[str, int] = {}
        for ledger_id, entry in ledger_raw.items():
            try:
                found = self._movements(ledger_id, entry)
            except (KeyError, ValueError, InvalidOperation):
                problems.append(f"ledger entry {ledger_id} could not be parsed")
                continue
            for m in found:
                legs_by_ref[m.reference] = legs_by_ref.get(m.reference, 0) + 1
                if m.kind == "fee":
                    fees_by_ref.setdefault(m.reference, []).append(m)
                if start <= m.timestamp <= end:
                    movements.append(m)

        trades: list[VenueTrade] = []
        for trade_id, t in trades_raw.items():
            trade = self._trade(trade_id, t, orders)
            if trade is None:
                problems.append(f"trade {trade_id} could not be parsed")
                continue
            if not start <= trade.timestamp <= end:
                continue
            charged = fees_by_ref.get(trade.trade_id, [])
            if not legs_by_ref.get(trade.trade_id):
                problems.append(f"trade {trade_id} has no ledger entries yet")
                continue
            if len(charged) > 1:
                problems.append(f"trade {trade_id} has {len(charged)} fee entries")
                continue
            if charged:
                # AGENTS §5: fciq is a request; book the asset Kraken charged.
                fee = charged[0]
                if fee.asset == trade.fee_asset and -fee.amount != trade.fee:
                    problems.append(f"trade {trade_id} fee {trade.fee} != ledger fee {-fee.amount}")
                    continue
                trade = replace(trade, fee=-fee.amount, fee_asset=fee.asset)
            elif trade.fee != 0:
                problems.append(f"trade {trade_id} reports fee {trade.fee} with no ledger fee entry")
                continue
            trades.append(trade)

        history: list[LiveOrderResult] = []
        for txid, o in closed_raw.items():  # every order closed from `start` up to the snapshot
            r = self._result(o, txid)
            if r.status is OrderStatus.UNKNOWN or r.updated_at is None:
                problems.append(f"order {txid} could not be parsed")
            elif r.updated_at >= start:
                history.append(r)
        open_results = []
        for txid, o in open_raw.items():
            r = self._result(o, txid)
            if r.status is OrderStatus.UNKNOWN or r.created_at is None:
                problems.append(f"order {txid} could not be parsed")
            open_results.append(r)
            if r.updated_at is not None and r.updated_at <= end:
                history.append(r)
        return AccountActivity(
            start=start,
            end=end,
            complete=not problems,
            pages=pages,
            history_start=self.history_start,
            trades=tuple(sorted(trades, key=lambda t: t.timestamp)),
            movements=tuple(sorted(movements, key=lambda m: m.timestamp)),
            open_orders=tuple(open_results),
            open_orders_complete=not problems,
            balances=balances,
            as_of=as_of,
            incomplete_reason="; ".join(problems) if problems else None,
            order_history=tuple(sorted(history, key=lambda r: (r.updated_at or as_of, r.client_order_id))),
            order_history_complete=not problems,
        )

    async def _paged(self, path: str, key: str, params: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """Completeness from what Kraken documents (K25-07), in two phases:

        1. one request *without* ``with_cursor`` returns ``count``, the number
           of records matching the query (the docs: ``count`` is 0 / null
           whenever ``with_cursor`` is set, so it can only come from here);
        2. ``with_cursor`` pages are followed until no ``cursor.next`` remains
           ("present when more results are available").

        Complete only if the cursor pages hold exactly ``count`` records and
        include every record of the counted first page. The window's end is
        fixed in the past, so a record appearing in between (visibility lag)
        makes the numbers disagree: incomplete, never silently short."""
        counted = await self._private(path, dict(params))
        if not counted.ok:
            raise _Incomplete(f"{path} count: {counted.describe()}")
        head = counted.result
        if not isinstance(head, dict) or not isinstance(head.get(key), dict):
            raise _Incomplete(f"{path} count: no '{key}' object")
        expected = head.get("count")
        if isinstance(expected, bool) or not isinstance(expected, int) or expected < 0:
            raise _Incomplete(f"{path}: no valid 'count' without with_cursor (completeness cannot be established)")
        records: dict[str, Any] = {}
        cursor: str | None = None
        for page in range(1, self.settings.max_pages + 1):
            body = {**params, "with_cursor": "true", **({"cursor": cursor} if cursor else {})}
            response = await self._private(path, body)
            if not response.ok:
                raise _Incomplete(f"{path} page {page}: {response.describe()}")
            result = response.result
            if not isinstance(result, dict) or not isinstance(result.get(key), dict):
                raise _Incomplete(f"{path} page {page}: no '{key}' object")
            chunk = result[key]
            overlap = set(chunk) & set(records)
            if overlap:
                raise _Incomplete(f"{path} page {page}: records repeated across pages ({sorted(overlap)[:3]})")
            records.update(chunk)
            if len(records) > expected:
                raise _Incomplete(f"{path}: more than the {expected} counted records")
            cursor_obj = result.get("cursor")
            if cursor_obj is not None and not isinstance(cursor_obj, dict):
                raise _Incomplete(f"{path} page {page}: malformed cursor {cursor_obj!r}")
            nxt = (cursor_obj or {}).get("next")
            if not nxt:
                if len(records) != expected:
                    raise _Incomplete(f"{path}: cursor ended with {len(records)} records, the venue counts {expected}")
                missing = set(head[key]) - set(records)
                if missing:
                    raise _Incomplete(f"{path}: counted records absent from the cursor pages ({sorted(missing)[:3]})")
                # K251-03: the same record read twice must say the same thing. Trades and ledger
                # entries are immutable; ClosedOrders holds only terminal (closed) orders.
                changed = sorted(rid for rid in head[key] if head[key][rid] != records[rid])
                if changed:
                    raise _Incomplete(f"{path}: records changed between reads of a closed window ({changed[:3]})")
                return records, page + 1
            if nxt == cursor:
                raise _Incomplete(f"{path} page {page}: cursor did not advance")
            cursor = str(nxt)
        raise _Incomplete(f"{path}: more than {self.settings.max_pages} pages")

    async def _open_orders(self) -> dict[str, Any]:
        """OpenOrders without ``limit`` returns every open order (documented);
        the answer must be exactly ``{"open": {...}}``."""
        response = await self._private("/0/private/OpenOrders", {})
        if not response.ok:
            raise _Incomplete(f"OpenOrders: {response.describe()}")
        result = response.result
        if not isinstance(result, dict) or not isinstance(result.get("open"), dict):
            raise _Incomplete("OpenOrders: no 'open' object")
        if result.get("cursor") is not None:
            raise _Incomplete("OpenOrders: the venue paginated an unlimited query (cursor present)")
        return dict(result["open"])

    async def _query_orders(self, txids: list[str]) -> dict[str, Any]:
        found: dict[str, Any] = {}
        for i in range(0, len(txids), 50):
            batch = txids[i : i + 50]
            response = await self._private("/0/private/QueryOrders", {"txid": ",".join(batch)})
            if not response.ok:
                raise _Incomplete(f"QueryOrders: {response.describe()}")
            found.update(response.result or {})
            absent = set(batch) - set(response.result or {})
            if absent:
                raise _Incomplete(f"orders of reported trades unknown to QueryOrders: {sorted(absent)[:3]}")
        return found

    def _trade(self, trade_id: str, t: dict[str, Any], orders: dict[str, Any]) -> VenueTrade | None:
        """Strict: finite positive quantity/price/cost, cost consistent with
        quantity x price to within the pair's cost rounding, finite fee no
        larger in magnitude than the cost (rebates included), boolean maker."""
        try:
            if not isinstance(t, dict):
                return None
            where = f"trade {trade_id}"
            pair = self.instruments.pair(str(t["pair"]))
            order = orders.get(str(t.get("ordertxid"))) or {}
            cl = order.get("cl_ord_id")
            cid = self._ours.get(str(cl)) if cl else None
            side = OrderSide(str(t["type"]))
            maker = t["maker"]
            if not isinstance(maker, bool):
                return None
            cost, quantity, price, fee = (_strict(t, k, where) for k in ("cost", "vol", "price", "fee"))
            if cost <= 0 or quantity <= 0 or price <= 0 or abs(fee) > cost:
                return None
            descr = order.get("descr") if isinstance(order.get("descr"), dict) else None
            if descr is not None:
                try:
                    order_pair = self.instruments.pair(str(descr.get("pair", "")))
                except KeyError:
                    return None
                if descr.get("type") != side.value or order_pair is not pair:
                    return None  # a trade contradicting its own order is not evidence of anything
            # cost is the venue's rounding of quantity x price; a consolidated trade's price is an
            # average that may itself be rounded to the pair's price decimals (one tick per unit).
            tolerance = Decimal(1).scaleb(-pair.cost_decimals) + quantity * Decimal(1).scaleb(-pair.pair_decimals) + quantity * price * Decimal("0.0001")
            if abs(cost - quantity * price) > tolerance:
                return None  # cost is the venue's rounding of quantity x price, not an independent number
            return VenueTrade(
                trade_id=str(trade_id),
                client_order_id=cid,
                exchange_order_id=str(t.get("ordertxid")),
                symbol=pair.symbol,
                side=side,
                quantity=quantity,
                price=price,
                fee=fee,
                fee_asset=pair.quote,  # TradesHistory states the fee in quote; the charged asset comes from Ledgers
                liquidity="maker" if maker else "taker",
                timestamp=_required_time(t["time"]),
                cost=cost,
            )
        except (KeyError, ValueError, InvalidOperation):
            return None

    def _movements(self, ledger_id: str, e: dict[str, Any]) -> list[BalanceMovement]:
        if not isinstance(e, dict):
            raise MalformedVenueData(f"ledger {ledger_id}: not an object")
        asset = self.instruments.asset(str(e["asset"]))
        amount = _strict(e, "amount", f"ledger {ledger_id}")
        fee = _strict(e, "fee", f"ledger {ledger_id}")  # documented field: missing is malformed, never 0
        kind = str(e["type"])
        refid = str(e["refid"])
        at = _required_time(e["time"])
        mapped = kind if kind in ("trade", "deposit", "withdrawal") else "adjustment"
        out = []
        if amount != 0:
            out.append(BalanceMovement(f"{ledger_id}:amount", asset, amount, mapped, refid, at))
        if fee != 0:
            out.append(BalanceMovement(f"{ledger_id}:fee", asset, -fee, "fee" if kind == "trade" else mapped, refid, at))
        return out

    # ---------------------------------------------------------- transport
    async def _spend(self, path: str) -> None:
        """Reserve this call's points on Kraken's counter and wait until they
        fit - *before* taking the private lock, so zero-cost AddOrder /
        CancelOrder (a separate venue limiter) never queue behind a history
        read that is waiting for the counter to decay."""
        cost = RATE_COSTS.get(path.rsplit("/", 1)[-1], 1.0)
        if cost == 0:
            return
        ceiling = self.settings.rate_counter_max - self.settings.rate_safety_margin
        decay = self.settings.rate_decay_per_second
        now = time.monotonic()
        # Linear model: the counter's level at `_counter_at` (which may lie in the future after a reservation).
        level = max(0.0, self._counter - (now - self._counter_at) * decay) if now >= self._counter_at else self._counter + (self._counter_at - now) * decay
        delay = max(0.0, (level + cost - ceiling) / decay)
        self._counter, self._counter_at = level + cost - delay * decay, now + delay
        if delay > 0:
            await asyncio.sleep(delay)

    def _next_nonce(self) -> str:
        # Microseconds: a burst of calls advances the nonce by 1 us each, so it
        # never runs meaningfully ahead of the wall clock and a restarted
        # process (or the conformance tool on the same key) still issues
        # larger nonces. Kraken rejects a nonce <= the last one for the key.
        self._nonce = max(self._nonce + 1, time.time_ns() // 1_000)
        return str(self._nonce)

    async def _public(self, path: str, params: dict[str, Any]) -> _Response:
        try:
            async with self.session.get(f"{self.base_url}{path}", params=params, timeout=aiohttp.ClientTimeout(total=self.settings.request_timeout), allow_redirects=False) as r:
                return _Response(r.status, _json(await r.text()), None)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            return _Response(None, None, f"{type(exc).__name__}: {exc}")

    async def _private(self, path: str, params: dict[str, Any], *, authorize: Callable[[dict[str, Any]], str | None] | None = None) -> _Response:
        """The only signed transport. ``authorize`` runs under the private lock
        immediately before signing, on the exact parameters that are then
        encoded: the verdict is taken at the final boundary, on the final bytes.

        Allowlisted endpoints only (Rev.2.5.2 review): reads freely; AddOrder
        and CancelOrder only with an authority verdict, except a strict,
        canonical ``validate=true`` AddOrder (the venue places nothing)."""
        sent = dict(params)
        if path in _WRITE_PATHS:
            if authorize is None:
                validate_only = path == "/0/private/AddOrder" and sent.get("validate") == "true"
                problem = check_order_body({k: v for k, v in sent.items() if k != "validate"}) if validate_only else "a venue write needs an execution-authority verdict"
                if problem:
                    return _Response.refused(f"{path}: {problem}")
        elif path not in _READ_PATHS:
            return _Response.refused(f"{path} is not an endpoint this adapter may call")
        await self._spend(path)
        async with self._private_lock:
            if time.monotonic() < self._banned_until:
                # Checked under the lock so a queued request cannot slip out after a lockout. Never sent: definite.
                # Before the authority: a send authorisation is recorded only for a request that is then signed.
                return _Response(429, {"error": ["EAPI:Rate limit exceeded (local backoff, not sent)"]}, None, not_sent=True)
            if authorize is not None:
                refusal = authorize(sent)
                if refusal:
                    return _Response.refused(refusal)
            nonce = self._next_nonce()
            postdata = urlencode({"nonce": nonce, **sent})
            headers = {
                "API-Key": self.api_key,
                "API-Sign": sign(path, nonce, postdata, self._secret),
                "Content-Type": "application/x-www-form-urlencoded; charset=utf-8",
            }
            try:
                async with self.session.post(
                    f"{self.base_url}{path}", data=postdata, headers=headers, timeout=aiohttp.ClientTimeout(total=self.settings.request_timeout),
                    allow_redirects=False,  # K251-04: signed requests never leave the configured endpoint
                ) as r:
                    response = _Response(r.status, _json(await r.text()), None)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning("exchange_request_uncertain", extra={"exchange": "kraken", "path": path, "error": str(exc)})
                return _Response(None, None, f"{type(exc).__name__}: {exc}")
        for error in response.errors:
            for prefix, seconds in _BACKOFF_ERRORS.items():
                if error.startswith(prefix):
                    self._banned_until = time.monotonic() + seconds
                    logger.error("exchange_rate_limited", extra={"exchange": "kraken", "error": error, "backoff_s": seconds})
        return response


def _json(text: str) -> Any:
    try:
        return json.loads(text, parse_float=Decimal)
    except ValueError:
        return None
