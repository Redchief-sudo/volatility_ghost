from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import urlencode

import aiohttp

from core.constants import OrderStatus
from execution.exchange.base import (
    AccountActivity,
    AssetBalance,
    CapabilityUnavailable,
    ExchangeClient,
    LiveOrderResult,
    VenueCapabilities,
)

logger = logging.getLogger(__name__)

_UNKNOWN_RET_CODES = frozenset({10000, 10016})  # server timeout / internal error
_TIMESTAMP_RET_CODE = 10002
_RATE_LIMIT_RET_CODE = 10006

_STATUS_MAP = {
    "Created": OrderStatus.ACCEPTED,
    "New": OrderStatus.ACCEPTED,
    "Untriggered": OrderStatus.ACCEPTED,
    "Triggered": OrderStatus.ACCEPTED,
    "PartiallyFilled": OrderStatus.PARTIALLY_FILLED,
    "Filled": OrderStatus.FILLED,
    "Cancelled": OrderStatus.CANCELED,
    "PartiallyFilledCanceled": OrderStatus.CANCELED,
    "Deactivated": OrderStatus.CANCELED,
    "Rejected": OrderStatus.REJECTED,
}


def _parse_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


class _Response:
    __slots__ = ("http_status", "payload", "transport_error")

    def __init__(self, http_status: int | None, payload: Any, transport_error: str | None):
        self.http_status = http_status
        self.payload = payload
        self.transport_error = transport_error

    @property
    def ret_code(self) -> int | None:
        if isinstance(self.payload, dict):
            try:
                return int(self.payload.get("retCode"))
            except (TypeError, ValueError):
                return None
        return None

    @property
    def uncertain(self) -> bool:
        if self.transport_error is not None or self.http_status is None or self.http_status >= 500:
            return True
        return self.ret_code in _UNKNOWN_RET_CODES or self.ret_code is None

    @property
    def ok(self) -> bool:
        return not self.uncertain and self.ret_code == 0


class BybitSpotClient(ExchangeClient):
    """Authenticated Bybit V5 Spot client (unified trading account)."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_key: str,
        api_secret: str,
        base_url: str = "https://api.bybit.com",
        *,
        recv_window_ms: int = 5_000,
        request_timeout: float = 10.0,
    ):
        if not api_key or not api_secret:
            raise ValueError("Bybit credentials are required")
        self.session = session
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.base_url = base_url.rstrip("/")
        self.recv_window = str(recv_window_ms)
        self.request_timeout = request_timeout
        self._time_offset_ms = 0
        self._banned_until = 0.0

    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str, *, expires_at: datetime | None = None
    ) -> LiveOrderResult:
        _refuse_deadline(expires_at)
        normalized_side = _normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell")
        return await self._submit(
            symbol,
            client_order_id,
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "side": normalized_side,
                "orderType": "Market",
                "qty": quantity,
                "marketUnit": "baseCoin",
                "orderLinkId": client_order_id,
            },
        )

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
        _refuse_deadline(expires_at)
        normalized_side = _normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell")
        tif = time_in_force.upper()
        return await self._submit(
            symbol,
            client_order_id,
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "side": normalized_side,
                "orderType": "Limit",
                "qty": quantity,
                "price": price,
                "timeInForce": "PostOnly" if tif == "PO" else tif,
                "orderLinkId": client_order_id,
            },
        )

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
        """Spot ``tpslOrder``: assets are occupied before trigger, so the stop
        cannot fail for lack of balance. (``StopOrder`` does not reserve
        assets until trigger and is deliberately not used.) Limit only: Bybit
        does not document market-type spot conditional orders."""
        _refuse_deadline(expires_at)
        normalized_side = _normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell")
        if limit_price is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="bybit spot protective stops must be stop-limit")
        return await self._submit(
            symbol,
            client_order_id,
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "side": normalized_side,
                "orderType": "Limit",
                "qty": quantity,
                "price": limit_price,
                "triggerPrice": trigger_price,
                "orderFilter": "tpslOrder",
                "timeInForce": "GTC",
                "orderLinkId": client_order_id,
            },
        )

    async def _submit(self, symbol: str, client_order_id: str, params: dict[str, Any]) -> LiveOrderResult:
        response = await self._request("POST", "/v5/order/create", params)
        if response.uncertain:
            logger.warning(
                "order_submit_uncertain",
                extra={"exchange": "bybit", "client_order_id": client_order_id, "ret_code": response.ret_code},
            )
            return await self.get_order(symbol, client_order_id)
        if not response.ok:
            return LiveOrderResult(
                OrderStatus.REJECTED,
                client_order_id,
                reason=str(response.payload.get("retMsg", "exchange rejected order")),
                raw=response.payload,
            )
        # Creation ack carries no fill data; fetch authoritative state.
        state = await self.get_order(symbol, client_order_id)
        if state.status is OrderStatus.UNKNOWN:
            result = response.payload.get("result") or {}
            return LiveOrderResult(
                OrderStatus.ACCEPTED,
                client_order_id,
                exchange_order_id=str(result.get("orderId")) if result.get("orderId") else None,
                raw=response.payload,
            )
        return state

    async def cancel_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        response = await self._request(
            "POST", "/v5/order/cancel", {"category": "spot", "symbol": symbol.upper(), "orderLinkId": client_order_id}
        )
        if not response.ok and not response.uncertain:
            logger.info("cancel_not_applied", extra={"client_order_id": client_order_id, "ret_code": response.ret_code})
        # Whether the cancel landed, raced a fill, or timed out, the order
        # query is the source of truth.
        return await self.get_order(symbol, client_order_id)

    async def get_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        params = {"category": "spot", "symbol": symbol.upper(), "orderLinkId": client_order_id}
        for path in ("/v5/order/realtime", "/v5/order/history"):
            response = await self._request("GET", path, params)
            if response.uncertain:
                return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order status could not be established")
            if not response.ok:
                return LiveOrderResult(
                    OrderStatus.UNKNOWN, client_order_id, reason=str(response.payload.get("retMsg")), raw=response.payload
                )
            rows = (response.payload.get("result") or {}).get("list")
            if isinstance(rows, list) and rows:
                return self._order_from_row(rows[0], client_order_id, response.payload)
        return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order_not_found")

    async def get_exchange_info(self) -> dict[str, Any]:
        response = await self._request("GET", "/v5/market/instruments-info", {"category": "spot"}, signed=False)
        return response.payload if response.ok else {}

    async def get_account_balances(self) -> dict[str, Decimal]:
        """Total wallet balance per coin (includes amounts locked in orders)."""
        response = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
        if not response.ok:
            raise ConnectionError("bybit wallet balance unavailable")
        rows = (response.payload.get("result") or {}).get("list")
        if not isinstance(rows, list) or not rows:
            raise ConnectionError("bybit wallet payload missing list")
        result: dict[str, Decimal] = {}
        for entry in rows[0].get("coin") or []:
            asset = entry.get("coin")
            total = _parse_decimal(entry.get("walletBalance"))
            if asset and total is not None and total > 0:
                result[str(asset)] = total
        return result

    # ------------------------------------------------------------- evidence
    def capabilities(self) -> VenueCapabilities:
        """Not an approved execution venue (AGENTS.md section 6). Neither
        request-deadline enforcement nor audited account history is
        implemented or verified for this client, so fenced dispatch and
        automatic resolution of ambiguous orders are unavailable."""
        return VenueCapabilities(
            venue="bybit",
            enforces_request_deadline=False,
            max_request_deadline_seconds=None,
            activity_audit=False,
            history_visibility_seconds=0.0,
            history_retention_seconds=None,
            max_clock_skew_seconds=1.0,
        )

    async def account_activity(self, start: datetime, end: datetime) -> AccountActivity:
        raise CapabilityUnavailable("bybit client does not provide audited account activity")

    async def get_balance_detail(self) -> dict[str, AssetBalance]:
        response = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
        if not response.ok:
            raise ConnectionError("bybit wallet balance unavailable")
        rows = (response.payload.get("result") or {}).get("list") or [{}]
        detail: dict[str, AssetBalance] = {}
        for entry in rows[0].get("coin") or []:
            total = _parse_decimal(entry.get("walletBalance")) or Decimal("0")
            locked = _parse_decimal(entry.get("locked")) or Decimal("0")
            if entry.get("coin") and total > 0:
                detail[str(entry["coin"])] = AssetBalance(str(entry["coin"]), total - locked, locked)
        return detail

    async def get_free_balances(self) -> dict[str, Decimal]:
        """Balance available for new orders: walletBalance - locked."""
        response = await self._request("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"})
        if not response.ok:
            raise ConnectionError("bybit wallet balance unavailable")
        rows = (response.payload.get("result") or {}).get("list") or [{}]
        result: dict[str, Decimal] = {}
        for entry in rows[0].get("coin") or []:
            total = _parse_decimal(entry.get("walletBalance")) or Decimal("0")
            locked = _parse_decimal(entry.get("locked")) or Decimal("0")
            free = total - locked
            if entry.get("coin") and free > 0:
                result[str(entry["coin"])] = free
        return result

    async def sync_time(self) -> int:
        response = await self._request("GET", "/v5/market/time", {}, signed=False)
        if response.ok:
            server_ms = int(response.payload["result"]["timeNano"]) // 1_000_000
            self._time_offset_ms = server_ms - time.time_ns() // 1_000_000
            logger.info("exchange_time_synced", extra={"exchange": "bybit", "offset_ms": self._time_offset_ms})
        return self._time_offset_ms

    async def _request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        signed: bool = True,
        _retry: bool = True,
    ) -> _Response:
        if signed and time.monotonic() < self._banned_until:
            return _Response(429, {"retCode": _RATE_LIMIT_RET_CODE, "retMsg": "local rate-limit backoff in effect"}, None)
        params = params or {}
        timestamp = str(time.time_ns() // 1_000_000 + self._time_offset_ms)
        if method == "GET":
            body = urlencode(sorted(params.items()))
            url = f"{self.base_url}{path}?{body}" if body else f"{self.base_url}{path}"
            request_kwargs: dict[str, Any] = {}
        else:
            body = json.dumps(params, separators=(",", ":"))
            url = f"{self.base_url}{path}"
            request_kwargs = {"data": body}
        headers = {"Content-Type": "application/json"}
        if signed:
            signature = hmac.new(
                self._secret, f"{timestamp}{self.api_key}{self.recv_window}{body}".encode(), hashlib.sha256
            ).hexdigest()
            headers.update(
                {
                    "X-BAPI-API-KEY": self.api_key,
                    "X-BAPI-SIGN": signature,
                    "X-BAPI-TIMESTAMP": timestamp,
                    "X-BAPI-RECV-WINDOW": self.recv_window,
                }
            )
        try:
            async with self.session.request(
                method, url, headers=headers, timeout=aiohttp.ClientTimeout(total=self.request_timeout), **request_kwargs
            ) as response:
                result = _Response(response.status, await response.json(content_type=None), None)
                if response.status == 429 or result.ret_code == _RATE_LIMIT_RET_CODE:
                    reset = response.headers.get("X-Bapi-Limit-Reset-Timestamp")
                    wait = max(1.0, (int(reset) - time.time() * 1000) / 1000) if reset and reset.isdigit() else 5.0
                    self._banned_until = time.monotonic() + wait
                    logger.error("exchange_rate_limited", extra={"exchange": "bybit", "retry_after": wait})
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            logger.warning("exchange_request_uncertain", extra={"exchange": "bybit", "path": path, "error": str(exc)})
            return _Response(None, None, str(exc))
        if result.ret_code == _TIMESTAMP_RET_CODE and _retry:
            await self.sync_time()
            return await self._request(method, path, params, signed=signed, _retry=False)
        if not result.ok and not result.uncertain:
            logger.warning(
                "exchange_request_rejected",
                extra={"exchange": "bybit", "path": path, "status": result.http_status, "ret_code": result.ret_code},
            )
        return result

    @staticmethod
    def _order_from_row(order: dict[str, Any], client_order_id: str, raw: dict[str, Any]) -> LiveOrderResult:
        status = _STATUS_MAP.get(str(order.get("orderStatus", "")), OrderStatus.UNKNOWN)
        filled = _parse_decimal(order.get("cumExecQty"))
        avg = _parse_decimal(order.get("avgPrice"))
        if (avg is None or avg == 0) and filled and filled > 0:
            value = _parse_decimal(order.get("cumExecValue"))
            avg = value / filled if value is not None else None
        # Spot: cumFeeDetail {"<coin>": "<amount>"} supersedes the deprecated cumExecFee.
        fee, fee_asset = _parse_decimal(order.get("cumExecFee")), None
        detail = order.get("cumFeeDetail")
        if isinstance(detail, dict) and detail:
            parsed = {str(k): _parse_decimal(v) for k, v in detail.items() if _parse_decimal(v) is not None}
            nonzero = {k: v for k, v in parsed.items() if v}
            if len(nonzero) == 1:
                fee_asset, fee = next(iter(nonzero.items()))
            elif len(nonzero) > 1:
                fee, fee_asset = None, "MIXED"
            elif parsed:
                fee_asset, fee = next(iter(parsed.items()))
        return LiveOrderResult(
            status,
            client_order_id=str(order.get("orderLinkId") or client_order_id),
            exchange_order_id=str(order["orderId"]) if order.get("orderId") else None,
            reason=str(order.get("rejectReason")) if order.get("rejectReason") not in (None, "", "EC_NoError") else None,
            filled_quantity=filled,
            average_price=avg if avg and avg > 0 else None,
            cumulative_fee=fee,
            fee_asset=fee_asset,
            raw=raw,
        )


def _normalize_side(side: str) -> str | None:
    normalized = side.capitalize()
    return normalized if normalized in {"Buy", "Sell"} else None


def _refuse_deadline(expires_at: datetime | None) -> None:
    """This client does not implement a venue-enforced request deadline, so it
    refuses one rather than accepting it and leaving it unenforced (VG-10)."""
    if expires_at is not None:
        raise CapabilityUnavailable("bybit client does not enforce request deadlines")
