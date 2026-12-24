from __future__ import annotations

import asyncio
import hashlib
import hmac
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

# Binance error codes after which the order MAY have reached the matching
# engine. They must never be treated as a rejection.
_UNKNOWN_EXECUTION_CODES = frozenset({-1006, -1007})
_ORDER_NOT_FOUND_CODE = -2013
_TIMESTAMP_OUTSIDE_RECV_WINDOW = -1021

_STATUS_MAP = {
    "NEW": OrderStatus.ACCEPTED,
    "PENDING_NEW": OrderStatus.ACCEPTED,
    "PENDING_CANCEL": OrderStatus.ACCEPTED,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.EXPIRED,
    "EXPIRED_IN_MATCH": OrderStatus.EXPIRED,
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
    def uncertain(self) -> bool:
        """True when the request may or may not have been processed."""
        if self.transport_error is not None or self.http_status is None:
            return True
        if self.http_status >= 500:
            return True
        code = self.code
        return code in _UNKNOWN_EXECUTION_CODES

    @property
    def code(self) -> int | None:
        if isinstance(self.payload, dict) and "code" in self.payload:
            try:
                return int(self.payload["code"])
            except (TypeError, ValueError):
                return None
        return None


class BinanceSpotClient(ExchangeClient):
    """Authenticated Binance Spot client.

    * Uncertain outcomes (transport errors, HTTP 5xx, -1006/-1007) are mapped to
      ``UNKNOWN`` and resolved by querying the order, never assumed rejected.
    * Local clock is offset against ``/api/v3/time`` and resynced on -1021.
    * Fill price/fee come from ``cummulativeQuoteQty`` and ``fills``/``myTrades``.
    """

    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_key: str,
        api_secret: str,
        base_url: str = "https://api.binance.com",
        *,
        recv_window_ms: int = 5_000,
        request_timeout: float = 10.0,
    ):
        if not api_key or not api_secret:
            raise ValueError("Binance credentials are required")
        self.session = session
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.base_url = base_url.rstrip("/")
        self.recv_window_ms = recv_window_ms
        self.request_timeout = request_timeout
        self._time_offset_ms = 0
        self._banned_until = 0.0
        self.used_weight: int | None = None

    # ------------------------------------------------------------------ orders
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
                "symbol": symbol.upper(),
                "side": normalized_side,
                "type": "MARKET",
                "quantity": quantity,
                "newClientOrderId": client_order_id,
                "newOrderRespType": "FULL",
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
        return await self._submit(
            symbol,
            client_order_id,
            {
                "symbol": symbol.upper(),
                "side": normalized_side,
                "type": "LIMIT",
                "timeInForce": time_in_force.upper(),
                "quantity": quantity,
                "price": price,
                "newClientOrderId": client_order_id,
                "newOrderRespType": "FULL",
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
        """STOP_LOSS_LIMIT (with ``limit_price``) or STOP_LOSS (market on trigger).
        The symbol's ``orderTypes`` in exchangeInfo must include the type."""
        _refuse_deadline(expires_at)
        normalized_side = _normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell")
        params: dict[str, Any] = {
            "symbol": symbol.upper(),
            "side": normalized_side,
            "quantity": quantity,
            "stopPrice": trigger_price,
            "newClientOrderId": client_order_id,
            "newOrderRespType": "FULL",
        }
        if limit_price is not None:
            params.update({"type": "STOP_LOSS_LIMIT", "price": limit_price, "timeInForce": "GTC"})
        else:
            params["type"] = "STOP_LOSS"
        return await self._submit(symbol, client_order_id, params)

    async def _submit(self, symbol: str, client_order_id: str, params: dict[str, Any]) -> LiveOrderResult:
        response = await self._signed_request("POST", "/api/v3/order", params)
        if response.uncertain:
            logger.warning(
                "order_submit_uncertain",
                extra={"exchange": "binance", "client_order_id": client_order_id, "http_status": response.http_status, "code": response.code},
            )
            return await self.get_order(symbol, client_order_id)
        return self._result(response.payload, client_order_id)

    async def cancel_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        response = await self._signed_request(
            "DELETE", "/api/v3/order", {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        )
        if response.uncertain:
            return await self.get_order(symbol, client_order_id)
        return self._result(response.payload, client_order_id)

    async def get_order(self, symbol: str, client_order_id: str) -> LiveOrderResult:
        response = await self._signed_request(
            "GET", "/api/v3/order", {"symbol": symbol.upper(), "origClientOrderId": client_order_id}
        )
        if response.uncertain:
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="order status could not be established")
        if response.code == _ORDER_NOT_FOUND_CODE:
            # Not proof of non-existence immediately after submission; the
            # reconciler applies a grace period before concluding rejection.
            return LiveOrderResult(
                OrderStatus.UNKNOWN, client_order_id, reason="order_not_found", raw=response.payload
            )
        result = self._result(response.payload, client_order_id)
        if (
            result.filled_quantity
            and result.filled_quantity > 0
            and result.cumulative_fee is None
            and result.exchange_order_id is not None
            and result.status.is_terminal
        ):
            fee, fee_asset = await self._order_fees(symbol, result.exchange_order_id)
            if fee is not None:
                result = LiveOrderResult(
                    status=result.status,
                    client_order_id=result.client_order_id,
                    exchange_order_id=result.exchange_order_id,
                    reason=result.reason,
                    raw=result.raw,
                    filled_quantity=result.filled_quantity,
                    average_price=result.average_price,
                    cumulative_fee=fee,
                    fee_asset=fee_asset,
                )
        return result

    async def _order_fees(self, symbol: str, exchange_order_id: str) -> tuple[Decimal | None, str | None]:
        response = await self._signed_request(
            "GET", "/api/v3/myTrades", {"symbol": symbol.upper(), "orderId": exchange_order_id}
        )
        if response.uncertain or not isinstance(response.payload, list):
            return None, None
        return _sum_commissions(response.payload)

    # ------------------------------------------------------------- account/meta
    async def get_exchange_info(self) -> dict[str, Any]:
        response = await self._public_request("GET", "/api/v3/exchangeInfo")
        return response.payload if isinstance(response.payload, dict) else {}

    async def get_account_balances(self) -> dict[str, Decimal]:
        """Total (free + locked) balance per asset with a nonzero total."""
        response = await self._signed_request("GET", "/api/v3/account", {"omitZeroBalances": "true"})
        if response.uncertain or not isinstance(response.payload, dict):
            raise ConnectionError("binance account balances unavailable")
        balances = response.payload.get("balances")
        if not isinstance(balances, list):
            raise ConnectionError("binance account payload missing balances")
        result: dict[str, Decimal] = {}
        for entry in balances:
            asset = entry.get("asset")
            free = _parse_decimal(entry.get("free")) or Decimal("0")
            locked = _parse_decimal(entry.get("locked")) or Decimal("0")
            if asset and free + locked > 0:
                result[str(asset)] = free + locked
        return result

    # ------------------------------------------------------------- evidence
    def capabilities(self) -> VenueCapabilities:
        """Not an approved execution venue (AGENTS.md section 6). Neither
        request-deadline enforcement nor audited account history is
        implemented or verified for this client, so fenced dispatch and
        automatic resolution of ambiguous orders are unavailable."""
        return VenueCapabilities(
            venue="binance",
            enforces_request_deadline=False,
            max_request_deadline_seconds=None,
            activity_audit=False,
            history_visibility_seconds=0.0,
            history_retention_seconds=None,
            max_clock_skew_seconds=1.0,
        )

    async def account_activity(self, start: datetime, end: datetime) -> AccountActivity:
        raise CapabilityUnavailable("binance client does not provide audited account activity")

    async def get_balance_detail(self) -> dict[str, AssetBalance]:
        response = await self._signed_request("GET", "/api/v3/account", {"omitZeroBalances": "true"})
        if response.uncertain or not isinstance(response.payload, dict) or not isinstance(response.payload.get("balances"), list):
            raise ConnectionError("binance account balances unavailable")
        detail: dict[str, AssetBalance] = {}
        for entry in response.payload["balances"]:
            free = _parse_decimal(entry.get("free")) or Decimal("0")
            locked = _parse_decimal(entry.get("locked")) or Decimal("0")
            if entry.get("asset") and free + locked > 0:
                detail[str(entry["asset"])] = AssetBalance(str(entry["asset"]), free, locked)
        return detail

    async def sync_time(self) -> int:
        response = await self._public_request("GET", "/api/v3/time")
        if isinstance(response.payload, dict) and "serverTime" in response.payload:
            local = time.time_ns() // 1_000_000
            self._time_offset_ms = int(response.payload["serverTime"]) - local
            logger.info("exchange_time_synced", extra={"exchange": "binance", "offset_ms": self._time_offset_ms})
        return self._time_offset_ms

    # ---------------------------------------------------------------- transport
    async def _public_request(self, method: str, path: str) -> _Response:
        try:
            async with self.session.request(
                method, f"{self.base_url}{path}", timeout=aiohttp.ClientTimeout(total=self.request_timeout)
            ) as response:
                self._track_limits(response)
                return _Response(response.status, await response.json(content_type=None), None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            logger.warning("exchange_public_request_uncertain", extra={"exchange": "binance", "path": path, "error": str(exc)})
            return _Response(None, None, str(exc))

    async def _signed_request(self, method: str, path: str, params: dict[str, Any], *, _retry: bool = True) -> _Response:
        if time.monotonic() < self._banned_until:
            # Request was never sent: a definite non-execution, not uncertainty.
            return _Response(429, {"code": -1003, "msg": "local rate-limit backoff in effect"}, None)
        signed_params = {
            **params,
            "recvWindow": self.recv_window_ms,
            "timestamp": time.time_ns() // 1_000_000 + self._time_offset_ms,
        }
        query = urlencode(signed_params)
        signature = hmac.new(self._secret, query.encode(), hashlib.sha256).hexdigest()
        url = f"{self.base_url}{path}?{query}&signature={signature}"
        try:
            async with self.session.request(
                method,
                url,
                headers={"X-MBX-APIKEY": self.api_key},
                timeout=aiohttp.ClientTimeout(total=self.request_timeout),
            ) as response:
                self._track_limits(response)
                payload = await response.json(content_type=None)
                result = _Response(response.status, payload, None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            logger.warning("exchange_request_uncertain", extra={"exchange": "binance", "path": path, "error": str(exc)})
            return _Response(None, None, str(exc))

        if result.code == _TIMESTAMP_OUTSIDE_RECV_WINDOW and _retry:
            # Rejected before matching; safe to resync clock and retry once.
            await self.sync_time()
            return await self._signed_request(method, path, params, _retry=False)
        if result.http_status is not None and result.http_status >= 400 and not result.uncertain:
            logger.warning(
                "exchange_request_rejected",
                extra={"exchange": "binance", "path": path, "status": result.http_status, "code": result.code},
            )
        return result

    def _track_limits(self, response: aiohttp.ClientResponse) -> None:
        weight = response.headers.get("X-MBX-USED-WEIGHT-1M")
        if weight is not None:
            try:
                self.used_weight = int(weight)
            except ValueError:
                pass
        if response.status in (418, 429):
            retry_after = response.headers.get("Retry-After")
            seconds = float(retry_after) if retry_after and retry_after.isdigit() else 60.0
            self._banned_until = time.monotonic() + seconds
            logger.error("exchange_rate_limited", extra={"exchange": "binance", "status": response.status, "retry_after": seconds})

    # ----------------------------------------------------------------- parsing
    @staticmethod
    def _result(payload: Any, client_order_id: str) -> LiveOrderResult:
        if not isinstance(payload, dict):
            return LiveOrderResult(OrderStatus.UNKNOWN, client_order_id, reason="non-object response")
        if "code" in payload and _safe_int(payload.get("code")) < 0:
            return LiveOrderResult(
                OrderStatus.REJECTED,
                client_order_id,
                reason=str(payload.get("msg", "exchange rejected order")),
                raw=payload,
            )
        status = _STATUS_MAP.get(str(payload.get("status", "")).upper(), OrderStatus.UNKNOWN)
        executed = _parse_decimal(payload.get("executedQty"))
        quote = _parse_decimal(payload.get("cummulativeQuoteQty"))
        average = quote / executed if executed and executed > 0 and quote is not None else None
        fee: Decimal | None = None
        fee_asset: str | None = None
        fills = payload.get("fills")
        if isinstance(fills, list) and fills:
            fee, fee_asset = _sum_commissions(fills)
        return LiveOrderResult(
            status=status,
            client_order_id=str(payload.get("clientOrderId", client_order_id)),
            exchange_order_id=str(payload["orderId"]) if payload.get("orderId") is not None else None,
            filled_quantity=executed,
            average_price=average,
            cumulative_fee=fee,
            fee_asset=fee_asset,
            raw=payload,
        )


def _sum_commissions(rows: list[Any]) -> tuple[Decimal | None, str | None]:
    total = Decimal("0")
    assets: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        commission = _parse_decimal(row.get("commission"))
        if commission is None:
            continue
        total += commission
        if row.get("commissionAsset"):
            assets.add(str(row["commissionAsset"]))
    if not assets:
        return None, None
    if len(assets) > 1:
        logger.warning("mixed_commission_assets", extra={"assets": sorted(assets)})
        return None, "MIXED"
    return total, assets.pop()


def _normalize_side(side: str) -> str | None:
    normalized = side.upper()
    return normalized if normalized in {"BUY", "SELL"} else None


def _safe_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _refuse_deadline(expires_at: datetime | None) -> None:
    """This client does not implement a venue-enforced request deadline, so it
    refuses one rather than accepting it and leaving it unenforced (VG-10)."""
    if expires_at is not None:
        raise CapabilityUnavailable("binance client does not enforce request deadlines")
