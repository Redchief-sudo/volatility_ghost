from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
import time
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

import aiohttp

from core.constants import OrderSide, OrderStatus
from execution.exchange.base import ExchangeClient, LiveOrderResult

logger = logging.getLogger(__name__)


def _parse_decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


class BinanceSpotClient(ExchangeClient):
    """Authenticated Binance Spot client with order lifecycle reconciliation."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_key: str,
        api_secret: str,
        base_url: str = "https://api.binance.com",
    ):
        if not api_key or not api_secret:
            raise ValueError("Binance credentials are required")
        self.session = session
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.base_url = base_url.rstrip("/")

    def _normalize_side(self, side: str) -> str | None:
        normalized = side.upper()
        return normalized if normalized in {"BUY", "SELL"} else None

    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str
    ) -> LiveOrderResult:
        normalized_side = self._normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(
                OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell"
            )
        payload = await self._signed_request(
            "POST",
            "/api/v3/order",
            {
                "symbol": symbol.upper(),
                "side": normalized_side,
                "type": "MARKET",
                "quantity": quantity,
                "newClientOrderId": client_order_id,
            },
        )
        if payload is None:
            return await self.get_order(symbol, client_order_id)
        return self._result(payload, client_order_id)

    async def place_limit_order(
        self,
        symbol: str,
        side: str,
        quantity: str,
        price: str,
        client_order_id: str,
        time_in_force: str = "GTC",
    ) -> LiveOrderResult:
        normalized_side = self._normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(
                OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell"
            )
        payload = await self._signed_request(
            "POST",
            "/api/v3/order",
            {
                "symbol": symbol.upper(),
                "side": normalized_side,
                "type": "LIMIT",
                "timeInForce": time_in_force.upper(),
                "quantity": quantity,
                "price": price,
                "newClientOrderId": client_order_id,
            },
        )
        if payload is None:
            return await self.get_order(symbol, client_order_id)
        return self._result(payload, client_order_id)

    async def cancel_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        payload = await self._signed_request(
            "DELETE",
            "/api/v3/order",
            {"symbol": symbol.upper(), "origClientOrderId": client_order_id},
        )
        if payload is None:
            return LiveOrderResult(
                OrderStatus.UNKNOWN,
                client_order_id,
                reason="cancel status could not be reconciled",
            )
        return self._result(payload, client_order_id)

    async def get_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        payload = await self._signed_request(
            "GET",
            "/api/v3/order",
            {"symbol": symbol.upper(), "origClientOrderId": client_order_id},
        )
        if payload is None:
            return LiveOrderResult(
                OrderStatus.UNKNOWN,
                client_order_id,
                reason="order status could not be reconciled",
            )
        return self._result(payload, client_order_id)

    async def get_exchange_info(self) -> dict[str, Any]:
        return await self._public_request("GET", "/api/v3/exchangeInfo") or {}

    async def get_account_balances(self) -> dict[str, Decimal]:
        payload = await self._signed_request("GET", "/api/v3/account", {})
        if payload is None:
            return {}
        balances = payload.get("balances")
        if not isinstance(balances, list):
            return {}
        result: dict[str, Decimal] = {}
        for entry in balances:
            asset = entry.get("asset")
            free = _parse_decimal(entry.get("free"))
            if asset and free is not None and free > 0:
                result[str(asset)] = free
        return result

    async def _public_request(
        self, method: str, path: str
    ) -> dict[str, Any] | None:
        url = f"{self.base_url}{path}"
        try:
            async with self.session.request(
                method,
                url,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as response:
                payload = await response.json(content_type=None)
                return payload if isinstance(payload, dict) else None
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            logger.warning(
                "exchange_public_request_uncertain",
                extra={"exchange": "binance", "path": path, "error": str(exc)},
            )
            return None

    async def _signed_request(
        self, method: str, path: str, params: dict[str, Any]
    ) -> dict[str, Any] | None:
        signed_params = {
            **params,
            "recvWindow": 5_000,
            "timestamp": time.time_ns() // 1_000_000,
        }
        query = urlencode(signed_params)
        signature = hmac.new(self._secret, query.encode(), hashlib.sha256).hexdigest()
        url = f"{self.base_url}{path}?{query}&signature={signature}"
        try:
            async with self.session.request(
                method,
                url,
                headers={"X-MBX-APIKEY": self.api_key},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as response:
                payload = await response.json(content_type=None)
                if response.status >= 400:
                    logger.warning(
                        "exchange_request_rejected",
                        extra={
                            "exchange": "binance",
                            "status": response.status,
                            "code": payload.get("code") if isinstance(payload, dict) else None,
                        },
                    )
                return payload if isinstance(payload, dict) else None
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            logger.warning(
                "exchange_request_uncertain",
                extra={"exchange": "binance", "path": path, "error": str(exc)},
            )
            return None

    @staticmethod
    def _result(payload: dict[str, Any], client_order_id: str) -> LiveOrderResult:
        if "code" in payload and int(payload.get("code", 0)) < 0:
            return LiveOrderResult(
                OrderStatus.REJECTED,
                client_order_id,
                reason=str(payload.get("msg", "exchange rejected order")),
                raw=payload,
            )
        exchange_status = str(payload.get("status", "")).upper()
        if exchange_status == "FILLED":
            status = OrderStatus.FILLED
        elif exchange_status in {"REJECTED", "EXPIRED", "CANCELED"}:
            status = OrderStatus.REJECTED
        elif exchange_status in {"NEW", "PARTIALLY_FILLED", "PENDING_NEW"}:
            status = OrderStatus.ACCEPTED
        else:
            status = OrderStatus.UNKNOWN
        return LiveOrderResult(
            status=status,
            client_order_id=str(payload.get("clientOrderId", client_order_id)),
            exchange_order_id=(
                str(payload["orderId"]) if payload.get("orderId") is not None else None
            ),
            filled_quantity=_parse_decimal(payload.get("executedQty")),
            average_price=_parse_decimal(payload.get("avgPrice")),
            cumulative_fee=_parse_decimal(payload.get("cumQuoteQty")),
            raw=payload,
        )
