from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from decimal import Decimal
from typing import Any
from urllib.parse import urlencode

import aiohttp

from core.constants import OrderStatus
from execution.exchange.base import ExchangeClient, LiveOrderResult

logger = logging.getLogger(__name__)


def _parse_decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


class BybitSpotClient(ExchangeClient):
    """Authenticated Bybit V5 Spot client with order lifecycle reconciliation."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_key: str,
        api_secret: str,
        base_url: str = "https://api.bybit.com",
    ):
        if not api_key or not api_secret:
            raise ValueError("Bybit credentials are required")
        self.session = session
        self.api_key = api_key
        self._secret = api_secret.encode()
        self.base_url = base_url.rstrip("/")
        self.recv_window = "5000"

    def _normalize_side(self, side: str) -> str | None:
        normalized = side.capitalize()
        return normalized if normalized in {"Buy", "Sell"} else None

    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str
    ) -> LiveOrderResult:
        normalized_side = self._normalize_side(side)
        if normalized_side is None:
            return LiveOrderResult(
                OrderStatus.REJECTED, client_order_id, reason="side must be buy or sell"
            )
        payload = await self._request(
            "POST",
            "/v5/order/create",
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
        if payload is None:
            return await self.get_order(symbol, client_order_id)
        return self._result(payload, client_order_id, accepted_on_success=True)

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
        bybit_tif = "PostOnly" if time_in_force.upper() == "PO" else time_in_force.upper()
        payload = await self._request(
            "POST",
            "/v5/order/create",
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "side": normalized_side,
                "orderType": "Limit",
                "qty": quantity,
                "price": price,
                "timeInForce": bybit_tif,
                "orderLinkId": client_order_id,
            },
        )
        if payload is None:
            return await self.get_order(symbol, client_order_id)
        return self._result(payload, client_order_id, accepted_on_success=True)

    async def cancel_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        payload = await self._request(
            "POST",
            "/v5/order/cancel",
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "orderLinkId": client_order_id,
            },
        )
        if payload is None:
            return LiveOrderResult(
                OrderStatus.UNKNOWN,
                client_order_id,
                reason="cancel status could not be reconciled",
            )
        return self._result(payload, client_order_id, accepted_on_success=False)

    async def get_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        payload = await self._request(
            "GET",
            "/v5/order/realtime",
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "orderLinkId": client_order_id,
            },
        )
        if payload is None:
            return LiveOrderResult(
                OrderStatus.UNKNOWN,
                client_order_id,
                reason="order status could not be reconciled",
            )
        return self._result(payload, client_order_id, accepted_on_success=False)

    async def get_exchange_info(self) -> dict[str, Any]:
        return await self._request("GET", "/v5/market/instruments-info", {"category": "spot"}) or {}

    async def get_account_balances(self) -> dict[str, Decimal]:
        payload = await self._request(
            "GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"}
        )
        if payload is None or payload.get("retCode") != 0:
            return {}
        result_data = payload.get("result")
        if not isinstance(result_data, dict):
            return {}
        rows = result_data.get("list")
        if not isinstance(rows, list) or not rows:
            return {}
        coins = rows[0].get("coin")
        if not isinstance(coins, list):
            return {}
        result: dict[str, Decimal] = {}
        for entry in coins:
            asset = entry.get("coin")
            free = _parse_decimal(entry.get("walletBalance"))
            if asset and free is not None and free > 0:
                result[str(asset)] = free
        return result

    async def _request(
        self, method: str, path: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        params = params or {}
        timestamp = str(time.time_ns() // 1_000_000)
        if method == "GET":
            body = urlencode(sorted(params.items()))
            url = f"{self.base_url}{path}?{body}"
            request_kwargs: dict[str, Any] = {}
        else:
            body = json.dumps(params, separators=(",", ":"))
            url = f"{self.base_url}{path}"
            request_kwargs = {"data": body}
        signing_payload = f"{timestamp}{self.api_key}{self.recv_window}{body}"
        signature = hmac.new(
            self._secret, signing_payload.encode(), hashlib.sha256
        ).hexdigest()
        headers = {
            "X-BAPI-API-KEY": self.api_key,
            "X-BAPI-SIGN": signature,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-RECV-WINDOW": self.recv_window,
            "Content-Type": "application/json",
        }
        try:
            async with self.session.request(
                method,
                url,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=10),
                **request_kwargs,
            ) as response:
                payload = await response.json(content_type=None)
                if response.status >= 400 or (
                    isinstance(payload, dict) and payload.get("retCode") != 0
                ):
                    logger.warning(
                        "exchange_request_rejected",
                        extra={
                            "exchange": "bybit",
                            "status": response.status,
                            "code": payload.get("retCode") if isinstance(payload, dict) else None,
                        },
                    )
                return payload if isinstance(payload, dict) else None
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            logger.warning(
                "exchange_request_uncertain",
                extra={"exchange": "bybit", "path": path, "error": str(exc)},
            )
            return None

    @staticmethod
    def _result(
        payload: dict[str, Any],
        client_order_id: str,
        *,
        accepted_on_success: bool,
    ) -> LiveOrderResult:
        if payload.get("retCode") != 0:
            return LiveOrderResult(
                OrderStatus.REJECTED,
                client_order_id,
                reason=str(payload.get("retMsg", "exchange rejected order")),
                raw=payload,
            )
        result = payload.get("result")
        if not isinstance(result, dict):
            return LiveOrderResult(
                OrderStatus.UNKNOWN, client_order_id, reason="missing order result"
            )
        if accepted_on_success:
            return LiveOrderResult(
                OrderStatus.ACCEPTED,
                client_order_id=str(result.get("orderLinkId", client_order_id)),
                exchange_order_id=(
                    str(result["orderId"]) if result.get("orderId") else None
                ),
                raw=payload,
            )
        rows = result.get("list")
        if not isinstance(rows, list) or not rows:
            return LiveOrderResult(
                OrderStatus.UNKNOWN, client_order_id, reason="order was not found"
            )
        order = rows[0]
        exchange_status = str(order.get("orderStatus", ""))
        if exchange_status == "Filled":
            status = OrderStatus.FILLED
        elif exchange_status in {"Cancelled", "Rejected", "Deactivated"}:
            status = OrderStatus.REJECTED
        elif exchange_status in {"New", "PartiallyFilled", "Untriggered"}:
            status = OrderStatus.ACCEPTED
        else:
            status = OrderStatus.UNKNOWN
        return LiveOrderResult(
            status,
            client_order_id=str(order.get("orderLinkId", client_order_id)),
            exchange_order_id=(
                str(order["orderId"]) if order.get("orderId") else None
            ),
            filled_quantity=_parse_decimal(order.get("cumExecQty")),
            average_price=_parse_decimal(order.get("avgPrice")),
            cumulative_fee=_parse_decimal(order.get("cumExecFee")),
            raw=payload,
        )
