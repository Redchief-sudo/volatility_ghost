from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType


@dataclass(frozen=True, slots=True)
class LiveOrderResult:
    status: OrderStatus
    client_order_id: str
    exchange_order_id: str | None = None
    reason: str | None = None
    raw: dict[str, Any] = field(default_factory=dict)
    filled_quantity: Decimal | None = None
    average_price: Decimal | None = None
    cumulative_fee: Decimal | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "client_order_id": self.client_order_id,
            "exchange_order_id": self.exchange_order_id,
            "reason": self.reason,
            "filled_quantity": float(self.filled_quantity) if self.filled_quantity is not None else None,
            "average_price": float(self.average_price) if self.average_price is not None else None,
            "cumulative_fee": float(self.cumulative_fee) if self.cumulative_fee is not None else None,
        }


class ExchangeClient(ABC):
    @abstractmethod
    async def place_market_order(
        self, symbol: str, side: str, quantity: str, client_order_id: str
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
    ) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
    async def cancel_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
    async def get_order(
        self, symbol: str, client_order_id: str
    ) -> LiveOrderResult:
        raise NotImplementedError

    @abstractmethod
    async def get_exchange_info(self) -> dict[str, Any]:
        """Return raw exchange metadata used to refresh trading rules."""
        raise NotImplementedError

    @abstractmethod
    async def get_account_balances(self) -> dict[str, Decimal]:
        """Return free balance per asset from the authenticated account."""
        raise NotImplementedError
