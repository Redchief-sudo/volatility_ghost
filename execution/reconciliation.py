from __future__ import annotations

import asyncio
import logging
from typing import Any

from core.constants import OrderStatus
from execution.exchange.base import ExchangeClient, LiveOrderResult

logger = logging.getLogger(__name__)


async def reconcile_order(
    exchange: ExchangeClient,
    symbol: str,
    client_order_id: str,
    *,
    attempts: int = 10,
    interval_seconds: float = 1.0,
) -> LiveOrderResult:
    """Poll an exchange until an order reaches a terminal state.

    A terminal state is FILLED or REJECTED. ACCEPTED/UNKNOWN orders are polled
    up to ``attempts`` times. This is the fallback path when a private WebSocket
    stream is not yet available.
    """
    if attempts <= 0 or interval_seconds < 0:
        raise ValueError("attempts must be positive and interval_seconds nonnegative")
    last = LiveOrderResult(
        OrderStatus.UNKNOWN, client_order_id, reason="reconciliation not started"
    )
    for attempt in range(1, attempts + 1):
        last = await exchange.get_order(symbol, client_order_id)
        if last.status in {OrderStatus.FILLED, OrderStatus.REJECTED}:
            logger.info(
                "order_reconciled",
                extra={
                    "client_order_id": client_order_id,
                    "status": last.status.value,
                    "exchange_order_id": last.exchange_order_id,
                },
            )
            return last
        logger.warning(
            "order_reconciliation_pending",
            extra={
                "client_order_id": client_order_id,
                "attempt": attempt,
                "status": last.status.value,
            },
        )
        if attempt < attempts:
            await asyncio.sleep(interval_seconds)
    return LiveOrderResult(
        OrderStatus.UNKNOWN,
        client_order_id,
        exchange_order_id=last.exchange_order_id,
        reason="order remained unresolved after reconciliation",
        raw=last.raw,
    )


class OrderReconciliationLoop:
    """Background task that polls open orders until they reach terminal state."""

    def __init__(
        self,
        exchange: ExchangeClient,
        poll_interval_seconds: float = 2.0,
        max_attempts: int = 60,
    ):
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        self.exchange = exchange
        self.poll_interval_seconds = poll_interval_seconds
        self.max_attempts = max_attempts
        self._tracked: dict[str, str] = {}
        self._results: dict[str, LiveOrderResult] = {}
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    def track(self, symbol: str, client_order_id: str) -> None:
        self._tracked[client_order_id] = symbol

    def result(self, client_order_id: str) -> LiveOrderResult | None:
        return self._results.get(client_order_id)

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=10.0)
            except asyncio.TimeoutError:
                self._task.cancel()
                try:
                    await self._task
                except asyncio.CancelledError:
                    pass

    async def _run(self) -> None:
        attempts: dict[str, int] = {}
        while not self._stop_event.is_set():
            pending = dict(self._tracked)
            for client_order_id, symbol in pending.items():
                result = await self.exchange.get_order(symbol, client_order_id)
                if result.status in {OrderStatus.FILLED, OrderStatus.REJECTED}:
                    self._results[client_order_id] = result
                    self._tracked.pop(client_order_id, None)
                    attempts.pop(client_order_id, None)
                else:
                    attempts[client_order_id] = attempts.get(client_order_id, 0) + 1
                    if attempts[client_order_id] >= self.max_attempts:
                        self._results[client_order_id] = LiveOrderResult(
                            OrderStatus.UNKNOWN,
                            client_order_id,
                            exchange_order_id=result.exchange_order_id,
                            reason="order remained unresolved after max attempts",
                            raw=result.raw,
                        )
                        self._tracked.pop(client_order_id, None)
                        attempts.pop(client_order_id, None)
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.poll_interval_seconds
                )
            except asyncio.TimeoutError:
                pass


class PortfolioReconciler:
    """Reconciles internal position against exchange account snapshot.

    This is intentionally a scaffold. A production implementation would fetch
    the exchange balance, compare it to internal state, and emit alerts or
    corrections for mismatches.
    """

    def __init__(self, exchange: ExchangeClient):
        self.exchange = exchange

    async def reconcile(
        self,
        expected_position: dict[str, Any],
    ) -> dict[str, Any]:
        return {
            "status": "not_implemented",
            "expected": expected_position,
            "actual": None,
            "discrepancies": [],
        }
