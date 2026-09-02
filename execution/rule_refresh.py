from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from execution.exchange.base import ExchangeClient
from execution.orders import ExchangeRules

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SymbolRules:
    symbol: str
    quantity_step: Decimal
    minimum_quantity: Decimal
    minimum_notional: Decimal
    status: str


class ExchangeRuleRefresh:
    """Periodically refresh symbol trading rules from exchange metadata.

    This reduces rejections caused by stale quantity steps, minimum sizes, or
    trading status changes.
    """

    def __init__(
        self,
        exchange: ExchangeClient,
        interval_seconds: float = 300.0,
    ):
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        self.exchange = exchange
        self.interval_seconds = interval_seconds
        self._rules: dict[str, SymbolRules] = {}
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    def rules_for(self, symbol: str) -> SymbolRules | None:
        return self._rules.get(symbol.upper())

    def exchange_rules(self, symbol: str) -> ExchangeRules:
        rules = self.rules_for(symbol)
        if rules is None:
            return ExchangeRules()
        return ExchangeRules(
            quantity_step=rules.quantity_step,
            minimum_quantity=rules.minimum_quantity,
            minimum_notional=rules.minimum_notional,
        )

    async def refresh(self) -> None:
        info = await self.exchange.get_exchange_info()
        if not info:
            logger.warning("exchange_rule_refresh_empty")
            return
        parsed = self._parse(info)
        self._rules.update(parsed)
        logger.info("exchange_rule_refresh_complete", extra={"symbols": len(parsed)})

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
        while not self._stop_event.is_set():
            await self.refresh()
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=self.interval_seconds
                )
            except asyncio.TimeoutError:
                pass

    @staticmethod
    def _parse(info: dict[str, Any]) -> dict[str, SymbolRules]:
        rules: dict[str, SymbolRules] = {}
        symbols = info.get("symbols") or info.get("result", {}).get("list")
        if not isinstance(symbols, list):
            return rules
        for symbol in symbols:
            if not isinstance(symbol, dict):
                continue
            symbol_name = str(symbol.get("symbol") or symbol.get("name", "")).upper()
            if not symbol_name:
                continue
            status = str(symbol.get("status") or symbol.get("status", ""))
            filters = symbol.get("filters") or symbol.get("lotSizeFilter")
            if not isinstance(filters, (list, dict)):
                continue
            step, minimum, min_notional = _extract_filters(filters)
            if step is None or minimum is None:
                continue
            rules[symbol_name] = SymbolRules(
                symbol=symbol_name,
                quantity_step=step,
                minimum_quantity=minimum,
                minimum_notional=min_notional or Decimal("0"),
                status=status,
            )
        return rules


def _extract_filters(
    filters: list[dict[str, Any]] | dict[str, Any]
) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
    step: Decimal | None = None
    minimum: Decimal | None = None
    min_notional: Decimal | None = None
    if isinstance(filters, dict):
        step = _to_decimal(filters.get("basePrecision") or filters.get("qtyStep"))
        minimum = _to_decimal(filters.get("minOrderQty") or filters.get("minQty"))
        min_notional = _to_decimal(
            filters.get("minOrderAmt") or filters.get("minNotional")
        )
    elif isinstance(filters, list):
        for f in filters:
            if not isinstance(f, dict):
                continue
            filter_type = str(f.get("filterType", ""))
            if filter_type == "LOT_SIZE":
                step = _to_decimal(f.get("stepSize")) or step
                minimum = _to_decimal(f.get("minQty")) or minimum
            elif filter_type == "MIN_NOTIONAL":
                min_notional = _to_decimal(f.get("minNotional")) or min_notional
            elif filter_type == "NOTIONAL":
                min_notional = _to_decimal(f.get("minNotional")) or min_notional
    return step, minimum, min_notional


def _to_decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None
