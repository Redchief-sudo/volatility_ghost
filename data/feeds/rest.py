from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

import aiohttp

from core.exceptions import MarketDataError
from core.models import MarketSnapshot
from data.feeds.normalization import normalize_bar

logger = logging.getLogger(__name__)


class RestMarketDataFeed:
    """Async public OHLCV client for supported exchange endpoints."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        *,
        request_timeout: float = 10.0,
        attempts: int = 3,
        binance_base: str = "https://data-api.binance.vision",
        bybit_base: str = "https://api.bybit.com",
    ):
        if request_timeout <= 0 or attempts <= 0:
            raise ValueError("request_timeout and attempts must be positive")
        self.binance_base = binance_base.rstrip("/")
        self.bybit_base = bybit_base.rstrip("/")
        self.session = session
        self.request_timeout = request_timeout
        self.attempts = attempts

    async def binance_bars(
        self, symbol: str, interval: str, limit: int = 500
    ) -> list[MarketSnapshot]:
        if not 1 <= limit <= 1_000:
            raise ValueError("Binance limit must be between 1 and 1000")
        payload = await self._get_json(
            f"{self.binance_base}/api/v3/klines",
            {"symbol": symbol.upper(), "interval": interval, "limit": limit},
        )
        if not isinstance(payload, list):
            return []
        bars: list[MarketSnapshot] = []
        for item in payload:
            if not isinstance(item, list) or len(item) < 6:
                logger.warning(
                    "market_bar_rejected",
                    extra={"exchange": "binance", "reason": "invalid kline shape"},
                )
                continue
            try:
                bars.append(
                    normalize_bar(
                        {
                            "timestamp": item[0],
                            "open": item[1],
                            "high": item[2],
                            "low": item[3],
                            "close": item[4],
                            "volume": item[5],
                        },
                        symbol=symbol,
                        source="binance",
                    )
                )
            except MarketDataError as exc:
                logger.warning(
                    "market_bar_rejected",
                    extra={"exchange": "binance", "reason": str(exc)},
                )
        return bars

    async def bybit_bars(
        self, symbol: str, interval: str, limit: int = 200
    ) -> list[MarketSnapshot]:
        if not 1 <= limit <= 1_000:
            raise ValueError("Bybit limit must be between 1 and 1000")
        payload = await self._get_json(
            f"{self.bybit_base}/v5/market/kline",
            {
                "category": "spot",
                "symbol": symbol.upper(),
                "interval": interval,
                "limit": limit,
            },
        )
        if not isinstance(payload, Mapping) or payload.get("retCode") != 0:
            return []
        result = payload.get("result")
        rows = result.get("list") if isinstance(result, Mapping) else None
        if not isinstance(rows, list):
            return []
        bars: list[MarketSnapshot] = []
        for item in reversed(rows):
            if not isinstance(item, list) or len(item) < 6:
                logger.warning(
                    "market_bar_rejected",
                    extra={"exchange": "bybit", "reason": "invalid kline shape"},
                )
                continue
            try:
                bars.append(
                    normalize_bar(
                        {
                            "timestamp": item[0],
                            "open": item[1],
                            "high": item[2],
                            "low": item[3],
                            "close": item[4],
                            "volume": item[5],
                        },
                        symbol=symbol,
                        source="bybit",
                    )
                )
            except MarketDataError as exc:
                logger.warning(
                    "market_bar_rejected",
                    extra={"exchange": "bybit", "reason": str(exc)},
                )
        return bars

    async def _get_json(
        self, url: str, params: Mapping[str, str | int]
    ) -> Any | None:
        for attempt in range(1, self.attempts + 1):
            try:
                timeout = aiohttp.ClientTimeout(total=self.request_timeout)
                async with self.session.get(url, params=params, timeout=timeout) as response:
                    if response.status == 200:
                        return await response.json()
                    logger.warning(
                        "market_request_failed",
                        extra={
                            "url": url,
                            "status": response.status,
                            "attempt": attempt,
                        },
                    )
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning(
                    "market_request_failed",
                    extra={"url": url, "attempt": attempt, "error": str(exc)},
                )
            if attempt < self.attempts:
                await asyncio.sleep(min(2 ** (attempt - 1), 4))
        return None
