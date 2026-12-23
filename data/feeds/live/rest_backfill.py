from __future__ import annotations

from collections.abc import Mapping

import aiohttp

from core.models import MarketSnapshot
from data.feeds.live.adapters import _BYBIT_INTERVAL, interval_seconds
from data.feeds.live.service import BarBackfill
from data.feeds.rest import RestMarketDataFeed


def rest_bar_backfill(
    session: aiohttp.ClientSession,
    venue: str,
    interval: str,
    rest_base: str | None = None,
    *,
    kraken_pairs: Mapping[str, str] | None = None,
) -> BarBackfill:
    """REST kline source for warmup and gap repair (public endpoints).

    Kraken: ``OHLC`` returns at most the last 720 bars and its final row is
    the open candle (dropped); ``kraken_pairs`` maps canonical symbols to the
    AssetPairs ``altname`` used on REST."""
    interval_seconds(interval)
    venue = venue.lower()
    if venue not in {"binance", "bybit", "kraken"}:
        raise ValueError(f"unsupported venue {venue}")
    if venue == "kraken":
        from data.feeds.live.kraken import KRAKEN_REST_URL, OHLC_MINUTES, fetch_ohlc

        if interval not in OHLC_MINUTES:
            raise ValueError(f"Kraken has no {interval} bars")
        base = rest_base or KRAKEN_REST_URL

        async def fetch_kraken(symbol: str, limit: int) -> list[MarketSnapshot]:
            events = await fetch_ohlc(session, symbol, interval, rest_base=base, pair=(kraken_pairs or {}).get(symbol))
            return [e.bar for e in events[-max(1, min(limit, 720)) :]]

        return fetch_kraken
    overrides = {"binance_base": rest_base} if venue == "binance" and rest_base else {"bybit_base": rest_base} if rest_base else {}
    feed = RestMarketDataFeed(session, **overrides)

    async def fetch(symbol: str, limit: int) -> list[MarketSnapshot]:
        limit = max(1, min(limit, 1000))
        if venue == "binance":
            return await feed.binance_bars(symbol, interval, limit)
        return await feed.bybit_bars(symbol, _BYBIT_INTERVAL[interval], limit)

    return fetch
