"""Kraken Spot public market data (Rev.2.5, Phase II).

* **Book** - WebSocket v2 ``book`` channel. Kraken defines no sequence
  numbers for it; the documented integrity check is a CRC32 over the top 10
  levels of each side, so the local book is verified against the venue's
  ``checksum`` after every message (all updates in the message applied
  first, then truncation to the subscribed depth). A mismatch, a crossed book
  or an update before a snapshot resubscribes the symbol, which makes Kraken
  send a fresh snapshot. The checksum is over the venue's exact digits
  (``0.10000000`` keeps its trailing zeros), so messages are decoded with
  numbers as ``Decimal`` and levels are formatted with the pair's
  ``pair_decimals`` / ``lot_decimals`` from AssetPairs.
* **Trades** - WebSocket v2 ``trade`` channel (``side`` is the taker side).
* **Bars** - closed bars from REST ``OHLC``: its last entry is the current,
  uncommitted candle (Kraken docs), so only the entries before it are closed.
  Kraken intervals: 1, 5, 15, 30, 60, 240, 1440 minutes.
* **Identity** - our canonical symbol is the WebSocket v2 pair without the
  slash (``BTC/USD`` -> ``BTCUSD``); Kraken's legacy asset codes map to
  canonical ones (``XBT`` -> ``BTC``, ``XDG`` -> ``DOGE``).

Verified against Kraken's documented known-answer vector (checksum
3310070434); live behaviour is Phase I-B / PRODUCTION_READ_ONLY evidence.
"""
from __future__ import annotations

import asyncio
import json
import logging
import zlib
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import aiohttp

from data.feeds.live.adapters import Emit, VenueAdapter, WebSocketLike, interval_seconds
from data.feeds.live.book import BookIntegrityError, LocalOrderBook
from data.feeds.live.events import BarEvent, FeedStatusEvent, TradeEvent
from data.feeds.normalization import normalize_bar
from data.tick_normalization import Tick

logger = logging.getLogger(__name__)

KRAKEN_WS_URL = "wss://ws.kraken.com/v2"
KRAKEN_REST_URL = "https://api.kraken.com"
BOOK_DEPTHS = (10, 25, 100, 500, 1000)
RESYNC_BASE_DELAY = 0.5
RESYNC_MAX_DELAY = 60.0
RESYNC_ALERT_AFTER = 5
OHLC_MINUTES = {"1m": 1, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "4h": 240, "1d": 1440}
ASSET_ALIASES = {"XBT": "BTC", "XDG": "DOGE"}


def canonical_asset(code: str) -> str:
    code = code.upper()
    return ASSET_ALIASES.get(code, code)


def ws_symbol(symbol: str, quotes: Sequence[str] = ("USDT", "USDC", "USD", "EUR", "GBP", "BTC", "ETH")) -> str:
    """Canonical ``BTCUSD`` -> WebSocket v2 ``BTC/USD``."""
    symbol = symbol.upper()
    for quote in quotes:
        if symbol.endswith(quote) and len(symbol) > len(quote):
            return f"{symbol[: -len(quote)]}/{quote}"
    raise ValueError(f"cannot derive the Kraken pair for {symbol}")


def canonical_symbol(wsname: str) -> str:
    base, quote = wsname.split("/", 1)
    return f"{canonical_asset(base)}{canonical_asset(quote)}"


@dataclass(frozen=True, slots=True)
class PairPrecision:
    price_decimals: int
    qty_decimals: int


def _digits(value: Decimal, decimals: int | None) -> str:
    text = format(value, f".{decimals}f") if decimals is not None else format(value, "f")
    return text.replace(".", "").lstrip("0")


def book_checksum(bids: Mapping[Decimal, Decimal], asks: Mapping[Decimal, Decimal], precision: PairPrecision | None) -> int:
    """Kraken WebSocket v2 book checksum over the top 10 levels per side."""
    pd = precision.price_decimals if precision else None
    qd = precision.qty_decimals if precision else None
    text = "".join(_digits(p, pd) + _digits(asks[p], qd) for p in sorted(asks)[:10])
    text += "".join(_digits(p, pd) + _digits(bids[p], qd) for p in sorted(bids, reverse=True)[:10])
    return zlib.crc32(text.encode()) & 0xFFFFFFFF


def _ts(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


class KrakenSpotAdapter(VenueAdapter):
    venue = "kraken"
    heartbeat_seconds = 30.0

    def __init__(
        self,
        symbols: Sequence[str],
        interval: str,
        emit: Emit,
        *,
        precision: Mapping[str, PairPrecision] | None = None,
        ws_url: str = KRAKEN_WS_URL,
        depth: int = 25,
        **kwargs: Any,
    ):
        super().__init__(symbols, interval, emit, **kwargs)
        if interval not in OHLC_MINUTES:
            raise ValueError(f"Kraken has no {interval} bars; use one of {sorted(OHLC_MINUTES)}")
        if depth not in BOOK_DEPTHS:
            raise ValueError(f"Kraken book depth must be one of {BOOK_DEPTHS}")
        self.ws_url = ws_url
        self.depth = depth
        self.precision = dict(precision or {})
        self.ws_names = {s: ws_symbol(s) for s in self.symbols}
        self.by_ws = {w: s for s, w in self.ws_names.items()}
        self._seq: dict[str, int] = {s: 0 for s in self.symbols}
        self.resync_count = 0
        self.checksum_failures = 0
        # Resubscription is backed off per symbol (AGENTS §9: no retry storms):
        # a persistent mismatch - e.g. wrong precision for a pair - waits
        # 0.5 s, 1 s, 2 s ... up to RESYNC_MAX_DELAY between attempts.
        self._resync_failures: dict[str, int] = {s: 0 for s in self.symbols}
        self._resync_tasks: dict[str, asyncio.Task[None]] = {}
        self._sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep

    def url(self) -> str:
        return self.ws_url

    def decode(self, text: str) -> Any:
        # Exact decimals: the checksum covers the venue's digits.
        return json.loads(text, parse_float=Decimal)

    async def on_connect(self, ws: WebSocketLike) -> None:
        for task in self._resync_tasks.values():
            task.cancel()  # a fresh connection subscribes everything anew
        self._resync_tasks.clear()
        await super().on_connect(ws)
        names = list(self.ws_names.values())
        await ws.send_json({"method": "subscribe", "params": {"channel": "book", "symbol": names, "depth": self.depth, "snapshot": True}, "req_id": 1})
        await ws.send_json({"method": "subscribe", "params": {"channel": "trade", "symbol": names, "snapshot": False}, "req_id": 2})

    async def heartbeat(self, ws: WebSocketLike) -> None:
        await ws.send_json({"method": "ping"})

    async def handle(self, payload: dict[str, Any]) -> None:
        self.message_count += 1
        if "method" in payload:
            if payload.get("method") in ("subscribe", "unsubscribe") and payload.get("success") is False:
                logger.error("kraken_subscription_failed", extra={"detail": payload.get("error"), "req_id": payload.get("req_id")})
            return
        channel = payload.get("channel")
        if channel == "book":
            for item in payload.get("data") or []:
                await self._book(str(payload.get("type")), item)
        elif channel == "trade":
            for item in payload.get("data") or []:
                await self._trade(item)

    async def _book(self, kind: str, item: Mapping[str, Any]) -> None:
        symbol = self.by_ws.get(str(item.get("symbol")))
        if symbol is None:
            return
        book = self.books[symbol]
        try:
            try:
                ts = _ts(str(item["timestamp"]))
                bids = [(str(level["price"]), str(level["qty"])) for level in item.get("bids") or []]
                asks = [(str(level["price"]), str(level["qty"])) for level in item.get("asks") or []]
            except (KeyError, TypeError, ValueError) as exc:
                raise BookIntegrityError(f"malformed book message: {type(exc).__name__}: {exc}") from exc
            self._seq[symbol] += 1
            if kind == "snapshot":
                book.load_snapshot(bids, asks, self._seq[symbol], ts)
            elif not book.synced:
                return  # updates before the snapshot are meaningless; it is coming
            else:
                book.apply(bids, asks, self._seq[symbol], ts)
            self._truncate(book)
            expected = item.get("checksum")
            if expected is None:
                raise BookIntegrityError("book message without checksum")
            actual = book_checksum(book.bids, book.asks, self.precision.get(symbol))
            if actual != int(expected):
                self.checksum_failures += 1
                raise BookIntegrityError(f"checksum mismatch: local {actual} != venue {expected}")
        except BookIntegrityError as exc:
            await self._resubscribe(symbol, str(exc))
            return
        self._resync_failures[symbol] = 0  # verified: the next failure starts the backoff afresh
        await self._emit_book(book, force=kind == "snapshot")

    def _truncate(self, book: LocalOrderBook) -> None:
        for side, keep in ((book.bids, sorted(book.bids, reverse=True)[: self.depth]), (book.asks, sorted(book.asks)[: self.depth])):
            for price in set(side) - set(keep):
                side.pop(price)

    async def _resubscribe(self, symbol: str, reason: str) -> None:
        """Invalidate the book now; resubscribe after a per-symbol backoff."""
        self.resync_count += 1
        failures = self._resync_failures[symbol] = self._resync_failures[symbol] + 1
        delay = min(RESYNC_BASE_DELAY * 2 ** (failures - 1), RESYNC_MAX_DELAY)
        level = logging.ERROR if failures >= RESYNC_ALERT_AFTER else logging.WARNING
        logger.log(level, "book_resync", extra={"venue": self.venue, "symbol": symbol, "reason": reason, "consecutive": failures, "delay_s": delay})
        self.books[symbol].reset()
        await self.emit(FeedStatusEvent(self.venue, symbol, "resync", reason, datetime.now(timezone.utc)))
        if self._ws is None or symbol in self._resync_tasks:
            return  # a resubscription is already scheduled
        name = self.ws_names[symbol]
        await self._ws.send_json({"method": "unsubscribe", "params": {"channel": "book", "symbol": [name], "depth": self.depth}})
        ws = self._ws

        async def later() -> None:
            try:
                await self._sleep(delay)
                if self._ws is ws:
                    await ws.send_json({"method": "subscribe", "params": {"channel": "book", "symbol": [name], "depth": self.depth, "snapshot": True}})
            finally:
                self._resync_tasks.pop(symbol, None)

        self._resync_tasks[symbol] = asyncio.create_task(later(), name=f"kraken-resync-{symbol}")

    async def _trade(self, item: Mapping[str, Any]) -> None:
        symbol = self.by_ws.get(str(item.get("symbol")))
        if symbol is None:
            return
        side = str(item.get("side", "")).lower()
        if side not in ("buy", "sell"):
            logger.warning("kraken_trade_without_side", extra={"item": str(item)[:200]})
            return
        await self.emit(
            TradeEvent(
                Tick(
                    symbol=symbol,
                    timestamp=_ts(str(item["timestamp"])),
                    price=Decimal(str(item["price"])),
                    size=Decimal(str(item["qty"])),
                    side=side,
                    source=self.venue,
                    is_buyer_maker=side == "sell",
                    trade_id=str(item.get("trade_id")),
                )
            )
        )


# ------------------------------------------------------------------ bars
def parse_ohlc(rows: Sequence[Sequence[Any]], symbol: str, interval: str) -> list[BarEvent]:
    """REST OHLC rows -> closed bars (the last row is the open candle)."""
    seconds = interval_seconds(interval)
    bars = []
    for row in list(rows)[:-1]:
        start = int(row[0])
        bar = normalize_bar(
            {"timestamp": start * 1000, "open": str(row[1]), "high": str(row[2]), "low": str(row[3]), "close": str(row[4]), "volume": str(row[6])},
            symbol=symbol,
            source="kraken",
        )
        bars.append(BarEvent(bar, datetime.fromtimestamp(start + seconds, tz=timezone.utc)))
    return bars


def kraken_public_result(status: int, payload: Any, what: str) -> dict[str, Any]:
    """The ``result`` of a Kraken public REST answer, strictly (Rev.2.5.2
    review, K251-04/08 class): HTTP 200 only (redirects are never followed and
    a 3xx is never read), a JSON object with exactly ``error`` and ``result``,
    ``error`` an empty list of strings, ``result`` an object."""
    if status != 200:
        raise ValueError(f"kraken {what}: HTTP {status} (only 200 is read)")
    if not isinstance(payload, dict) or set(payload) != {"error", "result"}:
        raise ValueError(f"kraken {what}: envelope is not exactly {{error, result}}")
    errors = payload["error"]
    if not isinstance(errors, list) or not all(isinstance(e, str) for e in errors):
        raise ValueError(f"kraken {what}: malformed error field")
    if errors:
        raise ValueError(f"kraken {what} error: {errors}")
    if not isinstance(payload["result"], dict):
        raise ValueError(f"kraken {what}: result is not an object")
    return payload["result"]


async def fetch_ohlc(
    session: aiohttp.ClientSession,
    symbol: str,
    interval: str,
    *,
    rest_base: str = KRAKEN_REST_URL,
    timeout: float = 15.0,
    pair: str | None = None,
) -> list[BarEvent]:
    """Closed bars for ``symbol``. ``pair`` is the REST pair name from
    AssetPairs (``altname``, e.g. ``XBTUSD``); REST does not reliably accept
    the canonical code for legacy assets."""
    params = {"pair": pair or ws_symbol(symbol), "interval": str(OHLC_MINUTES[interval])}
    async with session.get(f"{rest_base.rstrip('/')}/0/public/OHLC", params=params, timeout=aiohttp.ClientTimeout(total=timeout), allow_redirects=False) as response:
        status = response.status
        try:
            payload = json.loads(await response.text(), parse_float=Decimal)
        except ValueError:
            payload = None
    result = kraken_public_result(status, payload, "OHLC")
    series = [v for k, v in result.items() if k != "last"]
    if len(series) != 1:
        raise ValueError(f"kraken OHLC returned {len(series)} series for {symbol}")
    return parse_ohlc(series[0], symbol, interval)


async def run_ohlc_poller(
    session: aiohttp.ClientSession,
    symbols: Sequence[str],
    interval: str,
    emit: Emit,
    stop: asyncio.Event,
    *,
    rest_base: str = KRAKEN_REST_URL,
    lag_seconds: float = 1.0,
    retry_seconds: float = 2.0,
    pairs: Mapping[str, str] | None = None,
    clock: Callable[[], datetime] | None = None,
    fetch: Callable[..., Awaitable[list[BarEvent]]] | None = None,
    sleep: Callable[[float], Awaitable[bool]] | None = None,
) -> None:
    """Emit each newly closed bar once, as soon as Kraken publishes it.

    After each interval boundary the poller asks for the bar that just
    closed, retrying every ``retry_seconds`` until it appears (Kraken commits
    a bar some time after its end) or the next boundary arrives; a bar is
    never emitted twice and never out of order. Bars missed entirely (an
    outage) are repaired by the market service's backfill, not here.
    """
    seconds = interval_seconds(interval)
    now = clock or (lambda: datetime.now(timezone.utc))
    fetcher = fetch or fetch_ohlc
    last_emitted: dict[str, datetime] = {}

    async def wait(delay: float) -> bool:
        if sleep is not None:
            return await sleep(delay)
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(0.0, delay))
            return True
        except asyncio.TimeoutError:
            return False

    while not stop.is_set():
        t = now().timestamp()
        boundary = datetime.fromtimestamp(t - t % seconds, tz=timezone.utc)
        if all(last_emitted.get(s) == boundary for s in symbols):
            if await wait(seconds - t % seconds + lag_seconds):
                return
            continue
        for symbol in symbols:
            if last_emitted.get(symbol) == boundary:
                continue
            try:
                bars = await fetcher(session, symbol, interval, rest_base=rest_base, pair=(pairs or {}).get(symbol))
            except Exception as exc:
                logger.warning("kraken_ohlc_poll_failed", extra={"symbol": symbol, "error": f"{type(exc).__name__}: {exc}"})
                continue
            fresh = [e for e in bars if e.close_time <= boundary and (symbol not in last_emitted or e.close_time > last_emitted[symbol])]
            if symbol not in last_emitted:
                fresh = fresh[-1:]  # first poll: only the latest closed bar (history comes from backfill)
            for event in fresh:
                await emit(event)
                last_emitted[symbol] = event.close_time
        if not all(last_emitted.get(s) == boundary for s in symbols):
            if await wait(retry_seconds):
                return
