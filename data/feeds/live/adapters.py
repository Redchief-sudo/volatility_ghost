from __future__ import annotations

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Protocol

import aiohttp
from yarl import URL

from data.feeds.live.book import BookIntegrityError, LocalOrderBook
from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, MarketEvent, TradeEvent
from data.feeds.normalization import normalize_bar
from data.tick_normalization import Tick

logger = logging.getLogger(__name__)

Emit = Callable[[MarketEvent], Awaitable[None]]
SnapshotFetcher = Callable[[str], Awaitable[dict[str, Any]]]

INTERVAL_SECONDS = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400, "1d": 86400}
_BYBIT_INTERVAL = {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60", "2h": "120", "4h": "240", "1d": "D"}


def interval_seconds(interval: str) -> int:
    try:
        return INTERVAL_SECONDS[interval]
    except KeyError as exc:
        raise ValueError(f"unsupported bar interval {interval!r}; use one of {sorted(INTERVAL_SECONDS)}") from exc


def _ms(value: Any) -> datetime:
    return datetime.fromtimestamp(int(value) / 1000, tz=timezone.utc)


class WebSocketLike(Protocol):
    async def send_json(self, data: Any) -> None: ...


class VenueAdapter(ABC):
    """Venue-specific subscription and parsing; transport lives in ``run_adapter``."""

    venue: str
    heartbeat_seconds: float | None = None
    max_connection_seconds: float = 23 * 3600  # venues drop sockets at 24h

    def __init__(self, symbols: Sequence[str], interval: str, emit: Emit, *, book_depth: int = 50, book_emit_interval_ms: int = 100):
        if not symbols:
            raise ValueError("at least one symbol is required")
        interval_seconds(interval)
        self.symbols = [s.upper() for s in symbols]
        self.interval = interval
        self.emit = emit
        self.book_depth = book_depth
        self.book_emit_interval_ms = book_emit_interval_ms
        self.books = {s: LocalOrderBook(s, self.venue) for s in self.symbols}
        self._last_book_emit: dict[str, datetime] = {}
        self._ws: WebSocketLike | None = None
        self.message_count = 0

    @abstractmethod
    def url(self) -> str: ...

    async def on_connect(self, ws: WebSocketLike) -> None:
        self._ws = ws
        for book in self.books.values():
            book.reset()
        await self.emit(FeedStatusEvent(self.venue, None, "connected", self.url(), datetime.now(timezone.utc)))

    async def on_disconnect(self, reason: str) -> None:
        self._ws = None
        for book in self.books.values():
            book.reset()
        await self.emit(FeedStatusEvent(self.venue, None, "disconnected", reason, datetime.now(timezone.utc)))

    async def heartbeat(self, ws: WebSocketLike) -> None:  # pragma: no cover - venue specific
        return None

    def decode(self, text: str) -> Any:
        """Decode one text frame (venues needing exact decimals override)."""
        return json.loads(text)

    @abstractmethod
    async def handle(self, payload: dict[str, Any]) -> None: ...

    async def _emit_book(self, book: LocalOrderBook, *, force: bool = False) -> None:
        if book.timestamp is None:
            return
        last = self._last_book_emit.get(book.symbol)
        if not force and last is not None and (book.timestamp - last).total_seconds() * 1000 < self.book_emit_interval_ms:
            return
        self._last_book_emit[book.symbol] = book.timestamp
        await self.emit(BookEvent(book.snapshot(self.book_depth)))


# =============================================================== Binance
class BinanceSpotAdapter(VenueAdapter):
    """Binance Spot combined stream: trade, diff depth @100ms, kline.

    Local book follows Binance's documented procedure: buffer diffs, fetch
    a REST snapshot, drop diffs with ``u <= lastUpdateId``, require the first
    applied diff to straddle ``lastUpdateId + 1``, then require
    ``U == previous u + 1`` thereafter; any violation triggers a resync.
    """

    venue = "binance"

    def __init__(
        self,
        symbols: Sequence[str],
        interval: str,
        emit: Emit,
        snapshot_fetcher: SnapshotFetcher,
        *,
        ws_base: str = "wss://stream.binance.com:9443",
        **kwargs: Any,
    ):
        super().__init__(symbols, interval, emit, **kwargs)
        self.ws_base = ws_base.rstrip("/")
        self.snapshot_fetcher = snapshot_fetcher
        self._buffers: dict[str, list[dict[str, Any]]] = {s: [] for s in self.symbols}
        self._sync_tasks: dict[str, asyncio.Task[None]] = {}
        self.resync_count = 0

    def url(self) -> str:
        streams = []
        for symbol in self.symbols:
            s = symbol.lower()
            streams += [f"{s}@trade", f"{s}@depth@100ms", f"{s}@kline_{self.interval}"]
        return f"{self.ws_base}/stream?streams={'/'.join(streams)}"

    async def on_disconnect(self, reason: str) -> None:
        for task in self._sync_tasks.values():
            task.cancel()
        self._sync_tasks.clear()
        for buffer in self._buffers.values():
            buffer.clear()
        await super().on_disconnect(reason)

    async def handle(self, payload: dict[str, Any]) -> None:
        self.message_count += 1
        data = payload.get("data", payload)
        if not isinstance(data, dict):
            return
        event = data.get("e")
        if event == "trade":
            await self._trade(data)
        elif event == "depthUpdate":
            await self._depth(data)
        elif event == "kline":
            await self._kline(data)

    async def _trade(self, data: dict[str, Any]) -> None:
        symbol = str(data["s"]).upper()
        if symbol not in self.books:
            return
        buyer_is_maker = bool(data.get("m"))
        await self.emit(
            TradeEvent(
                Tick(
                    symbol=symbol,
                    timestamp=_ms(data["T"]),
                    price=Decimal(str(data["p"])),
                    size=Decimal(str(data["q"])),
                    side="sell" if buyer_is_maker else "buy",
                    source=self.venue,
                    is_buyer_maker=buyer_is_maker,
                    trade_id=str(data["t"]),
                )
            )
        )

    async def _kline(self, data: dict[str, Any]) -> None:
        k = data.get("k") or {}
        if not k.get("x"):
            return
        symbol = str(k["s"]).upper()
        bar = normalize_bar(
            {"timestamp": int(k["t"]), "open": k["o"], "high": k["h"], "low": k["l"], "close": k["c"], "volume": k["v"]},
            symbol=symbol,
            source=self.venue,
        )
        await self.emit(BarEvent(bar, _ms(int(k["T"]) + 1)))

    async def _depth(self, data: dict[str, Any]) -> None:
        symbol = str(data["s"]).upper()
        book = self.books.get(symbol)
        if book is None:
            return
        if not book.synced:
            self._buffers[symbol].append(data)
            if symbol not in self._sync_tasks or self._sync_tasks[symbol].done():
                self._sync_tasks[symbol] = asyncio.create_task(self._sync(symbol))
            return
        first, final = int(data["U"]), int(data["u"])
        if final <= (book.last_update_id or 0):
            return
        if first != (book.last_update_id or 0) + 1:
            await self._resync(symbol, f"sequence gap: expected U={(book.last_update_id or 0) + 1}, got {first}")
            await self._depth(data)  # buffers and starts a fresh sync
            return
        try:
            book.apply(data.get("b", []), data.get("a", []), final, _ms(data["E"]))
        except BookIntegrityError as exc:
            await self._resync(symbol, str(exc))
            return
        await self._emit_book(book)

    async def _resync(self, symbol: str, reason: str) -> None:
        self.resync_count += 1
        logger.warning("book_resync", extra={"venue": self.venue, "symbol": symbol, "reason": reason})
        self.books[symbol].reset()
        self._buffers[symbol].clear()
        await self.emit(FeedStatusEvent(self.venue, symbol, "resync", reason, datetime.now(timezone.utc)))

    async def _sync(self, symbol: str) -> None:
        book = self.books[symbol]
        for attempt in range(1, 6):
            try:
                snapshot = await self.snapshot_fetcher(symbol)
            except Exception as exc:
                logger.warning("book_snapshot_failed", extra={"symbol": symbol, "attempt": attempt, "error": str(exc)})
                await asyncio.sleep(min(2**attempt, 10))
                continue
            last_id = int(snapshot["lastUpdateId"])
            buffer = self._buffers[symbol]
            if buffer and last_id < int(buffer[0]["U"]):
                # Snapshot older than the first buffered diff: refetch.
                await asyncio.sleep(0.25)
                continue
            pending = [e for e in buffer if int(e["u"]) > last_id]
            if pending and not (int(pending[0]["U"]) <= last_id + 1 <= int(pending[0]["u"])):
                buffer.clear()
                await asyncio.sleep(0.25)
                continue
            try:
                book.load_snapshot(snapshot.get("bids", []), snapshot.get("asks", []), last_id, datetime.now(timezone.utc))
                previous = last_id
                for event in pending:
                    if int(event["U"]) > previous + 1:
                        raise BookIntegrityError(f"gap while draining buffer at U={event['U']}")
                    book.apply(event.get("b", []), event.get("a", []), int(event["u"]), _ms(event["E"]))
                    previous = int(event["u"])
            except BookIntegrityError as exc:
                book.reset()
                buffer.clear()
                logger.warning("book_sync_failed", extra={"symbol": symbol, "reason": str(exc)})
                continue
            buffer.clear()
            await self.emit(FeedStatusEvent(self.venue, symbol, "book_synced", f"lastUpdateId={book.last_update_id}", datetime.now(timezone.utc)))
            await self._emit_book(book, force=True)
            return
        logger.error("book_sync_exhausted", extra={"symbol": symbol})


def binance_snapshot_fetcher(session: aiohttp.ClientSession, rest_base: str = "https://api.binance.com", limit: int = 1000) -> SnapshotFetcher:
    async def fetch(symbol: str) -> dict[str, Any]:
        async with session.get(
            f"{rest_base.rstrip('/')}/api/v3/depth",
            params={"symbol": symbol.upper(), "limit": limit},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as response:
            response.raise_for_status()
            payload = await response.json()
            if not isinstance(payload, dict) or "lastUpdateId" not in payload:
                raise ValueError("invalid depth snapshot")
            return payload

    return fetch


# ================================================================= Bybit
class BybitSpotAdapter(VenueAdapter):
    """Bybit V5 public spot: orderbook.{depth}, publicTrade, kline.

    Snapshots reset the book; deltas apply absolute sizes. A non-increasing
    update id (other than a fresh snapshot / ``u == 1`` restart) or a
    crossed book triggers a resubscribe, which makes Bybit push a new
    snapshot.
    """

    venue = "bybit"
    heartbeat_seconds = 20.0

    def __init__(
        self,
        symbols: Sequence[str],
        interval: str,
        emit: Emit,
        *,
        ws_url: str = "wss://stream.bybit.com/v5/public/spot",
        orderbook_depth: int = 50,
        **kwargs: Any,
    ):
        super().__init__(symbols, interval, emit, **kwargs)
        if orderbook_depth not in (1, 50, 200, 1000):
            raise ValueError("bybit spot orderbook depth must be 1, 50, 200 or 1000")
        self.ws_url = ws_url
        self.orderbook_depth = orderbook_depth
        self._last_seq: dict[str, int] = {}
        self.resync_count = 0

    def url(self) -> str:
        return self.ws_url

    def topics(self) -> list[str]:
        bybit_interval = _BYBIT_INTERVAL[self.interval]
        topics: list[str] = []
        for s in self.symbols:
            topics += [f"orderbook.{self.orderbook_depth}.{s}", f"publicTrade.{s}", f"kline.{bybit_interval}.{s}"]
        return topics

    async def on_connect(self, ws: WebSocketLike) -> None:
        await super().on_connect(ws)
        self._last_seq.clear()
        topics = self.topics()
        for i in range(0, len(topics), 10):  # spot: max 10 args per request
            await ws.send_json({"op": "subscribe", "args": topics[i : i + 10], "req_id": f"sub{i}"})

    async def heartbeat(self, ws: WebSocketLike) -> None:
        await ws.send_json({"op": "ping"})

    async def handle(self, payload: dict[str, Any]) -> None:
        self.message_count += 1
        if "op" in payload:
            if payload.get("op") == "subscribe" and payload.get("success") is False:
                logger.error("bybit_subscribe_failed", extra={"detail": payload.get("ret_msg")})
            return
        topic = str(payload.get("topic", ""))
        if topic.startswith("orderbook."):
            await self._orderbook(payload)
        elif topic.startswith("publicTrade."):
            await self._trades(payload)
        elif topic.startswith("kline."):
            await self._kline(payload)

    async def _orderbook(self, payload: dict[str, Any]) -> None:
        data = payload.get("data") or {}
        symbol = str(data.get("s", "")).upper()
        book = self.books.get(symbol)
        if book is None:
            return
        update_id = int(data["u"])
        seq = int(data.get("seq", 0))
        ts = _ms(payload.get("cts") or payload["ts"])
        try:
            if payload.get("type") == "snapshot" or update_id == 1:
                book.load_snapshot(data.get("b", []), data.get("a", []), update_id, ts)
                self._last_seq[symbol] = seq
                await self._emit_book(book, force=True)
                return
            if not book.synced:
                return  # wait for snapshot
            if update_id <= (book.last_update_id or 0) or seq < self._last_seq.get(symbol, 0):
                raise BookIntegrityError(f"non-increasing update id {update_id} after {book.last_update_id}")
            book.apply(data.get("b", []), data.get("a", []), update_id, ts)
            self._last_seq[symbol] = seq
        except BookIntegrityError as exc:
            await self._resubscribe(symbol, str(exc))
            return
        await self._emit_book(book)

    async def _resubscribe(self, symbol: str, reason: str) -> None:
        self.resync_count += 1
        logger.warning("book_resync", extra={"venue": self.venue, "symbol": symbol, "reason": reason})
        self.books[symbol].reset()
        await self.emit(FeedStatusEvent(self.venue, symbol, "resync", reason, datetime.now(timezone.utc)))
        if self._ws is not None:
            topic = f"orderbook.{self.orderbook_depth}.{symbol}"
            await self._ws.send_json({"op": "unsubscribe", "args": [topic]})
            await self._ws.send_json({"op": "subscribe", "args": [topic]})

    async def _trades(self, payload: dict[str, Any]) -> None:
        for row in payload.get("data") or []:
            symbol = str(row.get("s", "")).upper()
            if symbol not in self.books:
                continue
            side = "buy" if row.get("S") == "Buy" else "sell"
            await self.emit(
                TradeEvent(
                    Tick(
                        symbol=symbol,
                        timestamp=_ms(row["T"]),
                        price=Decimal(str(row["p"])),
                        size=Decimal(str(row["v"])),
                        side=side,
                        source=self.venue,
                        is_buyer_maker=side == "sell",
                        trade_id=str(row.get("i")),
                    )
                )
            )

    async def _kline(self, payload: dict[str, Any]) -> None:
        symbol = str(payload["topic"]).split(".")[-1].upper()
        if symbol not in self.books:
            return
        for row in payload.get("data") or []:
            if not row.get("confirm"):
                continue
            bar = normalize_bar(
                {"timestamp": int(row["start"]), "open": row["open"], "high": row["high"], "low": row["low"], "close": row["close"], "volume": row["volume"]},
                symbol=symbol,
                source=self.venue,
            )
            await self.emit(BarEvent(bar, _ms(int(row["end"]) + 1)))


# ============================================================= transport
async def run_adapter(
    session: aiohttp.ClientSession,
    adapter: VenueAdapter,
    stop: asyncio.Event,
    *,
    receive_timeout: float = 30.0,
) -> None:
    """Connect, dispatch, and reconnect with capped exponential backoff until ``stop``."""
    attempt = 0
    while not stop.is_set():
        reason = "closed"
        heartbeat_task: asyncio.Task[None] | None = None
        try:
            async with session.ws_connect(
                adapter.url(), heartbeat=20, timeout=aiohttp.ClientWSTimeout(ws_receive=receive_timeout), max_msg_size=16 * 2**20
            ) as ws:
                # aiohttp's ws_connect follows redirects with no option to refuse them
                # (3.14). Market data is read only from the configured endpoint: a
                # redirected handshake is closed before any message is read (Rev.2.5.2 review).
                handshake = getattr(ws, "_response", None)
                if handshake is None or handshake.history or handshake.url != URL(adapter.url()):
                    reason = "redirected handshake refused"
                    raise aiohttp.ClientConnectionError(f"websocket handshake for {adapter.url()} was redirected or unverifiable; refused")
                attempt = 0
                await adapter.on_connect(ws)
                opened = asyncio.get_running_loop().time()
                if adapter.heartbeat_seconds:
                    heartbeat_task = asyncio.create_task(_heartbeat_loop(adapter, ws, adapter.heartbeat_seconds))
                async for message in ws:
                    if stop.is_set():
                        reason = "stopping"
                        break
                    if message.type is aiohttp.WSMsgType.TEXT:
                        try:
                            payload = adapter.decode(message.data)
                        except ValueError:
                            logger.warning("ws_invalid_json", extra={"venue": adapter.venue})
                            continue
                        if isinstance(payload, dict):
                            try:
                                await adapter.handle(payload)
                            except Exception:
                                logger.exception("ws_handler_error", extra={"venue": adapter.venue})
                    elif message.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                        reason = f"socket {message.type.name.lower()}"
                        break
                    if asyncio.get_running_loop().time() - opened > adapter.max_connection_seconds:
                        reason = "proactive reconnect before venue 24h limit"
                        break
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            reason = f"{type(exc).__name__}: {exc}"
        finally:
            if heartbeat_task is not None:
                heartbeat_task.cancel()
        await adapter.on_disconnect(reason)
        if stop.is_set():
            return
        attempt += 1
        delay = min(30.0, 0.5 * 2 ** min(attempt, 6))
        logger.warning("ws_reconnecting", extra={"venue": adapter.venue, "reason": reason, "delay_s": delay})
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass


async def _heartbeat_loop(adapter: VenueAdapter, ws: WebSocketLike, interval: float) -> None:
    while True:
        await asyncio.sleep(interval)
        try:
            await adapter.heartbeat(ws)
        except Exception:
            logger.warning("ws_heartbeat_failed", extra={"venue": adapter.venue})
            return

