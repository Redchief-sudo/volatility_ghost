from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from core.models import MarketSnapshot
from data.feeds.live.adapters import BinanceSpotAdapter, BybitSpotAdapter
from data.feeds.live.codec import decode, encode
from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, TradeEvent
from data.feeds.live.service import MarketDataService

D = Decimal
E0 = 1_767_225_600_000  # 2026-01-01T00:00:00Z in ms


class Sink:
    def __init__(self):
        self.events = []

    async def __call__(self, event):
        self.events.append(event)

    def of(self, kind):
        return [e for e in self.events if isinstance(e, kind)]


def _diff(U, u, bids=(), asks=(), t=0):
    return {"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "E": E0 + t, "s": "BTCUSDT", "U": U, "u": u, "b": list(bids), "a": list(asks)}}


async def _settle():
    for _ in range(5):
        await asyncio.sleep(0)


# ------------------------------------------------------------------ Binance
async def test_binance_book_sync_follows_documented_procedure():
    sink = Sink()

    async def snapshot(symbol):
        return {"lastUpdateId": 105, "bids": [["100", "1"], ["99", "2"]], "asks": [["101", "1"], ["102", "3"]]}

    adapter = BinanceSpotAdapter(["BTCUSDT"], "1m", sink, snapshot, book_emit_interval_ms=0)
    await adapter.handle(_diff(100, 104, bids=[["98", "5"]]))  # stale: u <= lastUpdateId, dropped
    await adapter.handle(_diff(105, 107, bids=[["100", "4"]], t=1))  # straddles 106
    await _settle()
    book = adapter.books["BTCUSDT"]
    assert book.synced and book.last_update_id == 107
    assert book.bids[D("100")] == D("4") and D("98") not in book.bids
    await adapter.handle(_diff(108, 110, asks=[["101", "0"]], t=2))
    assert book.best_ask() == D("102")
    assert any(e.status == "book_synced" for e in sink.of(FeedStatusEvent))
    assert sink.of(BookEvent)[-1].book.best_ask() == D("102")


async def test_binance_sequence_gap_triggers_resync():
    sink = Sink()
    calls = []

    async def snapshot(symbol):
        calls.append(symbol)
        return {"lastUpdateId": 10 if len(calls) == 1 else 200, "bids": [["100", "1"]], "asks": [["101", "1"]]}

    adapter = BinanceSpotAdapter(["BTCUSDT"], "1m", sink, snapshot)
    await adapter.handle(_diff(10, 11))
    await _settle()
    await adapter.handle(_diff(50, 60))  # gap: expected U=12
    assert any(e.status == "resync" for e in sink.of(FeedStatusEvent))
    await adapter.handle(_diff(195, 201, t=5))
    await _settle()
    assert adapter.books["BTCUSDT"].synced and adapter.books["BTCUSDT"].last_update_id == 201
    assert adapter.resync_count == 1 and len(calls) == 2


async def test_binance_trade_and_closed_kline_only():
    sink = Sink()
    adapter = BinanceSpotAdapter(["BTCUSDT"], "1m", sink, lambda s: None)
    await adapter.handle({"data": {"e": "trade", "E": E0, "s": "BTCUSDT", "t": 9, "p": "100.5", "q": "0.2", "T": E0, "m": True}})
    kline = {"t": E0, "T": E0 + 59_999, "s": "BTCUSDT", "i": "1m", "o": "100", "c": "101", "h": "102", "l": "99", "v": "5", "x": False}
    await adapter.handle({"data": {"e": "kline", "E": E0, "s": "BTCUSDT", "k": kline}})
    await adapter.handle({"data": {"e": "kline", "E": E0, "s": "BTCUSDT", "k": {**kline, "x": True}}})
    [trade] = sink.of(TradeEvent)
    assert trade.tick.side == "sell" and trade.tick.price == D("100.5")
    [bar] = sink.of(BarEvent)
    assert bar.bar.close == 101.0 and bar.close_time == datetime(2026, 1, 1, 0, 1, tzinfo=timezone.utc)


# -------------------------------------------------------------------- Bybit
class FakeWs:
    def __init__(self):
        self.sent = []

    async def send_json(self, data):
        self.sent.append(data)


async def test_bybit_subscribe_snapshot_delta_and_resubscribe():
    sink = Sink()
    ws = FakeWs()
    adapter = BybitSpotAdapter(["BTCUSDT"], "1m", sink, book_emit_interval_ms=0)
    await adapter.on_connect(ws)
    assert ws.sent[0]["args"] == ["orderbook.50.BTCUSDT", "publicTrade.BTCUSDT", "kline.1.BTCUSDT"]
    topic = "orderbook.50.BTCUSDT"
    await adapter.handle({"topic": topic, "type": "delta", "ts": E0, "data": {"s": "BTCUSDT", "b": [], "a": [], "u": 5, "seq": 1}})
    assert not adapter.books["BTCUSDT"].synced  # deltas before snapshot ignored
    await adapter.handle({"topic": topic, "type": "snapshot", "ts": E0, "data": {"s": "BTCUSDT", "b": [["100", "1"]], "a": [["101", "1"]], "u": 10, "seq": 100}})
    await adapter.handle({"topic": topic, "type": "delta", "ts": E0 + 20, "data": {"s": "BTCUSDT", "b": [["100.5", "2"]], "a": [], "u": 11, "seq": 101}})
    assert adapter.books["BTCUSDT"].best_bid() == D("100.5")
    await adapter.handle({"topic": topic, "type": "delta", "ts": E0 + 40, "data": {"s": "BTCUSDT", "b": [], "a": [], "u": 11, "seq": 102}})
    assert {"op": "subscribe", "args": [topic]} in ws.sent  # resubscribed
    assert not adapter.books["BTCUSDT"].synced
    await adapter.handle({"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": E0, "data": [{"T": E0, "s": "BTCUSDT", "S": "Buy", "v": "0.1", "p": "100.7", "i": "t1"}]})
    assert sink.of(TradeEvent)[0].tick.side == "buy"


async def test_bybit_crossed_book_is_rejected():
    sink = Sink()
    adapter = BybitSpotAdapter(["BTCUSDT"], "1m", sink)
    await adapter.on_connect(FakeWs())
    topic = "orderbook.50.BTCUSDT"
    await adapter.handle({"topic": topic, "type": "snapshot", "ts": E0, "data": {"s": "BTCUSDT", "b": [["100", "1"]], "a": [["101", "1"]], "u": 10, "seq": 1}})
    await adapter.handle({"topic": topic, "type": "delta", "ts": E0, "data": {"s": "BTCUSDT", "b": [["102", "1"]], "a": [], "u": 11, "seq": 2}})
    assert adapter.resync_count == 1


# ------------------------------------------------------------------ service
def _bar(minute: int, close: float = 100.0) -> MarketSnapshot:
    ts = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=minute)
    return MarketSnapshot("BTCUSDT", ts.isoformat().replace("+00:00", "Z"), close, close + 1, close - 1, close, 1.0, "binance")


def _bar_event(minute: int) -> BarEvent:
    bar = _bar(minute)
    return BarEvent(bar, datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=minute + 1))


async def test_service_backfills_bar_gap_before_release():
    async def backfill(symbol, limit):
        return [_bar(m) for m in range(0, 10)]

    service = MarketDataService(["BTCUSDT"], "1m", backfill=backfill, clock=lambda: datetime(2026, 1, 1, 0, 10, tzinfo=timezone.utc))
    await service.on_event(_bar_event(0))
    await service.on_event(_bar_event(4))  # minutes 1-3 missed during reconnect
    released = (await service.take(0)) + (await service.take(0))
    minutes = [e.bar.timestamp[14:16] for e in released if isinstance(e, BarEvent)]
    assert minutes == ["00", "01", "02", "03", "04"]
    assert [b.timestamp[14:16] for b in service.bars("BTCUSDT")] == ["00", "01", "02", "03", "04"]
    await service.on_event(_bar_event(4))  # duplicate ignored
    assert await service.take(0) == []
    assert len(service.bars("BTCUSDT")) == 5


async def test_service_state_never_runs_ahead_of_consumer():
    service = MarketDataService(["BTCUSDT"], "1m")
    for minute in range(3):
        await service.on_event(_bar_event(minute))
    assert service.bars("BTCUSDT") == []  # produced but not yet consumed
    await service.take(0)
    assert len(service.bars("BTCUSDT")) == 1


async def test_service_staleness_and_book_coalescing():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    service = MarketDataService(["BTCUSDT"], "1m", clock=lambda: now)
    assert service.is_stale("BTCUSDT", 5)
    from data.tick_normalization import OrderBookLevel, OrderBookSnapshot

    book = OrderBookSnapshot("BTCUSDT", now, (OrderBookLevel(D("100"), D("1")),), (OrderBookLevel(D("101"), D("1")),), "binance")
    newer = OrderBookSnapshot("BTCUSDT", now, (OrderBookLevel(D("100.5"), D("1")),), (OrderBookLevel(D("101"), D("1")),), "binance")
    await service.on_event(BookEvent(book))
    await service.on_event(BookEvent(newer))
    assert service.queue.qsize() == 1  # coalesced
    [applied] = await service.take(0)
    assert applied.book.best_bid() == D("100.5")  # consumer sees the newest book
    assert not service.is_stale("BTCUSDT", 5)
    assert service.is_stale("BTCUSDT", 5, now + timedelta(seconds=6))
    await service.on_event(FeedStatusEvent("binance", None, "disconnected", "x", now))
    await service.take(0)
    assert service.book("BTCUSDT") is None
    assert service.is_stale("BTCUSDT", 5)
    assert service.mark("BTCUSDT") is None  # no trade or bar to fall back on


def test_codec_round_trip_is_lossless():
    from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick

    now = datetime(2026, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc)
    events = [
        TradeEvent(Tick("BTCUSDT", now, D("100.12345678"), D("0.00000001"), "buy", "binance", False, "1")),
        BookEvent(OrderBookSnapshot("BTCUSDT", now, (OrderBookLevel(D("100"), D("1.5")),), (OrderBookLevel(D("101"), D("2")),), "bybit", 7)),
        _bar_event(3),
        FeedStatusEvent("binance", "BTCUSDT", "resync", "gap", now),
    ]
    for event in events:
        assert decode(encode(event)) == event
