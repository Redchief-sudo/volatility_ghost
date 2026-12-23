"""Kraken WebSocket v2 book / trade parsing and REST OHLC bars (Rev.2.5).

Vectors (tests/fixtures/kraken/):
* ``ws_book_snapshot_guide.json`` - Kraken's documented checksum example
  (docs.kraken.com, spot-ws-book-v2 guide; expected checksum 3310070434),
  as transcribed in nautilus_trader's test data.
* ``ws_book_update_nautilus.json`` - the guide book with the best bid's qty
  changed to 0.2; its checksum comes from nautilus_trader's independent
  implementation. Agreement is cross-implementation evidence, not Kraken's.
"""
from __future__ import annotations

import copy
import json
from decimal import Decimal
from pathlib import Path

import pytest

from data.feeds.live.events import BarEvent, BookEvent, FeedStatusEvent, TradeEvent
from data.feeds.live.kraken import KrakenSpotAdapter, PairPrecision, book_checksum, canonical_symbol, parse_ohlc, ws_symbol

VEC = Path(__file__).resolve().parents[1] / "fixtures" / "kraken"
D = Decimal


def _load(name: str) -> dict:
    return json.loads((VEC / name).read_text(), parse_float=Decimal)


class Sock:
    def __init__(self):
        self.sent = []

    async def send_json(self, data):
        self.sent.append(data)


async def _adapter(precision=None):
    events = []

    async def emit(e):
        events.append(e)

    adapter = KrakenSpotAdapter(["BTCUSD"], "1m", emit, depth=10, precision=precision, book_emit_interval_ms=0)
    sock = Sock()
    await adapter.on_connect(sock)
    return adapter, events, sock


def test_documented_checksum_vector():
    snap = _load("ws_book_snapshot_guide.json")["data"][0]
    bids = {D(str(l["price"])): D(str(l["qty"])) for l in snap["bids"]}
    asks = {D(str(l["price"])): D(str(l["qty"])) for l in snap["asks"]}
    assert book_checksum(bids, asks, None) == 3310070434 == snap["checksum"]
    assert book_checksum(bids, asks, PairPrecision(1, 8)) == 3310070434


def test_float_parsing_would_break_the_checksum():
    """The reason messages are decoded with exact decimals."""
    snap = json.loads((VEC / "ws_book_snapshot_guide.json").read_text())["data"][0]  # floats
    bids = {D(str(l["price"])): D(str(l["qty"])) for l in snap["bids"]}
    asks = {D(str(l["price"])): D(str(l["qty"])) for l in snap["asks"]}
    assert book_checksum(bids, asks, None) != 3310070434


async def test_snapshot_then_update_verified_and_emitted():
    adapter, events, sock = await _adapter()
    assert [m["params"]["channel"] for m in sock.sent] == ["book", "trade"]
    await adapter.handle(adapter.decode((VEC / "ws_book_snapshot_guide.json").read_text()))
    await adapter.handle(adapter.decode((VEC / "ws_book_update_nautilus.json").read_text()))
    books = [e for e in events if isinstance(e, BookEvent)]
    assert len(books) == 2 and adapter.checksum_failures == 0 and adapter.resync_count == 0
    assert books[-1].book.bids[0].price == D("45283.5") and books[-1].book.bids[0].size == D("0.2")


async def test_checksum_mismatch_resubscribes_and_emits_nothing():
    adapter, events, sock = await _adapter()
    await adapter.handle(adapter.decode((VEC / "ws_book_snapshot_guide.json").read_text()))
    bad = _load("ws_book_update_nautilus.json")
    bad["data"][0]["checksum"] = 1
    before = len([e for e in events if isinstance(e, BookEvent)])
    await adapter.handle(bad)
    assert adapter.checksum_failures == 1 and adapter.resync_count == 1
    assert len([e for e in events if isinstance(e, BookEvent)]) == before  # the diverged book is never published
    assert any(isinstance(e, FeedStatusEvent) and e.status == "resync" for e in events)
    assert sock.sent[-1]["method"] == "unsubscribe" and not adapter.books["BTCUSD"].synced  # stopped now
    await adapter._resync_tasks["BTCUSD"]
    assert sock.sent[-1]["method"] == "subscribe" and sock.sent[-1]["params"]["snapshot"] is True  # resubscribed after the backoff


async def test_update_before_snapshot_is_ignored():
    adapter, events, _ = await _adapter()
    await adapter.handle(_load("ws_book_update_nautilus.json"))
    assert not [e for e in events if isinstance(e, BookEvent)] and adapter.resync_count == 0


async def test_levels_beyond_subscribed_depth_are_truncated_before_the_checksum():
    adapter, events, _ = await _adapter()
    await adapter.handle(adapter.decode((VEC / "ws_book_snapshot_guide.json").read_text()))
    update = copy.deepcopy(_load("ws_book_update_nautilus.json"))
    # a new best ask pushes the 10th ask out of a depth-10 book
    update["data"][0]["bids"] = []
    update["data"][0]["asks"] = [{"price": D("45285.0"), "qty": D("0.50000000")}]
    book = adapter.books["BTCUSD"]
    asks = dict(book.asks)
    asks[D("45285.0")] = D("0.50000000")
    kept = dict(sorted(asks.items())[:10])
    update["data"][0]["checksum"] = book_checksum(book.bids, kept, None)
    await adapter.handle(update)
    assert adapter.resync_count == 0 and len(book.asks) == 10 and D("45299.5") not in book.asks


async def test_trade_messages():
    adapter, events, _ = await _adapter()
    await adapter.handle(adapter.decode(json.dumps({
        "channel": "trade", "type": "update",
        "data": [{"symbol": "BTC/USD", "side": "sell", "price": 45280.1, "qty": 0.25, "ord_type": "market", "trade_id": 4665906, "timestamp": "2023-09-25T07:49:37.708706Z"}],
    })))
    [trade] = [e for e in events if isinstance(e, TradeEvent)]
    assert trade.tick.price == D("45280.1") and trade.tick.size == D("0.25") and trade.tick.side == "sell" and trade.tick.trade_id == "4665906"


def test_ohlc_closed_bars_only():
    rows = [
        [1688671200, "30306.1", "30306.2", "30305.7", "30305.7", "30306.1", "3.39243896", 23],
        [1688671260, "30304.5", "30304.5", "30300.0", "30300.0", "30300.3", "4.42996871", 18],
        [1688671320, "30300.3", "30300.4", "30291.4", "30291.4", "30294.7", "2.13024789", 25],  # current, open
    ]
    bars = parse_ohlc(rows, "BTCUSD", "1m")
    assert len(bars) == 2 and all(isinstance(b, BarEvent) for b in bars)
    assert bars[-1].close_time.timestamp() == 1688671320 and bars[-1].bar.close == pytest.approx(30300.0)


def test_identity_and_intervals():
    assert ws_symbol("BTCUSD") == "BTC/USD" and canonical_symbol("XBT/USD") == "BTCUSD" and canonical_symbol("XDG/USD") == "DOGEUSD"
    with pytest.raises(ValueError, match="no 3m bars"):
        KrakenSpotAdapter(["BTCUSD"], "3m", lambda e: None)


async def test_ohlc_poller_waits_for_the_just_closed_bar_and_never_repeats():
    """Kraken commits a bar some time after its end: the poller retries
    until that bar appears instead of skipping to the next interval, and
    emits every bar once, in order."""
    import asyncio
    from datetime import datetime, timezone

    from data.feeds.live.kraken import run_ohlc_poller

    T = 1_700_000_040 - 1_700_000_040 % 60
    now = {"t": T + 1.0}
    committed = {"last_close": T - 60}  # the bar closing at T is not committed yet
    emitted: list[float] = []
    calls: list[float] = []
    stop = asyncio.Event()

    async def fetch(session, symbol, interval, **kw):
        calls.append(now["t"])
        if len(calls) == 2:
            committed["last_close"] = T  # published on the retry
        if len(calls) == 3:
            committed["last_close"] = T + 60
        opens = list(range(T - 600, committed["last_close"], 60)) + [committed["last_close"]]  # last row = open candle
        return parse_ohlc([[o, "1", "2", "0.5", "1.5", "1.2", "3", 4] for o in opens], symbol, interval)

    async def emit(event):
        emitted.append(event.close_time.timestamp())
        if len(emitted) == 3:
            stop.set()

    async def sleep(delay):
        now["t"] += delay
        return stop.is_set()

    clock = lambda: datetime.fromtimestamp(now["t"], tz=timezone.utc)  # noqa: E731
    await asyncio.wait_for(run_ohlc_poller(None, ["BTCUSD"], "1m", emit, stop, clock=clock, fetch=fetch, sleep=sleep), timeout=5)
    assert emitted == [T - 60, T, T + 60]
    assert calls[1] - calls[0] == 2.0  # retried after retry_seconds, not a full interval later
    assert calls[2] >= T + 60  # then waited for the next boundary


def test_kraken_rules_are_keyed_by_canonical_symbol_and_only_online():
    from execution.venue_rules import parse_kraken_rules
    from tests.fixtures.fake_kraken import ASSET_PAIRS

    pairs = {**ASSET_PAIRS, "XETHZUSD": {**ASSET_PAIRS["XETHZUSD"], "status": "cancel_only"}}
    rules = parse_kraken_rules(pairs)
    assert set(rules) == {"BTCUSD"}  # XBT/USD -> BTCUSD; a cancel_only pair is not tradable
    r = rules["BTCUSD"]
    assert (r.quantity_step, r.minimum_quantity, r.minimum_notional, r.tick_size) == (Decimal("1E-8"), Decimal("0.00005"), Decimal("0.5"), Decimal("0.1"))


def _paper_cfg(tmp_path, **paper):
    import yaml

    from tests.fixtures.synthetic_market import write_config

    path = write_config(tmp_path / "cfg.yaml", tmp_path / "l.db")
    cfg = yaml.safe_load(path.read_text())
    cfg["paper"].update(paper)
    path.write_text(yaml.safe_dump(cfg))
    return path


def test_paper_config_accepts_kraken_market_data_and_only_kraken_intervals(tmp_path):
    from core.exceptions import ConfigurationError
    from core.paper_config import load_paper_config

    ok = _paper_cfg(tmp_path, venue="kraken", symbols=["BTCUSD"], quote_asset="USD", instruments={"BTCUSD": {"base": "BTC", "quote": "USD"}})
    assert load_paper_config(ok).venue == "kraken"
    bad = _paper_cfg(tmp_path, venue="kraken", symbols=["BTCUSD"], quote_asset="USD", interval="3m", instruments={"BTCUSD": {"base": "BTC", "quote": "USD"}})
    with pytest.raises(ConfigurationError, match="Kraken publishes"):
        load_paper_config(bad)


async def test_persistent_checksum_mismatch_backs_off_instead_of_storming():
    """Review finding 6 / AGENTS §9: wrong precision for a pair must not
    turn every snapshot into an immediate unsubscribe+subscribe."""
    import asyncio

    from data.feeds.live.kraken import RESYNC_MAX_DELAY

    adapter, events, sock = await _adapter(precision={"BTCUSD": PairPrecision(3, 3)})  # wrong: every checksum fails
    delays = []

    async def sleep(d):
        delays.append(d)

    adapter._sleep = sleep
    snapshot = (VEC / "ws_book_snapshot_guide.json").read_text()
    for _ in range(12):
        await adapter.handle(adapter.decode(snapshot))
        await adapter.handle(adapter.decode(snapshot))  # a second message while the retry is pending
        await asyncio.gather(*adapter._resync_tasks.values())
    assert delays == [min(0.5 * 2 ** (i * 2), RESYNC_MAX_DELAY) for i in range(12)]  # doubles per failure (2 per round), capped
    subscribes = [m for m in sock.sent[2:] if m["method"] == "subscribe"]
    assert len(subscribes) == 12  # one per round, never one per message
    assert not any(isinstance(e, BookEvent) for e in events)


async def test_verified_message_resets_the_backoff():
    adapter, events, sock = await _adapter()
    adapter._sleep = lambda d: asyncio_sleep0()
    adapter._resync_failures["BTCUSD"] = 7
    await adapter.handle(adapter.decode((VEC / "ws_book_snapshot_guide.json").read_text()))
    assert adapter._resync_failures["BTCUSD"] == 0


async def asyncio_sleep0():
    import asyncio

    await asyncio.sleep(0)
