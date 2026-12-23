"""Paper runtime on Kraken market data, end to end against the protocol-level
fake Kraken: AssetPairs -> rules (XBT/USD -> BTCUSD) -> OHLC warmup -> WS v2
book (checksum-verified) -> OHLC closed bars -> trading on the simulated
venue -> recording -> graceful shutdown. Evidence class: SIMULATED.

The market clock is accelerated (one 1m bar per two real seconds) for both the
fake venue and the bar poller; nothing else is patched."""
from __future__ import annotations

import asyncio
import functools
import socket
from datetime import datetime, timezone
from decimal import Decimal

import aiohttp
import yaml

import data.feeds.live.kraken as kraken_feed
from persistence.ledger import Ledger
from runtime.bootstrap import run_paper
from tests.fixtures.fake_binance import wait_for
from tests.fixtures.fake_kraken import FakeKraken
from tests.fixtures.synthetic_market import write_config


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_run_paper_on_fake_kraken_market_data(tmp_path, monkeypatch):
    venue = FakeKraken()
    venue.speed = 30.0  # one 1m bar per 2 s: headroom for a loaded CI host
    venue.drift_per_bar = Decimal("0.004")
    port = await venue.start()
    clock = lambda: datetime.fromtimestamp(venue.market_time(), tz=timezone.utc)  # noqa: E731

    async def sleep(stop, delay):
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(0.0, delay) / venue.speed)
            return True
        except asyncio.TimeoutError:
            return False

    real_poller = kraken_feed.run_ohlc_poller

    async def accelerated(session, symbols, interval, emit, stop, **kw):
        return await real_poller(session, symbols, interval, emit, stop, clock=clock, sleep=functools.partial(sleep, stop), **kw)

    monkeypatch.setattr(kraken_feed, "run_ohlc_poller", accelerated)

    health_port = _free_port()
    ledger_path = tmp_path / "ledger.db"
    config_path = write_config(tmp_path / "cfg.yaml", ledger_path, ops={"health_port": health_port, "equity_interval_seconds": 1})
    config = yaml.safe_load(config_path.read_text())
    paper = config["paper"]
    paper.update(venue="kraken", symbols=["BTCUSD"], quote_asset="USD", rest_base=f"http://127.0.0.1:{port}", ws_base=f"ws://127.0.0.1:{port}/v2")
    paper["record_path"] = str(tmp_path / "rec")
    paper["instruments"] = {"BTCUSD": {"base": "BTC", "quote": "USD"}}  # rules must come from AssetPairs
    config_path.write_text(yaml.safe_dump(config))

    stop = asyncio.Event()
    task = asyncio.create_task(run_paper(config_path, stop=stop, simulated_checkpoints=True))
    base = f"http://127.0.0.1:{health_port}"
    try:
        async with aiohttp.ClientSession() as session:

            async def healthy():
                if task.done():
                    raise AssertionError(f"runtime exited early: {task.result()}")
                try:
                    async with session.get(f"{base}/health") as r:
                        return r.status == 200 and await r.json()
                except aiohttp.ClientError:
                    return None

            assert (await wait_for(healthy, timeout=20))["status"] == "ok"

            async def traded():
                async with session.get(f"{base}/state") as r:
                    state = await r.json()
                return state if state["metrics"]["fills"] > 0 else None

            state = await wait_for(traded, timeout=45)
            assert state["market"]["BTCUSD"]["book_synced"] is True
            assert "BTCUSD" in state["positions"]
    finally:
        stop.set()
        exit_code = await asyncio.wait_for(task, timeout=20)
        await venue.stop()

    assert exit_code == 0
    assert venue.ws_messages >= 1 and venue.signature_failures == 0
    ledger = Ledger(ledger_path)
    fills = ledger.load_fills()
    assert fills and all(f.symbol == "BTCUSD" for f in fills)
    # Rev.2.5.2 review: every order the runtime dispatches - entry, exit, protective
    # stop - is journaled with a risk reservation that covers its canonical intent.
    import json

    from execution.intent import OrderIntent, Reservation

    begins = [json.loads(r["detail"]) for r in ledger._conn.execute("SELECT detail FROM dispatch_events WHERE action='submit' AND phase='begin'")]
    intents = {d["intent"] for d in begins}
    assert "open_long" in intents and "protective_stop" in intents, intents
    for d in begins:
        assert d["reservation"] is not None, d["intent"]
        assert Reservation(**d["reservation"]).covers(OrderIntent(**d["order_intent"])) is None, d
        fee = Decimal(d["reservation"]["max_fee_rate"])
        assert fee > 0, d  # fee-inclusive (K252-EXT-06)
        if d["order_intent"]["side"] == "sell":  # exits and stops reserve exactly what they can consume, never more
            assert Decimal(d["reservation"]["max_quantity"]) == Reservation.sell_inventory(Decimal(d["order_intent"]["quantity"]), fee), d
        else:
            terms = d["order_intent"]
            assert Decimal(d["reservation"]["max_notional"]) == Reservation.buy_capital(Decimal(terms["quantity"]) * Decimal(terms["limit_price"]), fee), d
    ledger.close()
    assert list((tmp_path / "rec").glob("*.jsonl"))
