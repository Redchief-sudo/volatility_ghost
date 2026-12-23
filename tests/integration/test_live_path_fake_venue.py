"""Live code path end-to-end against an in-process Binance stand-in:
rules fetch -> REST warmup -> WS connect -> book sync -> trading ->
health/metrics endpoints -> graceful shutdown -> durable ledger."""
from __future__ import annotations

import asyncio
import socket

import aiohttp
import yaml

from persistence.ledger import Ledger
from runtime.bootstrap import run_paper
from tests.fixtures.fake_binance import FakeBinance, wait_for
from tests.fixtures.synthetic_market import write_config


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def test_run_paper_against_fake_binance(tmp_path):
    venue = FakeBinance(drift_per_bar=0.004)
    port = await venue.start()
    health_port = _free_port()
    ledger_path = tmp_path / "ledger.db"
    config_path = write_config(tmp_path / "cfg.yaml", ledger_path, ops={"health_port": health_port, "equity_interval_seconds": 1})
    config = yaml.safe_load(config_path.read_text())
    config["paper"]["rest_base"] = f"http://127.0.0.1:{port}"
    config["paper"]["ws_base"] = f"ws://127.0.0.1:{port}"
    config["paper"]["record_path"] = str(tmp_path / "rec")
    config["paper"]["instruments"]["BTCUSDT"] = {"base": "BTC", "quote": "USDT"}  # rules must come from the venue
    config_path.write_text(yaml.safe_dump(config))

    stop = asyncio.Event()
    task = asyncio.create_task(run_paper(config_path, stop=stop, simulated_checkpoints=True))  # SIMULATED: fake venue, local signer
    base = f"http://127.0.0.1:{health_port}"
    try:
        async with aiohttp.ClientSession() as session:

            async def healthy():
                try:
                    async with session.get(f"{base}/health") as r:
                        return r.status == 200 and await r.json()
                except aiohttp.ClientError:
                    return None

            body = await wait_for(healthy, timeout=15)
            assert body["status"] == "ok"

            async def traded():
                async with session.get(f"{base}/state") as r:
                    state = await r.json()
                return state if state["metrics"]["fills"] > 0 else None

            state = await wait_for(traded, timeout=30)
            assert state["market"]["BTCUSDT"]["book_synced"] is True
            assert "BTCUSDT" in state["positions"]
            async with session.get(f"{base}/metrics") as r:
                metrics = await r.text()
            assert "vg_healthy 1" in metrics and 'vg_position_quantity{symbol="BTCUSDT"}' in metrics
    finally:
        stop.set()
        exit_code = await asyncio.wait_for(task, timeout=15)
        await venue.stop()

    assert exit_code == 0
    assert venue.ws_connections >= 1
    ledger = Ledger(ledger_path)
    assert ledger.load_fills()
    # Shutdown cancels everything except venue-held protective stops, which
    # keep protecting open positions while the process is down.
    assert all(o.intent == "protective_stop" for o in ledger.load_orders(open_only=True))
    assert ledger.equity_history()
    ledger.close()
    recordings = list((tmp_path / "rec").glob("*.jsonl"))
    assert recordings and recordings[0].stat().st_size > 0
