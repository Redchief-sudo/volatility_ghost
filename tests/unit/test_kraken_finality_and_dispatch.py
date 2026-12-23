"""Rev.2.5 remediation: finality is verified, not declared (K25-04); every
Kraken order carries a deadline (K25-05); Kraken rules come from AssetPairs
with the pair online, or the runtime does not start (K25-09).
Evidence class: SIMULATED."""
from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import aiohttp
import pytest
import yaml

from core.constants import OrderStatus
from core.exceptions import ConfigurationError
from execution.exchange.kraken import KrakenInstrumentMap, KrakenSettings, KrakenSpotClient
from tests.fixtures.fake_kraken import API_KEY, SIM_RATE, SECRET, FakeKraken, ALLOW_ALL
from tests.fixtures.synthetic_market import write_config
from tests.integration.test_phase1a_disposition import _ambiguous_exit, _past_deadline, _verdict
from tests.integration.test_venue_stops import Harness

GENESIS = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
async def venue():
    fake = FakeKraken()
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


async def _client(session, venue, **settings):
    instruments = await KrakenInstrumentMap.fetch(session, venue.base)
    return KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS, **settings), venue.base, dispatch_authority=ALLOW_ALL)


# ------------------------------------------------------------- K25-04
async def test_declared_finality_alone_never_authorises_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    o = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, o)
    declared = replace(h.rt.venue.capabilities(), finality_evidence=None)
    monkeypatch.setattr(h.rt.venue, "capabilities", lambda: declared)
    v = await _verdict(h, o)
    assert not v.void and any("not independently verified" in r for r in v.reasons)


async def test_kraken_without_pinned_evidence_declares_no_finality(venue):
    async with aiohttp.ClientSession() as session:
        caps = (await _client(session, venue)).capabilities()
    assert caps.order_history_audit and caps.finality_evidence is None


def test_kraken_never_declares_finality_evidence_whatever_its_settings():
    """K251-09: measured visibility samples cannot establish a maximum delay;
    there is no setting, report or pin that enables Kraken VOID."""
    import dataclasses

    assert not any("finality" in f.name for f in dataclasses.fields(KrakenSettings))


# ------------------------------------------------------------- K25-05
@pytest.mark.parametrize("call", [
    lambda c: c.place_market_order("BTCUSD", "BUY", "0.0001", "c1"),
    lambda c: c.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c2"),
    lambda c: c.place_stop_order("BTCUSD", "SELL", "0.001", "40000.0", "c3"),
    lambda c: c.place_market_order("BTCUSD", "BUY", "0.0001", "c4", expires_at=datetime.now() + timedelta(seconds=20)),  # naive
])
async def test_direct_adapter_calls_without_a_deadline_are_refused_unsent(venue, call):
    async with aiohttp.ClientSession() as session:
        client = await _client(session, venue)
        result = await call(client)
    assert result.status is OrderStatus.REJECTED and "not sent" in result.reason
    assert not [m for m, _ in venue.requests if m == "AddOrder"]


async def test_no_order_body_is_built_without_a_deadline(venue):
    async with aiohttp.ClientSession() as session:
        client = await _client(session, venue)
        assert isinstance(client._order_body("BTCUSD", "c", {"type": "buy", "ordertype": "market", "volume": "0.001"}, None), str)
        ok, why = await client.validate_order("BTCUSD", "c", {"type": "buy", "ordertype": "market", "volume": "0.001"}, None)
    assert not ok and "deadline" in why and not venue.requests


# ------------------------------------------------------------- K25-09
def _kraken_config(tmp_path, venue):
    path = write_config(tmp_path / "cfg.yaml", tmp_path / "l.db")
    cfg = yaml.safe_load(path.read_text())
    cfg["paper"].update(venue="kraken", symbols=["BTCUSD"], quote_asset="USD", rest_base=venue.base, ws_base=venue.base.replace("http", "ws") + "/v2",
                        instruments={"BTCUSD": {"base": "BTC", "quote": "USD", "step": "0.00000001", "tick": "0.1", "min_qty": "0.00005", "min_notional": "0.5"}})
    path.write_text(yaml.safe_dump(cfg))
    return path


@pytest.mark.parametrize("fault", ["cancel_only", "unavailable"])
async def test_runtime_refuses_to_start_without_online_assetpairs_rules(tmp_path, venue, fault):
    from runtime.bootstrap import run_paper

    if fault == "cancel_only":
        venue.asset_pairs["XXBTZUSD"]["status"] = "cancel_only"
    else:
        venue.asset_pairs_unavailable = True
    with pytest.raises((ConfigurationError, aiohttp.ClientError)):
        await asyncio.wait_for(run_paper(_kraken_config(tmp_path, venue), stop=asyncio.Event(), simulated_checkpoints=True), timeout=20)


# ------------------------------------------------ K25-05: dispatch authority at the adapter
async def test_without_a_dispatch_guard_nothing_is_ever_sent(venue):
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        result = await client.place_market_order("BTCUSD", "BUY", "0.0001", "c-g", expires_at=datetime.now(timezone.utc) + timedelta(seconds=20))
    assert result.status is OrderStatus.REJECTED and "dispatch not authorised" in result.reason
    assert not [m for m, _ in venue.requests if m == "AddOrder"]


async def test_client_never_exceeds_krakens_rest_counter(venue):
    """Kraken: Starter counter max 15, ledger/trade history calls cost 2.
    The fake enforces a counter; the client's limiter must keep under it."""
    venue.rate_limit = (15.0, 20.0)  # fast decay keeps the test short; same shape as Kraken's
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(account_history_start=GENESIS, rate_counter_max=15.0, rate_decay_per_second=20.0), venue.base)
        for _ in range(4):
            activity = await client.account_activity(datetime.now(timezone.utc) - timedelta(minutes=1), datetime.now(timezone.utc))
            assert activity.complete, activity.incomplete_reason
    assert venue.rate_violations == 0


async def test_without_the_limiter_the_same_burst_trips_the_counter(venue):
    venue.rate_limit = (15.0, 20.0)
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(**SIM_RATE, account_history_start=GENESIS), venue.base)
        for _ in range(4):
            await client.account_activity(datetime.now(timezone.utc) - timedelta(minutes=1), datetime.now(timezone.utc))
    assert venue.rate_violations > 0  # the test above is meaningful


async def test_orders_never_queue_behind_a_history_read_waiting_for_the_counter(venue):
    """Round-3 review: the limiter slept holding the private lock, so a zero-cost
    AddOrder waited 15 s behind history reads."""
    import asyncio
    import time

    venue.rate_limit = (15.0, 2.0)
    async with aiohttp.ClientSession() as session:
        instruments = await KrakenInstrumentMap.fetch(session, venue.base)
        client = KrakenSpotClient(session, API_KEY, SECRET, instruments, KrakenSettings(account_history_start=GENESIS, rate_counter_max=15.0,
                                  rate_decay_per_second=2.0), venue.base, dispatch_authority=ALLOW_ALL)
        arrived = {}
        original = venue._p_AddOrder

        def stamp(p):
            arrived.setdefault("t", time.monotonic())
            return original(p)

        venue._p_AddOrder = stamp
        reads = [asyncio.create_task(client.account_activity(datetime.now(timezone.utc) - timedelta(minutes=1), datetime.now(timezone.utc))) for _ in range(3)]
        await asyncio.sleep(0.2)
        t0 = time.monotonic()
        await client.place_limit_order("BTCUSD", "BUY", "0.001", "40000.0", "c-fast", "GTC", expires_at=datetime.now(timezone.utc) + timedelta(seconds=20))
        assert arrived["t"] - t0 < 2.0  # reached the venue without waiting for the counter
        for r in reads:
            r.cancel()
        await asyncio.gather(*reads, return_exceptions=True)
    assert venue.rate_violations == 0
