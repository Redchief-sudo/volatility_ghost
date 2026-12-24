from __future__ import annotations

import asyncio
import logging
import signal
from pathlib import Path
from typing import Any

import aiohttp

from core.exceptions import ConfigurationError
from core.logging_setup import setup_logging
from core.paper_config import PaperConfig, load_paper_config, with_ledger
from data.feeds.live.adapters import BinanceSpotAdapter, BybitSpotAdapter, VenueAdapter, binance_snapshot_fetcher, run_adapter
from data.feeds.live.events import BarEvent
from data.feeds.live.recorder import MarketRecorder, read_recording
from data.feeds.live.rest_backfill import rest_bar_backfill
from data.feeds.live.service import MarketDataService
from execution.orders import ExchangeRules
from execution.venue_rules import fetch_public_rules, resolve_rules
from ops.alerts import AlertManager
from ops.health import HealthServer
from persistence.ledger import Ledger
from runtime.paper import PaperTradingRuntime, RuntimeClock
from strategies.registry import get_strategy

logger = logging.getLogger(__name__)


def configured_rules(cfg: PaperConfig) -> dict[str, ExchangeRules]:
    return {
        s: ExchangeRules(
            quantity_step=i.quantity_step, minimum_quantity=i.minimum_quantity, minimum_notional=i.minimum_notional, tick_size=i.tick_size
        )
        for s, i in cfg.instruments.items()
        if i.has_rules
    }


async def _kraken_instruments(cfg: PaperConfig, session: aiohttp.ClientSession) -> Any:
    """AssetPairs for the configured symbols (REST names, book precision).
    Required: without it the book checksum and OHLC pair names are unknown."""
    from execution.exchange.kraken import KrakenInstrumentMap

    try:
        instruments = await KrakenInstrumentMap.fetch(session, cfg.rest_base or "https://api.kraken.com")
    except ValueError as exc:  # strict envelope: non-200, redirect, malformed or error answer
        raise ConfigurationError(f"Kraken AssetPairs unusable: {exc}") from exc
    missing = [s for s in cfg.symbols if s not in instruments.pairs]
    if missing:
        raise ConfigurationError(f"paper.symbols not listed by Kraken AssetPairs: {missing}")
    halted = {s: instruments.pairs[s].status for s in cfg.symbols if instruments.pairs[s].status != "online"}
    if halted:
        raise ConfigurationError(f"Kraken pairs not online (K25-09): {halted}")
    return instruments


def _build_adapter(cfg: PaperConfig, session: aiohttp.ClientSession, emit: Any, kraken: Any = None) -> VenueAdapter:
    if cfg.venue == "kraken":
        from data.feeds.live.kraken import KrakenSpotAdapter, PairPrecision

        precision = {s: PairPrecision(kraken.pairs[s].pair_decimals, kraken.pairs[s].lot_decimals) for s in cfg.symbols}
        from data.feeds.live.kraken import KRAKEN_WS_URL

        return KrakenSpotAdapter(cfg.symbols, cfg.interval, emit, precision=precision, ws_url=cfg.ws_base or KRAKEN_WS_URL)
    if cfg.venue == "binance":
        return BinanceSpotAdapter(
            cfg.symbols,
            cfg.interval,
            emit,
            binance_snapshot_fetcher(session, cfg.rest_base or "https://api.binance.com"),
            **({"ws_base": cfg.ws_base} if cfg.ws_base else {}),
        )
    return BybitSpotAdapter(cfg.symbols, cfg.interval, emit, **({"ws_url": cfg.ws_base} if cfg.ws_base else {}))


def _install_signal_handlers(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):  # non-POSIX
            signal.signal(sig, lambda *_: stop.set())


async def run_paper(config_path: Path, *, stop: asyncio.Event | None = None, simulated_checkpoints: bool = False) -> int:
    """Live market data + simulated execution until SIGINT/SIGTERM.

    The deployment entry point signs checkpoints through the external signing
    service. A ``local_simulated`` checkpoint configuration is accepted only
    when the caller classifies the run as SIMULATED explicitly
    (``simulated_checkpoints``, ``--simulated-checkpoints``), never from the
    configuration file alone."""
    cfg = load_paper_config(config_path)
    if cfg.checkpoint.authority != "service" and not simulated_checkpoints:
        raise ConfigurationError(
            f"paper.checkpoint.authority is {cfg.checkpoint.authority}: the deployment runtime requires the external signing service; "
            "pass --simulated-checkpoints to classify this run's evidence as SIMULATED"
        )
    setup_logging(cfg.ops.log_config)
    stop = stop or asyncio.Event()
    _install_signal_handlers(stop)

    async with aiohttp.ClientSession() as session:
        kraken = await _kraken_instruments(cfg, session) if cfg.venue == "kraken" else None
        kraken_pairs = {s: kraken.pairs[s].altname for s in cfg.symbols} if kraken is not None else None
        if cfg.venue == "kraken":
            # K25-09: Kraken rules come from AssetPairs at start or the runtime does not start - no configured fallback.
            try:
                fetched = await fetch_public_rules(session, cfg.venue, cfg.symbols, cfg.rest_base)
            except ValueError as exc:
                raise ConfigurationError(f"Kraken AssetPairs unusable: {exc}") from exc
            absent = [s for s in cfg.symbols if s not in fetched]
            if absent:
                raise ConfigurationError(f"Kraken AssetPairs gave no tradable (online) rules for {absent}")
            rules = {s: fetched[s] for s in cfg.symbols}
        else:
            try:
                fetched = await fetch_public_rules(session, cfg.venue, cfg.symbols, cfg.rest_base)
            except Exception as exc:
                logger.warning("venue_rules_fetch_failed", extra={"error": str(exc)})
                fetched = {}
            rules = resolve_rules(cfg.symbols, fetched, configured_rules(cfg))
        logger.info("exchange_rules", extra={s: {"step": str(r.quantity_step), "tick": str(r.tick_size), "min_notional": str(r.minimum_notional)} for s, r in rules.items()})

        alerts = AlertManager.from_env(session, cfg.ops.alert_webhook_env)
        ledger = Ledger(cfg.ledger_path)
        market = MarketDataService(cfg.symbols, cfg.interval, backfill=rest_bar_backfill(session, cfg.venue, cfg.interval, cfg.rest_base, kraken_pairs=kraken_pairs), history=max(1000, cfg.warmup_bars * 2))
        strategy = get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params)
        runtime = PaperTradingRuntime(cfg, market=market, ledger=ledger, rules=rules, strategy=strategy, clock=RuntimeClock(), alert=alerts)
        await runtime.restore()

        await market.warmup(cfg.warmup_bars)
        recorder = MarketRecorder(cfg.record_path, cfg.venue) if cfg.record_path else None
        emit = market.on_event
        if recorder is not None:
            for symbol in cfg.symbols:
                for bar in market.bars(symbol):
                    recorder.write(BarEvent(bar, market.clock()), tag="warmup")
            emit = recorder.tap(market.on_event)
        adapter = _build_adapter(cfg, session, emit, kraken)
        health = HealthServer(runtime.state, host=cfg.ops.health_host, port=cfg.ops.health_port, max_book_age_seconds=float(cfg.pretrade.max_book_age_seconds))
        await health.start()
        feed_task = asyncio.create_task(run_adapter(session, adapter, stop), name="market-feed")
        bar_task: asyncio.Task[None] | None = None
        if cfg.venue == "kraken":
            # Kraken's WS carries books and trades; closed bars come from REST OHLC.
            from data.feeds.live.kraken import KRAKEN_REST_URL, run_ohlc_poller

            bar_task = asyncio.create_task(
                run_ohlc_poller(session, cfg.symbols, cfg.interval, emit, stop, rest_base=cfg.rest_base or KRAKEN_REST_URL, pairs=kraken_pairs),
                name="kraken-ohlc",
            )
        await alerts("info", "paper runtime started", {"venue": cfg.venue, "symbols": list(cfg.symbols), "equity": str(runtime._equity())})
        exit_code = 0
        try:
            await runtime.run(stop)
        except Exception:
            logger.exception("runtime_crashed")
            await alerts("critical", "paper runtime crashed", {})
            exit_code = 1
        finally:
            stop.set()
            # Shutdown barrier: stop intake first so the queue is finite, then
            # drain it, cancel, settle and verify (runtime.drain_and_shutdown).
            feed_task.cancel()
            if bar_task is not None:
                bar_task.cancel()
            await asyncio.gather(feed_task, *([bar_task] if bar_task else []), return_exceptions=True)
            report = await runtime.drain_and_shutdown(timeout_seconds=5.0)
            if runtime.fenced and runtime.lease_expired:
                # Our own lease ran out (stall): restart to reacquire and reconcile.
                await alerts("critical", "runtime lease expired: restarting to reacquire ownership", {"token": str(runtime.ownership.token)})
                exit_code = 5
            elif runtime.fenced:
                # Another process took ownership: this one wrote and sent nothing after that.
                await alerts("critical", "runtime fenced: ledger ownership passed to another process", {"token": str(runtime.ownership.token)})
                exit_code = 4
            elif not report["verification"]["ok"]:
                await alerts("critical", "shutdown accounting verification failed", {"problems": report["verification"]["problems"]})
                exit_code = exit_code or 3
            await health.stop()
            if recorder is not None:
                recorder.close()
            await alerts("info", "paper runtime stopped", {"equity": str(runtime._last_equity)})
            ledger.close()
    return exit_code


async def run_replay(
    config_path: Path,
    recordings: list[Path],
    *,
    ledger_path: Path,
    rules_override: dict[str, ExchangeRules] | None = None,
) -> dict[str, Any]:
    """Deterministic replay of recorded market events through the identical
    runtime path (event-time clock, same simulator, same risk, same ledger)."""
    cfg = load_paper_config(config_path)
    if cfg.checkpoint.authority == "service":
        # Replay is REPLAY evidence on its own throwaway ledger: it must not be
        # anchored in the production signer's log (AGENTS.md section 8).
        raise ConfigurationError(
            "replay must not use the production signing service: give the replay a configuration with "
            "paper.checkpoint.authority: local_simulated (non-production evidence)"
        )
    cfg = with_ledger(cfg, ledger_path)
    rules = rules_override or configured_rules(cfg)
    missing = set(cfg.symbols) - set(rules)
    if missing:
        raise ConfigurationError(f"replay requires configured instrument rules for {sorted(missing)}")
    events = []
    for path in recordings:
        events.extend(read_recording(path))
    warmup = [e for e, tag in events if tag == "warmup"]
    live = sorted((e for e, tag in events if tag != "warmup"), key=lambda e: e.timestamp)
    if not live:
        raise ValueError("recording contains no live events")

    clock = RuntimeClock(replay=True)
    clock.observe(live[0].timestamp)
    market = MarketDataService(cfg.symbols, cfg.interval, history=max(1000, cfg.warmup_bars * 2), clock=clock.now, queue_size=1_000_000)
    ledger = Ledger(ledger_path, now=clock.now)
    strategy = get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params)
    runtime = PaperTradingRuntime(cfg, market=market, ledger=ledger, rules=rules, strategy=strategy, clock=clock)
    await runtime.restore()
    for bar_event in warmup:
        market.seed_bar(bar_event.bar)

    stop = asyncio.Event()

    async def produce() -> None:
        # The clock is advanced by the consumer (runtime.process_event) only,
        # so "now" always equals the time of the event being processed.
        for event in live:
            await market.on_event(event)
        stop.set()

    producer = asyncio.create_task(produce())
    await runtime.run(stop, drain=True)
    await producer
    shutdown_report = await runtime.drain_and_shutdown(timeout_seconds=30)
    state = runtime.state()
    state["shutdown"] = shutdown_report
    state["replayed_events"] = len(live)
    state["fills"] = [
        {"fill_id": f.fill_id, "symbol": f.symbol, "side": f.side.value, "qty": str(f.quantity), "price": str(f.price), "fee": str(f.fee), "fee_asset": f.fee_asset, "liquidity": f.liquidity, "ts": f.timestamp.isoformat()}
        for f in ledger.load_fills()
    ]
    ledger.close()
    return state

