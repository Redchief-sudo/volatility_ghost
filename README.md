# Volatility Ghost — Rev.2.4

Crypto spot trading engine with a **continuous paper-trading runtime**: live
Binance or Bybit market data, an order-book fill simulator, a durable ledger,
pre-trade and portfolio risk controls, and operational supervision.
Live order submission remains disabled (see "Not in Rev.2").

## Architecture

```
 venue WS (trade, L2 diff/snapshot, kline) ─┐          REST: rules, depth snapshot, klines
                                            ▼
                         data/feeds/live/adapters.py   Binance sync procedure / Bybit snapshot+delta,
                                            │          gap -> resync, 23h proactive reconnect
                         data/feeds/live/recorder.py   (optional) every event -> JSONL for replay
                                            ▼
                         data/feeds/live/service.py    queue; state applied on CONSUME (no look-ahead);
                                            │          bar-gap REST backfill; staleness
                                            ▼
                         runtime/paper.py  ── book/trade ─► execution/simulator.py (fills)
                            │   │                                   │
                            │   └─ protective stop / TP / trailing  ▼
                            │                          execution/order_manager.py (write-ahead, idempotent)
                            ├─ closed bar ─► strategy ─► ATR stop sizing ─► risk/pretrade.py ─► order
                            └─ timer ─► equity, daily-loss/drawdown, anomaly ─► kill switch ─► flatten
                                                                    │
                         persistence/ledger.py (SQLite WAL, FULL sync): orders, events, fills,
                         deposits, protections, kill switch, risk state, equity snapshots
                         portfolio/accounting.py: balances & positions rebuilt from fills
                         ops/health.py: /health /metrics /state     ops/alerts.py: webhook alerts
```

The simulator implements the same `ExchangeClient` interface as the live
Binance and Bybit clients, so the runtime code path is the same one a live
venue would use.

### Fill model (`execution/simulator.py`)
- **Latency:** an order executes against the first book at or after `submit + latency_ms`.
- **Taking liquidity:** walks the L2 book level by level, one taker fill per level. Depth consumed is not reused until the venue publishes a newer book.
- **Resting orders:** join the back of the queue at the displayed size. Prints at our price work through the queue before filling us (maker). Prints through our price, or the book crossing it, fill the remainder.
- **Time-in-force:** IOC remainder expires. FOK is all-or-none. A market order expires whatever visible depth cannot fill.
- **Venue rules:** lot step, tick, min qty, min notional. Free and locked balances are tracked, and insufficient funds are rejected.
- **Fees:** charged on the received asset (Binance/Bybit spot default) or in quote, maker and taker separately.

### Risk layers
1. **Sizing:** risk `risk_fraction` of equity between entry and an ATR-based stop. Capped by `max_position_fraction`, `max_order_notional` and free balance.
2. **Pre-trade gate:** kill switch, book sync and staleness, spread, lot/tick, price band versus mid, min notional, long-only sell check, open-order count, order rate, gross exposure, free balance. Exits bypass the exposure caps but not the market-data checks.
3. **Position protection:** stop, take-profit and optional trailing stop, checked on every book and trade update. Each stop is also mirrored as a **venue-held stop order** (survives process death); the engine escalates if the market gaps through it. Stored in the ledger, so they survive restarts. Exits are marketable-limit IOC orders; after three misses the exit escalates to a market order.
4. **Portfolio limits:** daily loss (UTC-day baseline), drawdown from peak, and robust-z anomaly detection on equity returns. Any breach latches a persistent kill switch and flattens if `flatten_on_kill` is set.
5. **Reconciliation:** ledger-rebuilt balances must exactly equal venue balances. Any divergence halts trading.
6. **Tamper evidence:** every ledger write is hash-chained in the same transaction (`VG_LEDGER_HMAC_KEY` for keyed HMAC). `soak_report --expect-head` checks against the logged `ledger_chain_head` anchors.

## Setup

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
python3 -m pytest -q          # 167 tests incl. SIGKILL crash consistency, fault injection, tamper detection, venue stops, live path vs fake Binance
```

## Run paper trading

```bash
export VG_ALERT_WEBHOOK=https://hooks.slack.com/services/...   # optional
./scripts/start_paper.sh                                         # or: python3 -m scripts.run_paper
curl -s localhost:8787/health ; curl -s localhost:8787/state | jq .
```

All settings live in `config/settings.yaml` under `paper:`. Startup does the following, in order:
1. Fetch venue trading rules.
2. Verify the ledger against its external checkpoints, take ownership (waiting out a crashed owner's lease), reconnect to the paper venue, book venue executions the ledger missed, and reconcile every open order and in-flight request.
3. Warm up bars over REST.
4. Connect the WebSocket and synchronize the book.
5. Start trading.

SIGINT or SIGTERM cancels working orders, snapshots equity, reconciles and exits cleanly.

**Resetting the kill switch** is deliberate and manual, with the runtime stopped. The tool
refuses unless ledger and venue reconcile exactly, and records who reset it and why:
`python3 -m scripts.reset_kill_switch --config config/settings.yaml --operator <name> --reason "<why>"`.
See `docs/RUNBOOK_RECOVERY.md` for every recovery procedure.

### Supervision
- systemd: `deploy/systemd/volatility-ghost-paper.service` (restart on failure, hardened, 30s graceful stop)
- Docker: `docker compose up -d --build` (healthcheck on `/health`; `state/` volume holds the ledger and recordings)

## Replay and soak

```bash
# Deterministic replay of recorded live data through the identical runtime path
python3 -m scripts.replay state/recordings/binance-20261123.jsonl --ledger /tmp/replay.db --output /tmp/state.json

# Audit a ledger (exit 1 on any invariant violation); cross-check the live runtime
python3 -m scripts.soak_report state/paper_ledger.db --state-url http://127.0.0.1:8787/state
```

**Soak acceptance (recommended before any capital):**
1. Run paper mode for at least 72 hours on both venues.
2. Run `soak_report` hourly; it must stay `"ok": true` with no equity gaps.
3. Force a restart mid-position (`kill -9`) at least once. Confirm the position and its stop restore and that the next report is clean.
4. Replay the recordings and confirm the replay is deterministic.

## Exchange conformance (testnet)

```bash
export BINANCE_TESTNET_API_KEY=... BINANCE_TESTNET_API_SECRET=...
python3 -m scripts.venue_conformance --venue binance --symbol BTCUSDT --report binance.json
export BYBIT_TESTNET_API_KEY=... BYBIT_TESTNET_API_SECRET=...
python3 -m scripts.venue_conformance --venue bybit --symbol BTCUSDT --report bybit.json
```
Exit code 1 on any failed check. The reports record raw venue status strings for review.

## Research tools (unchanged interfaces)

```bash
python3 -m scripts.backfill_data --exchange binance --symbol BTCUSDT --interval 1h --limit 500 --output data/BTCUSDT-1h.csv
python3 -m scripts.backtest data/BTCUSDT-1h.csv --config config/backtest.yaml
python3 main.py --prices 100,101,102 --entry 102 --stop-loss 100        # one-shot decision
```

## Not in Rev.2 (by design)
- **Live order submission.** `scripts/start_live.sh` still refuses to start. The live clients are hardened (they handle uncertain outcomes as UNKNOWN, sync time, back off on rate limits, parse fills and fees correctly). They still need private user-data streams and a testnet certification run before they're used.
- **Strategy edge.** The bundled strategies are transparent rule sets with no demonstrated profitability. Paper results measure the *system*, not alpha. Validate any strategy out-of-sample before trusting its P&L.
- **Simulator limits.** The fill model uses visible depth only: no hidden or iceberg liquidity, and no market impact on later books. Fees charged in a third asset (e.g. BNB) are not modeled.
