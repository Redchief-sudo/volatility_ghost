# Rev.2 change log

Verification: `python3 -m pytest -q` → **102 passed** (Rev.1 shipped 26, 2 of which
failed on a clean install).

## 1. Audited defects fixed (each has a regression test in `tests/unit/test_rev2_defect_regressions.py`)
| # | Defect | Fix |
|---|---|---|
| 1 | Paper engine shared one position across all symbols | Per-symbol positions and marks (`execution/executor.py`) |
| 2 | Binance -1006/-1007/5xx/timeouts treated as REJECTED | Mapped to UNKNOWN and resolved by an order query; the reconciler applies a grace period for "not found" |
| 3 | Binance avg price/fee always None (wrong field names) | `cummulativeQuoteQty / executedQty`; fees from `fills` / `myTrades` |
| 4 | Partial fill then cancel reported as REJECTED | New statuses: PARTIALLY_FILLED, CANCELED, EXPIRED; filled quantity preserved |
| 5 | "Daily" loss never reset | UTC-day baseline that resets at midnight |
| 6 | Kill switch and peak equity lost on restart | Persisted in the ledger and latched |
| 7 | Tick DB crashed on read; prices stored as REAL | `row_factory`, TEXT decimals, WAL, batch insert, trade-ID dedupe |
| 8 | Every historical bar flagged stale | Staleness measured against `as_of` on the newest bar only |
| 9 | `logging.yaml` never loaded; extras dropped; invalid JSON | `JsonFormatter` with extras, loaded via dictConfig |
| 10 | Stop above entry accepted; naked sells planned | Directional stop validation; sells only close longs |
| 11 | Volatility-fade strength always 1.0 | Graded from 0 at the threshold up to 1 at 3× the threshold |
| 12 | AI ensemble never received volumes | Volumes passed end to end; the volume-spike regime now gates signals |
| 13 | VWAP slices did not sum to the requested quantity | Interpolated profile; the final slice absorbs the residue |
| 14 | Bybit balances included locked funds; no history fallback | Total vs free split; falls back to `/order/history` |
| 15 | `pytest-asyncio` missing | `requirements-dev.txt` and `pytest.ini` |
| 16 | *(new)* Order-book asks sorted descending, so best ask returned the worst ask | Asks ascending; zero-size levels dropped |

## 2–7. New subsystems
- `execution/order_state.py`: order state machine (illegal transitions refused) and restart-safe client order IDs.
- `persistence/ledger.py`: append-only SQLite ledger with atomic fill-plus-state writes and idempotent fill IDs.
- `portfolio/accounting.py`: exact spot accounting for base-, quote- and third-asset fees.
- `execution/order_manager.py`: write-ahead submission, UNKNOWN handling, and delta-fill synthesis for polling venues.
- `data/feeds/live/*`: Binance and Bybit adapters, local book, service, recorder and codec.
- `execution/simulator.py`: L2 fill simulator.
- `execution/venue_rules.py`: public rules fetch for step, tick and notional.
- `risk/pretrade.py`: pre-trade gate.
- `runtime/paper.py`, `runtime/bootstrap.py`: continuous runtime, live and replay entrypoints.
- `ops/health.py`, `ops/alerts.py`, `deploy/`, `Dockerfile`, `docker-compose.yml`: operations and supervision.
- `scripts/run_paper.py`, `scripts/replay.py`, `scripts/soak_report.py`: entrypoints.

## Bugs found and fixed while building Rev.2
- **Look-ahead in the market data service.** State was applied on enqueue, so a fast producer, such as replay, exposed future bars and books to the strategy. State is now applied on consume.
- **Non-causal book coalescing.** It collapsed a queued book to the latest one even across trades and bars. Only consecutive books are merged now.
- **Replay clock advanced by the producer.** "Now" jumped to the end of the data. The clock now advances only on processed events.
- **Simulator fill IDs restarted at 1 after a restart.** The ledger dedupe then silently dropped new fills, and the reconciler caught the divergence. IDs now carry a session nonce, and `on_fill` checks the ledger before mutating the order.

## Removed
- `execution/rule_refresh.py`: superseded by `execution/venue_rules.py`, which also parses tick size.
