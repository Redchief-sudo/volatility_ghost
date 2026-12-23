# Phase 0 Summary — Safety/Consistency Cleanup

## Goal
Remove misleading dead code and stubbed safety controls before building further phases on top of them.

## Changes

1. **`risk/guardian.py`** — `RiskGuardian.assess()` now accepts an optional `equity_history` argument and runs `risk/anomaly.py::is_anomalous` against it, engaging the kill switch on an anomalous equity move. Previously `risk/anomaly.py` and `risk/correlation.py` were defined but never referenced anywhere in the codebase.
2. **`core/app.py`, `interfaces/api.py`** — thread `equity_history` through `TradingApp.run_once()` to the risk guardian call, backward-compatible (defaults to `None`, which skips the anomaly check, preserving existing one-shot CLI behavior).
3. **`interfaces/cli.py`** — `build_app()` now calls `TradingPermissions(...).validate()` before constructing the app. Previously `interfaces/permissions.py::TradingPermissions` was defined but never instantiated or called anywhere.
4. **`execution/exchange/base.py`** — added `get_account_balances()` to the `ExchangeClient` interface.
5. **`execution/exchange/binance.py`, `bybit.py`** — implemented `get_account_balances()` against each exchange's authenticated account/wallet-balance endpoint.
6. **`execution/reconciliation.py`** — `PortfolioReconciler.reconcile()` now actually fetches exchange balances and diffs them against expected local state (asset-by-asset, with a small tolerance for rounding noise). Previously this was a stub that always returned `{"status": "not_implemented", "actual": None}` regardless of input.
7. **`tests/unit/test_risk_and_reconciliation.py`** (new) — coverage for all of the above: kill-switch blocking, drawdown-triggered kill-switch engagement, anomaly-triggered blocking, permission validation in/out of live mode, and reconciler match/discrepancy cases.

## Explicitly not changed
`risk/correlation.py` remains unwired. There is no multi-symbol portfolio path in the live decision flow yet to consume it — `strategies/portfolio.py::MultiStrategyPortfolio` is the natural future home but is itself still a documented scaffold, disconnected from `TradingApp`/`Orchestrator`. Wiring it now would be synthetic; it's deferred to whichever future phase adds real multi-symbol portfolio risk.

## Verification
```
python3 -m pytest -q
```
Result: **26 passed** (17 pre-existing + 9 new). No existing test was modified to make it pass — all pre-existing tests pass unmodified.

## Remaining risk / next phase
The execution/exchange layer (`binance.py`, `bybit.py`, `position.py`, `algorithms.py`, `slippage.py`, `rule_refresh.py`) and the data layer (`tick_database.py`, `cache.py`, `feeds/rest.py`, `feeds/websocket.py`) still have zero test coverage. That is the subject of Phase 1.
