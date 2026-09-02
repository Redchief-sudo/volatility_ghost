# Volatility Ghost

Volatility Ghost is an early-stage crypto trading engine with explicit paper,
backtest, and disabled-live boundaries.

Implemented:

- validated YAML configuration;
- normalized OHLCV data with timezone and price-relationship checks;
- asynchronous Binance and Bybit public kline clients;
- transparent momentum and volatility-regime decision models;
- risk-based and capital-capped position sizing;
- paper execution with fees, adverse slippage, quantity steps, minimum sizes,
  minimum notionals, and rejected-order outcomes;
- next-bar-open backtesting with intrabar stop handling and forced final
  liquidation;
- authenticated Binance and Bybit Spot order clients with order-status queries.

Live runtime order submission is deliberately disabled. The authenticated
clients are not considered production-ready until private user streams,
persistent order state, startup reconciliation, exchange-rule refresh, and
operational supervision are wired and tested against exchange testnets.

The included AI ensemble is an explainable deterministic feature model. It is
not described as trained machine learning and has no claimed profitability.

## Setup

```bash
python3 -m pip install -r requirements.txt
python3 -m pytest -q
python3 -m scripts.sanity_check
```

## One-shot paper decision

Inputs are required; the command does not generate sample market prices:

```bash
python3 main.py \
  --config config/settings.yaml \
  --prices 100,101,102,103,104,105 \
  --entry 105 \
  --stop-loss 102
```

## Download public OHLCV data

```bash
python3 -m scripts.backfill_data \
  --exchange binance \
  --symbol BTCUSDT \
  --interval 1h \
  --limit 500 \
  --output data/BTCUSDT-1h.csv
```

For Bybit, interval values are numeric minutes such as `60`.

## Backtest

```bash
python3 -m scripts.backtest data/BTCUSDT-1h.csv \
  --config config/backtest.yaml
```

Backtest results remain simulations. Fees and slippage are configuration
assumptions, not claims about future realized execution. Historical results
must not be presented as live performance. The current portfolio implementation
is spot, long-only.
