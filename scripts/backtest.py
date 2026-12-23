from __future__ import annotations

import argparse
import csv
import json
import logging
from pathlib import Path

from backtesting.engine import BacktestEngine
from core.config import load_config
from core.constants import RuntimeMode
from core.exceptions import VolatilityGhostError
from core.models import MarketSnapshot
from core.registry import ComponentRegistry
from data.feeds.normalization import normalize_bar
from execution.orders import ExchangeRules

logger = logging.getLogger("volatility_ghost.backtest")


def load_bars(path: Path, symbol: str) -> list[MarketSnapshot]:
    bars: list[MarketSnapshot] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"timestamp", "open", "high", "low", "close"}
        missing = required.difference(reader.fieldnames or ())
        if missing:
            raise ValueError(f"CSV is missing required columns: {', '.join(sorted(missing))}")

        for row_number, row in enumerate(reader, start=2):
            try:
                bars.append(
                    normalize_bar(
                        row,
                        symbol=row.get("symbol") or symbol,
                        source=str(path),
                    )
                )
            except (TypeError, ValueError, VolatilityGhostError) as exc:
                raise ValueError(f"invalid market data at CSV row {row_number}: {exc}") from exc
    return bars


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backtest a strategy against OHLCV CSV data")
    parser.add_argument("data", type=Path, help="CSV with timestamp, open, high, low, close, and optional volume")
    parser.add_argument("--config", type=Path, default=Path("config/backtest.yaml"))
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--starting-cash", type=float, default=10_000.0)
    parser.add_argument("--risk-fraction", type=float, default=None)
    parser.add_argument("--stop-loss-fraction", type=float, default=0.02)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = parse_args(argv)

    try:
        app_config = load_config(args.config)
        if app_config.mode is not RuntimeMode.BACKTEST:
            raise ValueError(
                f"backtest entrypoint requires backtest mode, received {app_config.mode.value}"
            )
        config: dict[str, Any] = {
            "strategy": {
                "name": app_config.strategy.name,
                "params": app_config.strategy.params,
            },
            "risk": {
                "risk_fraction": app_config.risk.risk_fraction,
                "max_position_fraction": app_config.risk.max_position_fraction,
            },
        }
        registry = ComponentRegistry(config)
        risk_fraction = (
            args.risk_fraction
            if args.risk_fraction is not None
            else app_config.risk.risk_fraction
        )
        engine = BacktestEngine(
            strategy=registry.build_strategy(),
            risk_manager=registry.build_risk_manager(),
            starting_cash=args.starting_cash,
            risk_fraction=risk_fraction,
            stop_loss_fraction=args.stop_loss_fraction,
            fee_bps=app_config.execution.fee_bps,
            slippage_bps=app_config.execution.slippage_bps,
            max_position_fraction=app_config.risk.max_position_fraction,
            rules=ExchangeRules.from_values(
                app_config.execution.quantity_step,
                app_config.execution.minimum_quantity,
                app_config.execution.minimum_notional,
            ),
        )
        result = engine.run(load_bars(args.data, args.symbol))
    except (OSError, TypeError, ValueError, VolatilityGhostError) as exc:
        logger.error(json.dumps({"event": "backtest_failed", "error": str(exc)}))
        return 1

    logger.info(json.dumps({"event": "backtest_complete", **result}, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
