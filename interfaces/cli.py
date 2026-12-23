from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from core.app import TradingApp
from core.config import AppConfig, load_config
from core.constants import RuntimeMode
from core.exceptions import ConfigurationError
from core.registry import ComponentRegistry
from execution.executor import PaperExecutionEngine
from execution.orders import ExchangeRules
from interfaces.permissions import TradingPermissions
from risk.guardian import RiskGuardian
from risk.limits import RiskLimits

logger = logging.getLogger("volatility_ghost.cli")


def build_app(config: AppConfig, *, allow_order_submission: bool = False) -> TradingApp:
    TradingPermissions(
        mode=config.mode, allow_order_submission=allow_order_submission
    ).validate()
    registry = ComponentRegistry(
        {
            "strategy": {
                "name": config.strategy.name,
                "params": config.strategy.params,
            },
            "risk": {
                "risk_fraction": config.risk.risk_fraction,
                "max_position_fraction": config.risk.max_position_fraction,
            },
        }
    )
    executor = PaperExecutionEngine(
        starting_cash=config.starting_cash,
        fee_bps=config.execution.fee_bps,
        slippage_bps=config.execution.slippage_bps,
        max_position_fraction=config.risk.max_position_fraction,
        rules=ExchangeRules.from_values(
            config.execution.quantity_step,
            config.execution.minimum_quantity,
            config.execution.minimum_notional,
        ),
    )
    return TradingApp(
        strategy=registry.build_strategy(),
        risk_manager=registry.build_risk_manager(),
        executor=executor,
        risk_guardian=RiskGuardian(
            RiskLimits(
                starting_equity=config.starting_cash,
                max_daily_loss_fraction=config.risk.max_daily_loss_fraction,
                max_drawdown_fraction=config.risk.max_drawdown_fraction,
            )
        ),
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Volatility Ghost trading engine")
    parser.add_argument(
        "--config",
        type=Path,
        default=Path("config/settings.yaml"),
        help="Validated application YAML",
    )
    parser.add_argument(
        "--prices",
        required=True,
        help="Comma-separated completed close prices for a one-shot paper decision",
    )
    parser.add_argument("--entry", type=float, required=True)
    parser.add_argument("--stop-loss", type=float, required=True)
    parser.add_argument("--mark-price", type=float)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = parse_args(argv)
    try:
        config = load_config(args.config)
        if config.mode is not RuntimeMode.PAPER:
            logger.error(
                json.dumps(
                    {
                        "event": "startup_rejected",
                        "reason": (
                            f"one-shot decision entrypoint requires paper mode, "
                            f"received {config.mode.value}"
                        ),
                    }
                )
            )
            return 2
        prices = [float(value.strip()) for value in args.prices.split(",") if value.strip()]
        if not prices:
            raise ValueError("--prices must contain at least one numeric value")

        app = build_app(config)
        decision = app.run_once(
            balance=app.executor.equity(args.mark_price or args.entry),
            prices=prices,
            entry=args.entry,
            stop_loss=args.stop_loss,
            symbol=config.symbol,
            risk_fraction=config.risk.risk_fraction,
            mark_price=args.mark_price,
        )
    except (ConfigurationError, OSError, TypeError, ValueError) as exc:
        logger.error(json.dumps({"event": "decision_failed", "error": str(exc)}))
        return 1

    logger.info(json.dumps({"event": "decision_complete", **decision}, default=str))
    return 0
