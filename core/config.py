from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

import yaml

from core.constants import RuntimeMode
from core.exceptions import ConfigurationError


def _mapping(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{path} must be a mapping")
    return value


def _positive_float(value: Any, path: str, *, maximum: float | None = None) -> float:
    if isinstance(value, bool):
        raise ConfigurationError(f"{path} must be numeric")
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(f"{path} must be numeric") from exc
    if parsed <= 0:
        raise ConfigurationError(f"{path} must be positive")
    if maximum is not None and parsed > maximum:
        raise ConfigurationError(f"{path} must be <= {maximum}")
    return parsed


def _nonnegative_float(value: Any, path: str) -> float:
    if isinstance(value, bool):
        raise ConfigurationError(f"{path} must be numeric")
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(f"{path} must be numeric") from exc
    if parsed < 0:
        raise ConfigurationError(f"{path} cannot be negative")
    return parsed


@dataclass(frozen=True, slots=True)
class StrategyConfig:
    name: str
    params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RiskConfig:
    risk_fraction: float
    max_position_fraction: float
    max_daily_loss_fraction: float
    max_drawdown_fraction: float


@dataclass(frozen=True, slots=True)
class ExecutionConfig:
    fee_bps: float
    slippage_bps: float
    quantity_step: float
    minimum_quantity: float
    minimum_notional: float


@dataclass(frozen=True, slots=True)
class ExchangeConfig:
    name: str
    api_key_env: str
    api_secret_env: str

    def credentials(self) -> tuple[str, str]:
        api_key = os.getenv(self.api_key_env, "")
        api_secret = os.getenv(self.api_secret_env, "")
        if not api_key or not api_secret:
            raise ConfigurationError(
                f"live mode requires {self.api_key_env} and {self.api_secret_env}"
            )
        return api_key, api_secret


@dataclass(frozen=True, slots=True)
class AppConfig:
    mode: RuntimeMode
    symbol: str
    starting_cash: float
    strategy: StrategyConfig
    risk: RiskConfig
    execution: ExecutionConfig
    exchange: ExchangeConfig | None


def load_config(path: Path) -> AppConfig:
    if not path.is_file():
        raise ConfigurationError(f"configuration file does not exist: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigurationError(f"failed to load configuration: {path}") from exc

    root = _mapping(raw, "config")
    try:
        mode = RuntimeMode(str(root["mode"]).lower())
    except KeyError as exc:
        raise ConfigurationError("config.mode is required") from exc
    except ValueError as exc:
        raise ConfigurationError("config.mode must be paper, live, or backtest") from exc

    symbol = str(root.get("symbol", "")).strip().upper()
    if not symbol:
        raise ConfigurationError("config.symbol is required")

    strategy_raw = _mapping(root.get("strategy"), "config.strategy")
    strategy_name = str(strategy_raw.get("name", "")).strip()
    if not strategy_name:
        raise ConfigurationError("config.strategy.name is required")
    params = strategy_raw.get("params", {})
    params_mapping = _mapping(params, "config.strategy.params")

    risk_raw = _mapping(root.get("risk"), "config.risk")
    execution_raw = _mapping(root.get("execution"), "config.execution")

    exchange: ExchangeConfig | None = None
    if mode is RuntimeMode.LIVE:
        exchange_raw = _mapping(root.get("exchange"), "config.exchange")
        exchange = ExchangeConfig(
            name=str(exchange_raw.get("name", "")).strip().lower(),
            api_key_env=str(exchange_raw.get("api_key_env", "")).strip(),
            api_secret_env=str(exchange_raw.get("api_secret_env", "")).strip(),
        )
        if not all((exchange.name, exchange.api_key_env, exchange.api_secret_env)):
            raise ConfigurationError(
                "live config.exchange requires name, api_key_env, and api_secret_env"
            )
        exchange.credentials()

    return AppConfig(
        mode=mode,
        symbol=symbol,
        starting_cash=_positive_float(root.get("starting_cash"), "config.starting_cash"),
        strategy=StrategyConfig(name=strategy_name, params=dict(params_mapping)),
        risk=RiskConfig(
            risk_fraction=_positive_float(
                risk_raw.get("risk_fraction"), "config.risk.risk_fraction", maximum=1
            ),
            max_position_fraction=_positive_float(
                risk_raw.get("max_position_fraction"),
                "config.risk.max_position_fraction",
                maximum=1,
            ),
            max_daily_loss_fraction=_positive_float(
                risk_raw.get("max_daily_loss_fraction"),
                "config.risk.max_daily_loss_fraction",
                maximum=1,
            ),
            max_drawdown_fraction=_positive_float(
                risk_raw.get("max_drawdown_fraction"),
                "config.risk.max_drawdown_fraction",
                maximum=1,
            ),
        ),
        execution=ExecutionConfig(
            fee_bps=_nonnegative_float(execution_raw.get("fee_bps"), "config.execution.fee_bps"),
            slippage_bps=_nonnegative_float(
                execution_raw.get("slippage_bps"), "config.execution.slippage_bps"
            ),
            quantity_step=_positive_float(
                execution_raw.get("quantity_step"), "config.execution.quantity_step"
            ),
            minimum_quantity=_positive_float(
                execution_raw.get("minimum_quantity"), "config.execution.minimum_quantity"
            ),
            minimum_notional=_positive_float(
                execution_raw.get("minimum_notional"), "config.execution.minimum_notional"
            ),
        ),
        exchange=exchange,
    )
