from __future__ import annotations

from typing import Any

from strategies.registry import get_strategy


class ComponentRegistry:
    """Registry for strategy and risk components."""

    def __init__(self, config: dict[str, Any]):
        self.config = config

    def build_strategy(self) -> Any:
        strategy_cfg = self.config.get("strategy", {})
        name = strategy_cfg.get("name", "breakout_ignition")
        params = strategy_cfg.get("params", {})
        return get_strategy(name, **params)

    def build_risk_manager(self) -> Any:
        from risk.sizing import RiskManager

        risk_cfg = self.config.get("risk", {})
        return RiskManager(
            risk_fraction=risk_cfg.get("risk_fraction", 0.01),
            max_position_fraction=risk_cfg.get("max_position_fraction", 1.0),
        )
