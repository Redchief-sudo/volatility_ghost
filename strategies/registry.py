from __future__ import annotations

from typing import Any, Callable, Dict

from strategies.ai_ensemble import AIEnsembleStrategy
from strategies.breakout_ignition import BreakoutIgnitionStrategy
from strategies.momentum_continuation import MomentumContinuationStrategy
from strategies.volatility_fade import VolatilityFadeStrategy


_STRATEGY_FACTORIES: Dict[str, Callable[..., Any]] = {
    AIEnsembleStrategy.name: AIEnsembleStrategy,
    BreakoutIgnitionStrategy.name: BreakoutIgnitionStrategy,
    MomentumContinuationStrategy.name: MomentumContinuationStrategy,
    VolatilityFadeStrategy.name: VolatilityFadeStrategy,
}


def get_strategy(name: str, **kwargs: Any) -> Any:
    factory = _STRATEGY_FACTORIES.get(name)
    if factory is None:
        raise ValueError(f"Unknown strategy: {name}")
    return factory(**kwargs)


def available_strategies() -> list[str]:
    return sorted(_STRATEGY_FACTORIES.keys())
