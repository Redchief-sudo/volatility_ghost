from __future__ import annotations

import math
from collections.abc import Sequence


def realized_volatility(prices: Sequence[float], annualization_periods: int = 1) -> float:
    if annualization_periods <= 0:
        raise ValueError("annualization_periods must be positive")
    if len(prices) < 3:
        return 0.0
    returns = [
        math.log(float(current) / float(previous))
        for previous, current in zip(prices, prices[1:])
        if previous > 0 and current > 0
    ]
    if len(returns) < 2:
        return 0.0
    mean = sum(returns) / len(returns)
    variance = sum((value - mean) ** 2 for value in returns) / (len(returns) - 1)
    return math.sqrt(variance * annualization_periods)
