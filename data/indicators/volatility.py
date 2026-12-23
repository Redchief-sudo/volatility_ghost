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


def average_true_range(highs: Sequence[float], lows: Sequence[float], closes: Sequence[float], period: int = 14) -> float | None:
    """Wilder's ATR over aligned OHLC series; None until ``period + 1`` bars exist."""
    if period <= 0:
        raise ValueError("period must be positive")
    if not len(highs) == len(lows) == len(closes):
        raise ValueError("high/low/close series must be aligned")
    if len(closes) < period + 1:
        return None
    true_ranges = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    atr = sum(true_ranges[:period]) / period
    for tr in true_ranges[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr
