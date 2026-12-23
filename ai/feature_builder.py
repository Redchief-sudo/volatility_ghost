from __future__ import annotations

from collections.abc import Sequence
from statistics import mean, stdev
from typing import Any

from data.indicators.volatility import realized_volatility
from data.indicators.volume import relative_volume


MAX_FEATURE_VALUE = 1e6


def build_features(
    prices: Sequence[float],
    volumes: Sequence[float] | None = None,
    *,
    include_orderbook: bool = False,
    orderbook_features: dict[str, float] | None = None,
) -> dict[str, float]:
    """Engineer normalized features from price, volume, and optional order book data."""

    normalized = _sanitize(prices)
    if len(normalized) < 30 or any(price <= 0 for price in normalized):
        return {}

    returns = _returns(normalized)
    features: dict[str, float] = {
        "short_return": _return(normalized[-5:]),
        "medium_return": _return(normalized[-10:]),
        "long_return": _return(normalized[-20:]),
        "trend_spread": _trend_spread(normalized[-10:], normalized[-20:]),
        "return_volatility": realized_volatility(normalized[-30:]),
        "price_momentum": _momentum_score(normalized[-20:]),
        "rsi": _rsi(normalized[-14:]),
    }

    if volumes is not None and len(volumes) == len(prices):
        norm_volumes = _sanitize(volumes)
        features["relative_volume"] = relative_volume(norm_volumes, lookback=20)
        features["volume_trend"] = _volume_trend(norm_volumes[-10:])

    if include_orderbook and orderbook_features:
        features.update(orderbook_features)

    return _clip(features)


def _sanitize(values: Sequence[float]) -> list[float]:
    return [float(value) for value in values]


def _returns(prices: Sequence[float]) -> list[float]:
    return [
        (prices[i] / prices[i - 1]) - 1
        for i in range(1, len(prices))
        if prices[i - 1] > 0
    ]


def _return(window: Sequence[float]) -> float:
    if len(window) < 2 or window[0] <= 0:
        return 0.0
    return float(window[-1] / window[0] - 1)


def _trend_spread(short: Sequence[float], long: Sequence[float]) -> float:
    if len(short) < 2 or len(long) < 2:
        return 0.0
    short_mean = mean(short)
    long_mean = mean(long)
    return float(short_mean / long_mean - 1) if long_mean != 0 else 0.0


def _momentum_score(prices: Sequence[float]) -> float:
    if len(prices) < 2 or prices[0] <= 0:
        return 0.0
    total_return = prices[-1] / prices[0] - 1
    window_returns = _returns(prices)
    if not window_returns:
        return 0.0
    avg_return = mean(window_returns)
    return float(total_return * avg_return * 100)


def _rsi(prices: Sequence[float]) -> float:
    if len(prices) < 2:
        return 50.0
    gains = []
    losses = []
    for i in range(1, len(prices)):
        change = prices[i] - prices[i - 1]
        if change > 0:
            gains.append(change)
        else:
            losses.append(-change)
    avg_gain = mean(gains) if gains else 0.0
    avg_loss = mean(losses) if losses else 0.0
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def _volume_trend(volumes: Sequence[float]) -> float:
    if len(volumes) < 2 or volumes[0] <= 0:
        return 0.0
    return float(volumes[-1] / volumes[0] - 1)


def _clip(features: dict[str, float]) -> dict[str, float]:
    clipped: dict[str, float] = {}
    for key, value in features.items():
        if value is None:
            continue
        clipped[key] = max(-MAX_FEATURE_VALUE, min(MAX_FEATURE_VALUE, float(value)))
    return clipped


def feature_vector(features: dict[str, float], columns: Sequence[str]) -> list[float]:
    return [float(features.get(column, 0.0)) for column in columns]
