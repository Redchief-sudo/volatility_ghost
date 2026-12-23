from __future__ import annotations

from collections.abc import Sequence


def relative_volume(volumes: Sequence[float], lookback: int = 20) -> float:
    if lookback <= 0:
        raise ValueError("lookback must be positive")
    if len(volumes) < 2:
        return 0.0
    history = [float(value) for value in volumes[-lookback - 1 : -1]]
    if not history:
        return 0.0
    baseline = sum(history) / len(history)
    return float(volumes[-1]) / baseline if baseline > 0 else 0.0
