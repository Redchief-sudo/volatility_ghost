from __future__ import annotations

from collections.abc import Sequence


def robust_z_score(value: float, history: Sequence[float]) -> float:
    if len(history) < 5:
        return 0.0
    ordered = sorted(float(item) for item in history)
    middle = len(ordered) // 2
    median = (
        ordered[middle]
        if len(ordered) % 2
        else (ordered[middle - 1] + ordered[middle]) / 2
    )
    deviations = sorted(abs(item - median) for item in ordered)
    deviation = (
        deviations[middle]
        if len(deviations) % 2
        else (deviations[middle - 1] + deviations[middle]) / 2
    )
    return 0.6745 * (float(value) - median) / deviation if deviation > 0 else 0.0


def is_anomalous(value: float, history: Sequence[float], threshold: float = 6.0) -> bool:
    if threshold <= 0:
        raise ValueError("threshold must be positive")
    return abs(robust_z_score(value, history)) >= threshold
