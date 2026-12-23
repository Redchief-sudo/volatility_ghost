from __future__ import annotations

import math
from collections.abc import Sequence


def pearson_correlation(left: Sequence[float], right: Sequence[float]) -> float:
    if len(left) != len(right):
        raise ValueError("series lengths must match")
    if len(left) < 2:
        return 0.0
    left_values = [float(value) for value in left]
    right_values = [float(value) for value in right]
    left_mean = sum(left_values) / len(left_values)
    right_mean = sum(right_values) / len(right_values)
    covariance = sum(
        (a - left_mean) * (b - right_mean)
        for a, b in zip(left_values, right_values)
    )
    left_variance = sum((value - left_mean) ** 2 for value in left_values)
    right_variance = sum((value - right_mean) ** 2 for value in right_values)
    denominator = math.sqrt(left_variance * right_variance)
    return covariance / denominator if denominator > 0 else 0.0
