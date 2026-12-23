from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from statistics import mean, stdev
from typing import Any, Callable


@dataclass(frozen=True)
class WalkForwardFold:
    train_start: int
    train_end: int
    test_start: int
    test_end: int


@dataclass(frozen=True)
class WalkForwardResult:
    folds: list[dict[str, Any]]
    mean_return: float
    sharpe: float | None


def generate_folds(
    n_samples: int,
    train_size: int,
    test_size: int,
    step_size: int | None = None,
) -> list[WalkForwardFold]:
    if train_size <= 0 or test_size <= 0 or n_samples <= 0:
        raise ValueError("sizes and n_samples must be positive")
    step = step_size if step_size is not None else test_size
    if step <= 0:
        raise ValueError("step_size must be positive")

    folds: list[WalkForwardFold] = []
    train_start = 0
    while True:
        train_end = train_start + train_size
        test_start = train_end
        test_end = test_start + test_size
        if test_end > n_samples:
            break
        folds.append(
            WalkForwardFold(
                train_start=train_start,
                train_end=train_end,
                test_start=test_start,
                test_end=test_end,
            )
        )
        train_start += step
    return folds


def evaluate_walk_forward(
    prices: Sequence[float],
    signal_fn: Callable[[Sequence[float]], str],
    train_size: int = 100,
    test_size: int = 20,
    step_size: int | None = None,
) -> WalkForwardResult:
    """Evaluate a signal function on expanding or rolling windows.

    ``signal_fn`` receives training+test prices up to the current bar and
    returns 'buy', 'sell', or 'neutral'. Returns are computed from next-bar
    close-to-close changes when a non-neutral signal is produced.
    """
    folds = generate_folds(len(prices), train_size, test_size, step_size)
    fold_results: list[dict[str, Any]] = []
    returns: list[float] = []

    for fold in folds:
        fold_returns: list[float] = []
        for i in range(fold.test_start, fold.test_end):
            if i + 1 >= len(prices):
                break
            signal = signal_fn(prices[: i + 1])
            if signal == "buy":
                ret = prices[i + 1] / prices[i] - 1
            elif signal == "sell":
                ret = -(prices[i + 1] / prices[i] - 1)
            else:
                ret = 0.0
            fold_returns.append(ret)
            returns.append(ret)
        mean_ret = mean(fold_returns) if fold_returns else 0.0
        fold_results.append(
            {
                "train_start": fold.train_start,
                "test_end": fold.test_end,
                "mean_return": mean_ret,
                "trades": len(fold_returns),
            }
        )

    if not returns:
        return WalkForwardResult(folds=fold_results, mean_return=0.0, sharpe=None)

    mean_return = mean(returns)
    try:
        vol = stdev(returns)
    except Exception:
        vol = 0.0
    sharpe = mean_return / vol if vol > 0 else None
    return WalkForwardResult(
        folds=fold_results, mean_return=mean_return, sharpe=sharpe
    )
