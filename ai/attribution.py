from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
from statistics import mean
from typing import Any


@dataclass(frozen=True)
class TradeRecord:
    symbol: str
    side: str
    entry_price: Decimal
    exit_price: Decimal
    size: Decimal
    entry_time: str
    exit_time: str
    strategy: str
    pnl: Decimal
    fee: Decimal


@dataclass(frozen=True)
class AttributionReport:
    total_pnl: Decimal
    total_trades: int
    by_strategy: dict[str, dict[str, Any]]
    by_symbol: dict[str, dict[str, Any]]


def calculate_pnl(trade: TradeRecord) -> Decimal:
    gross = trade.size * (trade.exit_price - trade.entry_price)
    if trade.side == "sell":
        gross = -gross
    return gross - trade.fee


def attribute(
    trades: Sequence[TradeRecord],
) -> AttributionReport:
    """Attribute P&L to strategy and symbol buckets."""
    by_strategy: dict[str, list[TradeRecord]] = {}
    by_symbol: dict[str, list[TradeRecord]] = {}

    for trade in trades:
        by_strategy.setdefault(trade.strategy, []).append(trade)
        by_symbol.setdefault(trade.symbol, []).append(trade)

    def summarize(bucket: list[TradeRecord]) -> dict[str, Any]:
        if not bucket:
            return {
                "trades": 0,
                "gross_pnl": 0.0,
                "fees": 0.0,
                "net_pnl": 0.0,
                "avg_trade": 0.0,
                "win_rate": 0.0,
            }
        gross = sum(
            (t.exit_price - t.entry_price) * t.size * (Decimal("-1") if t.side == "sell" else Decimal("1"))
            for t in bucket
        )
        fees = sum(t.fee for t in bucket)
        net = gross - fees
        wins = sum(1 for t in bucket if calculate_pnl(t) > 0)
        return {
            "trades": len(bucket),
            "gross_pnl": float(gross),
            "fees": float(fees),
            "net_pnl": float(net),
            "avg_trade": float(net / len(bucket)),
            "win_rate": wins / len(bucket),
        }

    total_pnl = sum(calculate_pnl(t) for t in trades)
    return AttributionReport(
        total_pnl=total_pnl,
        total_trades=len(trades),
        by_strategy={name: summarize(items) for name, items in by_strategy.items()},
        by_symbol={symbol: summarize(items) for symbol, items in by_symbol.items()},
    )


def categorize_alpha_source(trade: TradeRecord) -> str:
    """Roughly classify a trade's source of returns.

    This is a heuristic. Real attribution requires regression on factor
    exposures and benchmark returns.
    """
    if trade.strategy in {"momentum_continuation", "breakout_ignition", "trend_following"}:
        return "momentum_premia"
    if trade.strategy in {"volatility_fade", "mean_reversion"}:
        return "mean_reversion_premia"
    if trade.strategy == "ai_ensemble":
        return "model_ensemble"
    return "unclassified"
