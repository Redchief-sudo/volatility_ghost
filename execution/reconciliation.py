from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any

from execution.exchange.base import ExchangeClient

logger = logging.getLogger(__name__)


def _decimal(value: Any) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


class PortfolioReconciler:
    """Diffs locally tracked asset totals against venue-reported totals.

    ``expected_position`` maps asset (e.g. "BTC", "USDT") to the locally
    tracked total balance (free + locked). ``tolerance`` absorbs precision
    noise only.
    """

    def __init__(self, exchange: ExchangeClient, tolerance: Decimal = Decimal("1e-8")):
        self.exchange = exchange
        self.tolerance = tolerance

    async def reconcile(self, expected_position: dict[str, Any]) -> dict[str, Any]:
        try:
            actual = await self.exchange.get_account_balances()
        except ConnectionError as exc:
            logger.error("portfolio_reconciliation_unavailable", extra={"error": str(exc)})
            return {"status": "unavailable", "expected": expected_position, "actual": None, "discrepancies": []}
        discrepancies: list[dict[str, Any]] = []
        for asset in sorted(set(expected_position) | set(actual)):
            expected_amount = _decimal(expected_position.get(asset, 0))
            actual_amount = actual.get(asset, Decimal("0"))
            if abs(expected_amount - actual_amount) > self.tolerance:
                discrepancies.append(
                    {
                        "asset": asset,
                        "expected": str(expected_amount),
                        "actual": str(actual_amount),
                        "difference": str(actual_amount - expected_amount),
                    }
                )
        if discrepancies:
            logger.warning("portfolio_reconciliation_discrepancy", extra={"discrepancies": discrepancies})
        return {
            "status": "matched" if not discrepancies else "discrepancy_found",
            "expected": {k: str(_decimal(v)) for k, v in expected_position.items()},
            "actual": {asset: str(amount) for asset, amount in actual.items()},
            "discrepancies": discrepancies,
        }
