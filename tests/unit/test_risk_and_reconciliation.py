from __future__ import annotations

from decimal import Decimal

import pytest

from core.constants import RuntimeMode
from tests.fixtures.fencing import EvidenceFreeVenueMixin
from execution.exchange.base import ExchangeClient, LiveOrderResult
from execution.reconciliation import PortfolioReconciler
from interfaces.permissions import TradingPermissions
from risk.guardian import RiskGuardian
from risk.kill_switch import KillSwitch
from risk.limits import RiskLimits


def _limits() -> RiskLimits:
    return RiskLimits(
        starting_equity=10_000,
        max_daily_loss_fraction=0.5,
        max_drawdown_fraction=0.5,
    )


def test_risk_guardian_blocks_when_kill_switch_engaged():
    switch = KillSwitch()
    switch.engage("manual halt")
    guardian = RiskGuardian(_limits(), switch)

    allowed, reason = guardian.assess(10_000)

    assert allowed is False
    assert reason == "manual halt"


def test_risk_guardian_engages_kill_switch_on_drawdown_breach():
    limits = RiskLimits(
        starting_equity=10_000,
        max_daily_loss_fraction=0.99,
        max_drawdown_fraction=0.2,
    )
    guardian = RiskGuardian(limits)
    guardian.assess(10_000)  # establishes peak_equity at 10_000

    allowed, reason = guardian.assess(7_500)

    assert allowed is False
    assert reason == "maximum drawdown reached"
    assert guardian.kill_switch.engaged is True


def test_risk_guardian_permits_normal_equity_without_history():
    guardian = RiskGuardian(_limits())

    allowed, reason = guardian.assess(10_050)

    assert allowed is True
    assert reason is None


def test_risk_guardian_blocks_anomalous_equity_move():
    limits = RiskLimits(
        starting_equity=10_000,
        max_daily_loss_fraction=0.99,
        max_drawdown_fraction=0.99,
    )
    guardian = RiskGuardian(limits, anomaly_threshold=3.0)
    history = [10_000, 10_010, 9_995, 10_005, 10_002, 9_998]

    allowed, reason = guardian.assess(9_000, equity_history=history)

    assert allowed is False
    assert reason == "anomalous equity movement detected"
    assert guardian.kill_switch.engaged is True


def test_risk_guardian_ignores_anomaly_check_without_history():
    guardian = RiskGuardian(_limits())

    allowed, reason = guardian.assess(10_050, equity_history=None)

    assert allowed is True
    assert reason is None


def test_trading_permissions_rejects_order_submission_outside_live_mode():
    permissions = TradingPermissions(mode=RuntimeMode.PAPER, allow_order_submission=True)

    with pytest.raises(ValueError, match="only valid in live mode"):
        permissions.validate()


def test_trading_permissions_allows_no_submission_in_paper_mode():
    permissions = TradingPermissions(mode=RuntimeMode.PAPER, allow_order_submission=False)

    permissions.validate()  # must not raise


class _StubExchange(EvidenceFreeVenueMixin, ExchangeClient):
    def __init__(self, balances: dict[str, Decimal]):
        self._balances = balances

    async def place_market_order(self, symbol, side, quantity, client_order_id):
        raise NotImplementedError

    async def place_limit_order(self, symbol, side, quantity, price, client_order_id, time_in_force="GTC"):
        raise NotImplementedError

    async def cancel_order(self, symbol, client_order_id):
        raise NotImplementedError

    async def get_order(self, symbol, client_order_id):
        raise NotImplementedError

    async def place_stop_order(self, *args, **kwargs):
        raise AssertionError("not used by this test double")

    async def get_balance_detail(self):
        return {}

    async def get_exchange_info(self):
        return {}

    async def get_account_balances(self):
        return self._balances


@pytest.mark.asyncio
async def test_portfolio_reconciler_reports_match_within_tolerance():
    exchange = _StubExchange({"BTC": Decimal("1.00000001"), "USDT": Decimal("500")})
    reconciler = PortfolioReconciler(exchange)

    result = await reconciler.reconcile({"BTC": 1.0, "USDT": 500})

    assert result["status"] == "matched"
    assert result["discrepancies"] == []


@pytest.mark.asyncio
async def test_portfolio_reconciler_reports_discrepancy_beyond_tolerance():
    exchange = _StubExchange({"BTC": Decimal("0.5"), "USDT": Decimal("500")})
    reconciler = PortfolioReconciler(exchange)

    result = await reconciler.reconcile({"BTC": 1.0, "USDT": 500})

    assert result["status"] == "discrepancy_found"
    assert len(result["discrepancies"]) == 1
    assert result["discrepancies"][0]["asset"] == "BTC"
    assert Decimal(result["discrepancies"][0]["difference"]) == Decimal("-0.5")
