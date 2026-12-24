from __future__ import annotations

from decimal import Decimal

from core.constants import OrderStatus
from execution.exchange.base import LiveOrderResult
from execution.orders import ExchangeRules
from scripts.venue_conformance import Report, _raw_status, main, min_viable_quantity

D = Decimal


def test_min_viable_quantity_clears_notional_on_step():
    rules = ExchangeRules(D("0.00001"), D("0.00001"), D("5"), D("0.01"))
    qty = min_viable_quantity(rules, D("60000"))
    assert qty * D("60000") >= D("6") and rules.quantity_on_step(qty)


def test_raw_status_extraction_both_venues():
    assert _raw_status(LiveOrderResult(OrderStatus.ACCEPTED, "c", raw={"status": "NEW"})) == "NEW"
    assert _raw_status(LiveOrderResult(OrderStatus.ACCEPTED, "c", raw={"result": {"list": [{"orderStatus": "Untriggered"}]}})) == "Untriggered"


def test_report_fails_without_credentials(monkeypatch, capsys):
    for name in ("BINANCE_TESTNET_API_KEY", "BINANCE_TESTNET_API_SECRET"):
        monkeypatch.delenv(name, raising=False)
    assert main(["--venue", "binance"]) == 1
    assert '"credentials present"' in capsys.readouterr().out


def test_mainnet_requires_notional_cap():
    import pytest

    with pytest.raises(SystemExit):
        main(["--venue", "binance", "--mainnet"])


def test_report_aggregation():
    report = Report("binance", "BTCUSDT", "x")
    report.check("a", True)
    assert report.ok
    report.check("b", False, why="x")
    assert not report.ok and report.to_dict()["checks"][1]["why"] == "x"
