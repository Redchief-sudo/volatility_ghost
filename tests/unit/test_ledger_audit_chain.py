"""Tamper evidence: every edit made outside the Ledger API must be detected."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from core.constants import OrderSide, OrderType
from execution.order_state import Fill, ManagedOrder
from persistence.ledger import Ledger, LedgerIntegrityError
from risk.kill_switch import KillSwitch

D = Decimal
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _populate(path, **kw) -> tuple[int, str]:
    ledger = Ledger(path, **kw)
    ledger.seed_deposit_once("USDT", D("10000"))
    for i in range(3):
        order = ManagedOrder(f"c{i}", "BTCUSDT", OrderSide.BUY, OrderType.MARKET, D("1"), "open_long")
        ledger.upsert_order(order)
        fill = Fill(f"f{i}", f"c{i}", "BTCUSDT", OrderSide.BUY, D("1"), D("100"), D("0.001"), "BTC", "taker", T0)
        order.apply_fill(fill)
        ledger.record_fill(order, fill)
    ledger.save_protection("BTCUSDT", D("95"), D("110"))
    KillSwitch(store=ledger).engage("test")
    ledger.record_equity(T0, D("10000"), {})
    head = ledger.chain_head()
    assert ledger.verify_chain()["ok"]
    ledger.close()
    return head


def _sql(path, statement, params=()):
    conn = sqlite3.connect(path)
    conn.execute(statement, params)
    conn.commit()
    conn.close()


def _problems(path, **kw):
    ledger = Ledger(path, **kw)
    report = ledger.verify_chain()
    ledger.close()
    return report["problems"]


def test_clean_ledger_verifies(tmp_path):
    head = _populate(tmp_path / "l.db")
    ledger = Ledger(tmp_path / "l.db")
    report = ledger.verify_chain(expect_head=head)
    assert report["ok"] and report["entries"] > 10 and report["mode"] == "sha256"


@pytest.mark.parametrize(
    "statement,needle",
    [
        ("UPDATE fills SET price='90' WHERE fill_id='f1'", "fills[f1] content differs"),
        ("DELETE FROM fills WHERE fill_id='f2'", "fills[f2] was deleted"),
        ("INSERT INTO fills(fill_id, client_order_id, symbol, side, quantity, price, fee, fee_asset, liquidity, ts) VALUES('fx','c0','BTCUSDT','buy','5','1','0','BTC','taker','2026-01-01')", "fills[fx] has 0 chain entries"),
        ("UPDATE deposits SET amount='1000000'", "deposits[1] content differs"),
        ("UPDATE orders SET filled_quantity='0' WHERE client_order_id='c0'", "orders[c0] current content differs"),
        ("UPDATE kill_switch SET engaged=0, reason=NULL", "kill_switch[1] current content differs"),
        ("UPDATE protections SET stop_loss='1'", "protections[BTCUSDT] current content differs"),
        ("UPDATE equity_snapshots SET equity='99999'", "equity_snapshots[1] content differs"),
        ("UPDATE audit_chain SET digest='00' WHERE seq=3", "hash does not recompute"),
        ("DELETE FROM audit_chain WHERE seq=4", "chain gap"),
    ],
)
def test_out_of_band_edits_are_detected(tmp_path, statement, needle):
    path = tmp_path / "l.db"
    _populate(path)
    _sql(path, statement)
    problems = _problems(path)
    assert any(needle in p for p in problems), problems


def test_recomputed_chain_is_caught_by_hmac_key(tmp_path):
    """Without the key an attacker cannot rebuild a valid chain after editing."""
    path = tmp_path / "l.db"
    _populate(path, hmac_key="secret-held-outside-db")
    _sql(path, "UPDATE fills SET price='90' WHERE fill_id='f1'")
    import hashlib
    import json

    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM fills WHERE fill_id='f1'").fetchone()
    forged = hashlib.sha256(json.dumps({k: row[k] for k in row.keys()}, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    conn.execute("UPDATE audit_chain SET digest=? WHERE kind='fills' AND ref='f1'", (forged,))
    conn.commit()
    conn.close()
    problems = _problems(path, hmac_key="secret-held-outside-db")
    assert any("hash does not recompute" in p for p in problems)


def test_truncation_detected_only_with_external_anchor(tmp_path):
    path = tmp_path / "l.db"
    head = _populate(path)
    max_seq = head[0]
    _sql(path, "DELETE FROM equity_snapshots")
    _sql(path, "DELETE FROM audit_chain WHERE seq=?", (max_seq,))  # drop the tail cleanly
    ledger = Ledger(path)
    assert ledger.verify_chain()["ok"]  # internally consistent prefix...
    report = ledger.verify_chain(expect_head=head)
    assert not report["ok"] and "externally anchored head" in report["problems"][0]  # ...but not the anchored one


def test_chain_mode_mismatch_refuses_to_open(tmp_path):
    path = tmp_path / "l.db"
    _populate(path, hmac_key="k")
    with pytest.raises(LedgerIntegrityError):
        Ledger(path, hmac_key="")
    Ledger(tmp_path / "plain.db").close()
    with pytest.raises(LedgerIntegrityError):
        Ledger(tmp_path / "plain.db", hmac_key="k")


def test_v1_ledger_migrates_in_place_and_verifies(tmp_path):
    path = tmp_path / "v1.db"
    _populate(path)
    # Downgrade to the exact Rev.2.1 (v1) layout.
    conn = sqlite3.connect(path)
    conn.executescript(
        "DROP TABLE audit_chain; DROP TABLE liquidations; DROP TABLE sim_orders; ALTER TABLE orders DROP COLUMN trigger_price;"
        "UPDATE meta SET value='1' WHERE key='schema_version'; DELETE FROM meta WHERE key='chain_mode';"
    )
    conn.commit()
    conn.close()
    ledger = Ledger(path)
    from persistence.ledger import SCHEMA_VERSION

    assert ledger.get_meta("schema_version") == str(SCHEMA_VERSION)
    report = ledger.verify_chain()
    assert report["ok"], report["problems"]
    assert len(ledger.load_fills()) == 3 and ledger.load_kill_switch() == (True, "test")
    order = ManagedOrder("c9", "BTCUSDT", OrderSide.SELL, OrderType.STOP_LIMIT, D("1"), "protective_stop", limit_price=D("94"), trigger_price=D("95"))
    ledger.upsert_order(order)
    assert [o.trigger_price for o in ledger.load_orders() if o.client_order_id == "c9"] == [D("95")]
    assert ledger.verify_chain()["ok"]


def test_newer_schema_refused(tmp_path):
    path = tmp_path / "l.db"
    _populate(path)
    _sql(path, "UPDATE meta SET value='99' WHERE key='schema_version'")
    with pytest.raises(LedgerIntegrityError):
        Ledger(path)


def test_v4_ledger_migrates_to_venue_cost_and_old_chain_still_verifies(tmp_path):
    """Schema v5 (Rev.2.5) adds fills.cost; v4 rows hash exactly as before."""
    path = tmp_path / "v4.db"
    _populate(path)
    conn = sqlite3.connect(path)
    conn.executescript("ALTER TABLE fills DROP COLUMN cost; UPDATE meta SET value='4' WHERE key='schema_version';")
    conn.commit()
    conn.close()
    from persistence.ledger import SCHEMA_VERSION

    ledger = Ledger(path)
    assert SCHEMA_VERSION == 5 and ledger.get_meta("schema_version") == "5"
    report = ledger.verify_chain()
    assert report["ok"], report["problems"]
    assert all(f.cost is None and f.notional == f.quantity * f.price for f in ledger.load_fills())
    order = ManagedOrder("c9", "BTCUSD", OrderSide.BUY, OrderType.MARKET, D("0.00012345"), "open_long")
    ledger.upsert_order(order)
    # Kraken: cost rounded to cost_decimals, not price x vol.
    fill = Fill("f9", "c9", "BTCUSD", OrderSide.BUY, D("0.00012345"), D("43210.1"), D("0.01"), "USD", "taker", T0, cost=D("5.33429"))
    order.apply_fill(fill)
    ledger.record_fill(order, fill)
    ledger.close()
    ledger = Ledger(path)
    stored = {f.fill_id: f for f in ledger.load_fills()}["f9"]
    assert stored.cost == D("5.33429") and stored.notional == D("5.33429") != D("0.00012345") * D("43210.1")
    assert ledger.verify_chain()["ok"]
    ledger.close()
    # The cost is chained: an out-of-band edit is detected.
    _sql(path, "UPDATE fills SET cost='5.4' WHERE fill_id='f9'")
    assert _problems(path)


def test_setting_a_cost_on_a_pre_v5_fill_is_detected(tmp_path):
    path = tmp_path / "l.db"
    _populate(path)
    _sql(path, "UPDATE fills SET cost='99' WHERE fill_id='f0'")
    assert _problems(path)


def test_fill_cost_must_be_positive():
    with pytest.raises(ValueError):
        Fill("f", "c", "BTCUSD", OrderSide.BUY, D("1"), D("1"), D("0"), "USD", "taker", T0, cost=D("0"))
