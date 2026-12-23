"""End-to-end: recorded market events -> full paper runtime -> durable ledger."""
from __future__ import annotations

from decimal import Decimal

from persistence.ledger import Ledger
from portfolio.accounting import Instrument, Portfolio
from runtime.bootstrap import run_replay
from tests.fixtures.synthetic_market import generate, write_config

D = Decimal
RALLY_THEN_CRASH = [(20, 0.0), (15, 0.004), (10, -0.006), (10, 0.0)]


def _rebuild(ledger_path) -> Portfolio:
    ledger = Ledger(ledger_path)
    portfolio = Portfolio([Instrument.parse("BTCUSDT")])
    for asset, amount in ledger.deposits():
        portfolio.deposit(asset, amount)
    for fill in ledger.load_fills():
        portfolio.apply_fill(fill)
    ledger.close()
    return portfolio


async def test_rally_entry_then_protective_stop(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", RALLY_THEN_CRASH)
    ledger_path = tmp_path / "ledger.db"
    # Trailing 1-ATR stop: it follows the rally and is hit intrabar (on book
    # updates) before the strategy's breakdown signal fires at a bar close.
    config = write_config(
        tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 50.0, "stop_atr_multiple": 1.0, "trailing_stop": True}
    )
    state = await run_replay(config, [recording], ledger_path=ledger_path)

    fills = state["fills"]
    buys = [f for f in fills if f["side"] == "buy"]
    sells = [f for f in fills if f["side"] == "sell"]
    assert buys, "breakout during the rally must produce an entry"
    assert sells, "the crash must take the position out"
    assert all(f["fee_asset"] == "BTC" for f in buys) and all(f["fee_asset"] == "USDT" for f in sells)

    ledger = Ledger(ledger_path)
    intents = {o.intent for o in ledger.load_orders()}
    entry_orders = [o for o in ledger.load_orders() if o.intent == "open_long"]
    assert all(o.stop_loss is not None and o.stop_loss < o.limit_price for o in entry_orders)
    # The stop is executed by the venue-held protective stop (or, if that
    # cannot fill, by the engine's escalation exit).
    stop_exits = [o for o in ledger.load_orders() if o.intent in ("protective_stop", "exit:stop_loss") and o.filled_quantity > 0]
    assert stop_exits, intents
    assert not ledger.load_orders(open_only=True)
    first_entry = entry_orders[0]
    stop_exit = stop_exits[0]
    assert stop_exit.average_price > first_entry.stop_loss  # stop trailed up with the rally
    ledger.close()

    # Ledger replay reproduces the venue balances exactly (reconciliation invariant).
    rebuilt = _rebuild(ledger_path)
    assert {a: str(v) for a, v in rebuilt.nonzero_balances().items()} == state["balances"]
    assert state["metrics"]["reconcile_mismatches"] == 0
    assert state["kill_switch"]["engaged"] is False
    assert D(state["positions"]["BTCUSDT"]["quantity"]) == 0


async def test_replay_is_deterministic(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", RALLY_THEN_CRASH)
    config = write_config(tmp_path / "cfg.yaml", tmp_path / "unused.db")
    first = await run_replay(config, [recording], ledger_path=tmp_path / "a.db")
    second = await run_replay(config, [recording], ledger_path=tmp_path / "b.db")
    strip = lambda fills: [{k: v for k, v in f.items() if k != "fill_id"} for f in fills]  # noqa: E731
    assert strip(first["fills"]) == strip(second["fills"])
    assert first["balances"] == second["balances"]


async def test_restart_mid_position_restores_and_protects(tmp_path):
    # Part 1 ends mid-rally with an open, protected position.
    part1 = generate(tmp_path / "p1.jsonl", [(20, 0.0), (12, 0.004)])
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 50.0})
    state1 = await run_replay(config, [part1], ledger_path=ledger_path)
    qty1 = D(state1["positions"]["BTCUSDT"]["quantity"])
    assert qty1 > 0 and state1["positions"]["BTCUSDT"]["stop"] is not None
    fills_before = len(state1["fills"])

    # Part 2 continues after a "crash": price collapses. The restored runtime
    # must reload the position + stop from the ledger and exit.
    from datetime import timedelta

    from tests.fixtures.synthetic_market import T0

    last_close = 100 * (1.004**12)
    part2 = generate(tmp_path / "p2.jsonl", [(12, -0.008)], start_price=last_close, warmup_bars=0, start=T0 + timedelta(minutes=33), seed=11)
    state2 = await run_replay(config, [part2], ledger_path=ledger_path)
    assert len(state2["fills"]) > fills_before
    new_fills = state2["fills"][fills_before:]
    assert any(f["side"] == "sell" for f in new_fills)
    assert D(state2["positions"]["BTCUSDT"]["quantity"]) < qty1
    rebuilt = _rebuild(ledger_path)
    assert {a: str(v) for a, v in rebuilt.nonzero_balances().items()} == state2["balances"]
    fill_ids = [f["fill_id"] for f in state2["fills"]]
    assert len(fill_ids) == len(set(fill_ids))  # nothing double-applied across restart


async def test_drawdown_latches_kill_switch_and_blocks_after_restart(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", [(20, 0.0), (15, 0.004), (1, -0.08), (15, 0.004)])  # intrabar gap-down
    ledger_path = tmp_path / "ledger.db"
    config = write_config(
        tmp_path / "cfg.yaml",
        ledger_path,
        risk={"risk_fraction": 0.05, "max_position_fraction": 0.9, "max_drawdown_fraction": 0.01},
        entries={"stop_atr_multiple": 50.0},  # stop too far away: only the kill switch can save us
    )
    state = await run_replay(config, [recording], ledger_path=ledger_path)
    assert state["kill_switch"]["engaged"] is True
    assert "drawdown" in state["kill_switch"]["reason"] or "daily loss" in state["kill_switch"]["reason"]
    assert D(state["positions"]["BTCUSDT"]["quantity"]) == 0  # flattened on kill
    ledger = Ledger(ledger_path)
    intents = [o.intent for o in ledger.load_orders()]
    assert "exit:kill_switch" in intents
    entries_after_kill = intents[intents.index("exit:kill_switch") :].count("open_long")
    assert entries_after_kill == 0  # second rally ignored: switch is latched
    assert ledger.load_kill_switch()[0] is True
    ledger.close()


async def test_take_profit_exits_and_cooldown_spaces_reentries(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", [(20, 0.0), (15, 0.004)])
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 3.0, "reentry_cooldown_bars": 2})
    state = await run_replay(config, [recording], ledger_path=ledger_path)
    ledger = Ledger(ledger_path)
    orders = ledger.load_orders()
    take_profits = [o for o in orders if o.intent == "exit:take_profit"]
    assert take_profits and all(o.status.value == "filled" for o in take_profits)
    assert D(state["positions"]["BTCUSDT"]["realized_pnl"]) > 0
    # Entry IOCs larger than visible depth are partially filled, never over-filled.
    for order in orders:
        assert order.filled_quantity <= order.quantity
    ledger.close()


async def test_soak_audit_passes_on_clean_ledger_and_catches_tampering(tmp_path):
    import sqlite3
    from datetime import timedelta

    from scripts.soak_report import audit
    from tests.fixtures.synthetic_market import T0

    recording = generate(tmp_path / "rec.jsonl", RALLY_THEN_CRASH)
    ledger_path = tmp_path / "ledger.db"
    config = write_config(tmp_path / "cfg.yaml", ledger_path, entries={"take_profit_r": 3.0})
    state = await run_replay(config, [recording], ledger_path=ledger_path)
    end = T0 + timedelta(hours=1)
    report = audit(ledger_path, max_open_minutes=10, max_gap_minutes=5, now=end, runtime_balances=state["balances"])
    assert report["ok"], report["failures"]
    assert report["fills"]["total"] == len(state["fills"])

    conn = sqlite3.connect(ledger_path)
    conn.execute("UPDATE fills SET quantity = '999' WHERE seq = (SELECT MIN(seq) FROM fills)")
    conn.commit()
    conn.close()
    tampered = audit(ledger_path, max_open_minutes=10, max_gap_minutes=5, now=end)
    assert not tampered["ok"]
    assert any("sum of fills" in f or "overfilled" in f for f in tampered["failures"])
