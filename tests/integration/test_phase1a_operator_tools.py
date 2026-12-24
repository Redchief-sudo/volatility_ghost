"""Operator entry points, exercised through their real ``main`` functions."""
from __future__ import annotations

import json

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from core.paper_config import load_paper_config
from execution.order_state import ManagedOrder
from persistence.ledger import Ledger
from scripts import checkpoint_keys, resolve_order
from tests.integration.test_venue_stops import Harness
from decimal import Decimal as D


def test_key_init_refuses_to_overwrite(tmp_path):
    key, trust = tmp_path / "k" / "s.pem", tmp_path / "k" / "t.json"
    assert checkpoint_keys.main(["init", "--key", str(key), "--trust", str(trust)]) == 0
    assert oct(key.stat().st_mode & 0o777) == "0o600"
    assert checkpoint_keys.main(["init", "--key", str(key), "--trust", str(trust)]) == 2


async def test_rotation_then_restart_on_the_new_key(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    report = await h.rt.drain_and_shutdown()
    assert report["verification"]["ok"], report
    h.rt.ledger.close()
    cfg_path = tmp_path / "cfg.yaml"
    new_key = tmp_path / "rotated" / "k2.pem"
    assert checkpoint_keys.main(["rotate", "--config", str(cfg_path), "--new-key", str(new_key)]) == 0
    stale = Harness(tmp_path)  # still configured with the superseded key
    stale.clock.observe(h.t)
    import pytest

    from persistence.checkpoint import CheckpointError

    with pytest.raises(CheckpointError, match="not the anchor log's active key"):
        await stale.rt.restore()
    h2 = Harness(tmp_path, checkpoint={"signing_key_path": str(new_key)})
    h2.t = h.t
    h2.clock.observe(h.t)
    await h2.rt.restore()  # clean handover: no wait; anchors now signed by the rotated key
    entries = [json.loads(line) for line in load_paper_config(cfg_path).checkpoint.anchor_log_path.read_text().splitlines()]
    rotation = next(i for i, e in enumerate(entries) if e["type"] == "key_rotation")
    assert all(e["key_id"] == entries[rotation]["new_key_id"] for e in entries[rotation + 1:]) and len(entries) > rotation + 1


def _ghost_after_crash(tmp_path):
    """An order the ledger believes acknowledged that the venue has no record
    of, left by a crashed session."""
    import asyncio

    async def crashed_session():
        h = Harness(tmp_path)
        await h.rt.restore()
        ghost = ManagedOrder("vgp-ghost", "BTCUSDT", OrderSide.BUY, OrderType.LIMIT, D("1"), "open_long", limit_price=D("100.00"), time_in_force=TimeInForce.IOC)
        ghost.status = OrderStatus.ACCEPTED
        h.rt.ledger.upsert_order(ghost)
        h.rt.ledger.close()  # crash: lease left behind (expired in wall-clock terms)

    asyncio.run(crashed_session())


def test_resolve_order_script_cannot_override_disposition(tmp_path):
    """IA-EXT-01 reproduction: an operator 'cancels' an order the venue cannot
    prove. The tool records the attestation and refuses to change the order."""
    _ghost_after_crash(tmp_path)
    code = resolve_order.main(["--config", str(tmp_path / "cfg.yaml"), "--order", "vgp-ghost",
                               "--operator", "ops@desk", "--evidence", "venue support ticket 7781: never received"])
    assert code == resolve_order.UNRESOLVED
    ledger = Ledger(tmp_path / "l.db")
    [order] = [o for o in ledger.load_orders() if o.client_order_id == "vgp-ghost"]
    assert order.status is OrderStatus.ACCEPTED, "operator authority substituted for venue evidence"
    events = [e["detail"].get("event") for e in ledger.order_events("vgp-ghost")]
    assert events[-1] == "operator_attestation" and "operator_resolution" not in events
    assert ledger.ownership()["released"], "maintenance session must hand ownership back"
    assert ledger.verify_chain()["ok"]


def test_resolve_order_script_has_no_status_argument(tmp_path):
    import pytest

    _ghost_after_crash(tmp_path)
    with pytest.raises(SystemExit) as exc:
        resolve_order.main(["--config", str(tmp_path / "cfg.yaml"), "--order", "vgp-ghost", "--status", "canceled",
                            "--operator", "ops@desk", "--evidence", "x"])
    assert exc.value.code == 2


async def test_process_without_ownership_cannot_write_while_runtime_owns_ledger(tmp_path):
    import pytest

    from persistence.ledger import Fenced
    from risk.kill_switch import KillSwitch

    h = Harness(tmp_path)
    await h.rt.restore()
    h.rt.kill_switch.engage("drawdown")
    intruder = Ledger(tmp_path / "l.db", now=h.clock.now)  # e.g. an ad-hoc reset one-liner
    with pytest.raises(Fenced, match="acquire ownership"):
        KillSwitch(store=intruder).reset()
    assert h.rt.ledger.load_kill_switch() == (True, "drawdown")


def test_reset_kill_switch_requires_consistent_books_and_records_operator(tmp_path):
    import asyncio
    from decimal import Decimal

    from scripts import reset_kill_switch

    async def session():
        h = Harness(tmp_path)
        await h.rt.restore()
        h.rt.kill_switch.engage("ledger/venue balance divergence")
        h.rt.venue.free["USDT"] += Decimal("1")  # the divergence is still there
        h.rt.venue._journal(None)
        report = await h.rt.drain_and_shutdown()
        h.rt.ledger.close()
        return report

    asyncio.run(session())
    args = ["--config", str(tmp_path / "cfg.yaml"), "--operator", "ops@desk", "--reason", "venue statement reconciled"]
    assert reset_kill_switch.main(args) == 2  # refused: books still disagree
    assert Ledger(tmp_path / "l.db").load_kill_switch()[0] is True

    async def fix_venue():  # the venue-side correction, made by the venue's current writer
        h = Harness(tmp_path)
        from datetime import datetime, timezone

        h.clock.observe(datetime.now(timezone.utc))
        await h.rt.restore()
        h.rt.venue.free["USDT"] -= Decimal("1")
        h.rt.venue._journal(None)
        h.rt.ownership.release()
        h.rt.ledger.close()

    asyncio.run(fix_venue())
    assert reset_kill_switch.main(args) == 0
    engaged, note = Ledger(tmp_path / "l.db").load_kill_switch()
    assert engaged is False and note.startswith("reset by ops@desk: venue statement reconciled")
