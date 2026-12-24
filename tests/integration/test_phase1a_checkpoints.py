"""VG-09 / VG-16: externally anchored, signed checkpoints and their protocol."""
from __future__ import annotations

import asyncio
import json
import shutil
from datetime import timedelta

import pytest

from core.paper_config import load_paper_config
from persistence.checkpoint import AnchorLog, CheckpointError, CheckpointManager, SigningKey, load_trusted_roots, write_trusted_roots
from persistence.ledger import Ledger
from tests.fixtures.synthetic_market import write_config
from tests.integration.test_rev23_findings import _restart
from tests.integration.test_venue_stops import Harness


def _cfg(tmp_path):
    return load_paper_config(write_config(tmp_path / "cfg.yaml", tmp_path / "l.db")).checkpoint


def _anchors(tmp_path) -> list[dict]:
    return [json.loads(line) for line in _cfg(tmp_path).anchor_log_path.read_text().splitlines()]


async def test_every_fill_is_anchored_before_the_runtime_acts(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    reasons = [a["reason"] for a in _anchors(tmp_path)]
    fills = h.rt.ledger.load_fills()
    assert fills and all(f"fill:{f.fill_id}" in reasons for f in fills)
    assert any(r.startswith("ownership:") for r in reasons) and any(r.startswith("deposit:") for r in reasons)
    entries = h.rt.ledger.verify_chain(expect_head=(_anchors(tmp_path)[-1]["chain_seq"], _anchors(tmp_path)[-1]["chain_hash"]))
    assert entries["ok"], entries["problems"]  # the newest anchor is a real head of this ledger


async def test_ledger_restored_from_older_backup_is_refused(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    h.rt.ledger.backup(tmp_path / "backups" / "early.db")
    await h.book("100.00")
    from core.constants import OrderSide, OrderType, TimeInForce
    from decimal import Decimal

    await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=Decimal("1"), order_type=OrderType.LIMIT,
                             limit_price=Decimal("100.20"), time_in_force=TimeInForce.IOC, intent="open_long")
    await h.book("100.00")  # fill -> anchored after the backup
    expiry = h.rt.ledger.ownership()["lease_expires_at"]
    h.rt.ledger.close()
    shutil.copy(tmp_path / "backups" / "early.db", tmp_path / "l.db")
    for suffix in ("-wal", "-shm"):
        (tmp_path / f"l.db{suffix}").unlink(missing_ok=True)
    h2 = Harness(tmp_path)
    h2.clock.observe(expiry)
    with pytest.raises(CheckpointError, match="does not contain its latest external checkpoint"):
        await h2.rt.restore()


async def test_backup_containing_latest_anchor_restores(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    expiry = h.rt.ledger.ownership()["lease_expires_at"]
    h.rt.ledger.backup(tmp_path / "backups" / "latest.db")
    h.rt.ledger.close()
    shutil.copy(tmp_path / "backups" / "latest.db", tmp_path / "l.db")
    for suffix in ("-wal", "-shm"):
        (tmp_path / f"l.db{suffix}").unlink(missing_ok=True)
    h2 = Harness(tmp_path)
    h2.t = expiry
    h2.clock.observe(expiry)
    await h2.rt.restore()
    assert h2.rt.ownership.token > 1
    assert (await h2.rt.reconcile())["status"] == "matched"


async def test_truncated_ledger_tail_is_detected(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    seq, _ = h.rt.ledger.chain_head()
    with h.rt.ledger._lock:
        h.rt.ledger._conn.execute("DELETE FROM audit_chain WHERE seq > ?", (seq - 3,))
    manager = CheckpointManager(h.rt.ledger, AnchorLog(_cfg(tmp_path).anchor_log_path, load_trusted_roots(_cfg(tmp_path).trusted_keys_path)),
                                SigningKey.load(_cfg(tmp_path).signing_key_path), clock=h.clock.now)
    with pytest.raises(CheckpointError):
        manager.verify_startup()


async def test_anchor_log_rolled_back_or_replaced_is_detected(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    cfg = _cfg(tmp_path)
    lines = cfg.anchor_log_path.read_text().splitlines()
    cfg.anchor_log_path.write_text("\n".join(lines[:-2]) + "\n")  # drop the newest anchors
    log = AnchorLog(cfg.anchor_log_path, load_trusted_roots(cfg.trusted_keys_path))
    manager = CheckpointManager(h.rt.ledger, log, SigningKey.load(cfg.signing_key_path), clock=h.clock.now)
    with pytest.raises(CheckpointError, match="rolled back"):
        manager.verify_startup()
    cfg.anchor_log_path.unlink()
    with pytest.raises(CheckpointError, match="lost or replaced"):
        CheckpointManager(h.rt.ledger, AnchorLog(cfg.anchor_log_path, load_trusted_roots(cfg.trusted_keys_path)),
                          SigningKey.load(cfg.signing_key_path), clock=h.clock.now).verify_startup()


async def test_torn_final_anchor_line_is_repaired_and_recorded(tmp_path):
    h = Harness(tmp_path)
    await h.rt.restore()
    cfg = _cfg(tmp_path)
    with open(cfg.anchor_log_path, "a", encoding="utf-8") as fh:
        fh.write('{"v":1,"cseq":99,"partial')  # crash mid-append
    log = AnchorLog(cfg.anchor_log_path, load_trusted_roots(cfg.trusted_keys_path))
    assert log.repaired
    manager = CheckpointManager(h.rt.ledger, log, SigningKey.load(cfg.signing_key_path), clock=h.clock.now)
    manager.verify_startup()
    manager.anchor("after repair")
    assert _anchors(tmp_path)[-1].get("repaired_torn_tail") is True
    AnchorLog(cfg.anchor_log_path, load_trusted_roots(cfg.trusted_keys_path))  # verifies cleanly


async def test_edited_or_forged_anchor_is_rejected(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    cfg = _cfg(tmp_path)
    lines = cfg.anchor_log_path.read_text().splitlines()
    entry = json.loads(lines[1])
    entry["chain_hash"] = "f" * 64
    lines[1] = json.dumps(entry, sort_keys=True, separators=(",", ":"))
    cfg.anchor_log_path.write_text("\n".join(lines) + "\n")
    with pytest.raises(CheckpointError):
        AnchorLog(cfg.anchor_log_path, load_trusted_roots(cfg.trusted_keys_path))
    impostor = SigningKey.generate(tmp_path / "other" / "k.pem")
    with pytest.raises(CheckpointError):
        AnchorLog(tmp_path / "fresh.jsonl", load_trusted_roots(cfg.trusted_keys_path)).append(impostor, {"type": "checkpoint", "ledger_id": "x", "chain_seq": 1, "chain_hash": "0", "reason": "forged", "ts": "t"})


async def test_key_rotation_preserves_historical_verification(tmp_path):
    h = Harness(tmp_path)
    await h.open_long()
    cfg = _cfg(tmp_path)
    new_key = SigningKey.generate(tmp_path / "rotated" / "k2.pem")
    roots = load_trusted_roots(cfg.trusted_keys_path)
    log = AnchorLog(cfg.anchor_log_path, roots)
    old_key = SigningKey.load(cfg.signing_key_path)
    manager = CheckpointManager(h.rt.ledger, log, old_key, clock=h.clock.now)
    manager.rotate_key(new_key)
    manager.anchor("signed by the rotated key")
    with pytest.raises(CheckpointError):
        log.append(old_key, {"type": "checkpoint", "ledger_id": h.rt.ledger.ledger_id, "chain_seq": 1, "chain_hash": "0", "reason": "old key after rotation", "ts": "t"})
    reread = AnchorLog(cfg.anchor_log_path, roots)  # only the original root is trusted
    assert reread.active_key == new_key.key_id and reread.entries[-1]["key_id"] == new_key.key_id
    CheckpointManager(h.rt.ledger, reread, new_key, clock=h.clock.now).verify_startup()


async def test_anchor_outage_blocks_entries_keeps_exits_and_recovers(tmp_path, monkeypatch):
    h = Harness(tmp_path, take_profit_r=1.0)
    await h.open_long(tp="101.00")
    log = h.rt.checkpoints.log
    real_append = log.append
    outage = {"on": True}

    def flaky(signer, body):
        if outage["on"]:
            raise OSError("anchor volume unavailable")
        return real_append(signer, body)

    monkeypatch.setattr(log, "append", flaky)
    h.rt.kill_switch.engage("test: trip anchoring")  # financial events during the outage
    h.rt.kill_switch.reset()
    assert not h.rt.checkpoints.healthy and h.rt.checkpoints.unanchored_from is not None
    assert not h.rt._risk_permitted(), "new risk allowed while the ledger tail is unanchored"
    await h.book("101.50")  # take-profit exit still executes
    await h.book("101.50")
    assert not h.rt._has_position("BTCUSDT"), "risk-reducing exit blocked by anchor outage"
    await asyncio.gather(*h.rt._background)
    assert any("checkpoint unavailable" in a for a in h.alerts)
    outage["on"] = False
    h.advance(h.t + timedelta(seconds=1))
    await h.rt._recover_checkpoints()
    assert h.rt.checkpoints.healthy
    tail = _anchors(tmp_path)[-1]
    # the anchor covers the whole tail; only its own bookkeeping row (the chained
    # last_anchor_cseq binding) follows it
    assert tail["reason"].startswith("tail reconciliation") and tail["chain_seq"] == h.rt.ledger.chain_head()[0] - 1
    h2 = await _restart(h, tmp_path)
    assert h2.rt.checkpoints.healthy


def test_signing_key_readable_by_others_is_refused(tmp_path):
    key = SigningKey.generate(tmp_path / "k" / "s.pem")
    write_trusted_roots(tmp_path / "k" / "t.json", [key])
    (tmp_path / "k" / "s.pem").chmod(0o644)
    with pytest.raises(CheckpointError, match="0600"):
        SigningKey.load(tmp_path / "k" / "s.pem")


def test_checkpoint_material_in_ledger_directory_is_refused(tmp_path):
    from core.exceptions import ConfigurationError

    with pytest.raises(ConfigurationError, match="ledger's directory"):
        load_paper_config(write_config(tmp_path / "cfg.yaml", tmp_path / "l.db", checkpoint={"anchor_log_path": str(tmp_path / "a.jsonl")}))


def test_ledger_without_anchor_history_starts_anchoring(tmp_path):
    ledger = Ledger(tmp_path / "led" / "l.db")
    key = SigningKey.generate(tmp_path / "k" / "s.pem")
    write_trusted_roots(tmp_path / "k" / "t.json", [key])
    manager = CheckpointManager(ledger, AnchorLog(tmp_path / "a" / "log.jsonl", load_trusted_roots(tmp_path / "k" / "t.json")), key, clock=lambda: __import__("datetime").datetime.now())
    assert manager.verify_startup() == {"anchored": False}
    manager.anchor("first")
    assert manager.verify_startup()["anchored"] is True


async def test_deleting_a_chained_binding_is_detected(tmp_path):
    """Removing the ledger's record of its last external checkpoint (to hide a
    rolled-back anchor log) breaks chain verification."""
    h = Harness(tmp_path)
    await h.open_long()
    assert h.rt.ledger.binding("last_anchor_cseq") is not None
    with h.rt.ledger._lock:
        h.rt.ledger._conn.execute("DELETE FROM bindings WHERE key='last_anchor_cseq'")
    result = h.rt.ledger.verify_chain()
    assert not result["ok"] and any("deleted without an audit record" in p for p in result["problems"])
