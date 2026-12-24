"""REVIEW R3: anchor log append is not robust to (a) a failure after the line
was written (fsync EIO) followed by recovery in the same process and (b) a
second writer (shared log, e.g. replay + live).  R4: rollback detection is
keyed on the unauthenticated meta.ledger_id."""
from __future__ import annotations

import os
from datetime import datetime, timezone

import pytest

from persistence.checkpoint import AnchorLog, CheckpointError, CheckpointManager, SigningKey, load_trusted_roots, write_trusted_roots
from persistence.ledger import Ledger


def _setup(tmp_path):
    key = SigningKey.generate(tmp_path / "k" / "s.pem")
    write_trusted_roots(tmp_path / "k" / "t.json", [key])
    return key, load_trusted_roots(tmp_path / "k" / "t.json")


def _clock():
    return datetime.now(timezone.utc)


def test_fsync_failure_then_recovery_bricks_anchor_log(tmp_path, monkeypatch):
    key, roots = _setup(tmp_path)
    ledger = Ledger(tmp_path / "led" / "l.db")
    log = AnchorLog(tmp_path / "a" / "log.jsonl", roots)
    m = CheckpointManager(ledger, log, key, clock=_clock)
    m.anchor("first")
    real = os.fsync
    state = {"fail": True}

    def flaky(fd):
        if state["fail"]:
            state["fail"] = False
            raise OSError(5, "EIO on anchor volume")
        return real(fd)

    monkeypatch.setattr(os, "fsync", flaky)
    ledger.seed_deposit_once("USDT", __import__("decimal").Decimal("1"))
    m.on_financial_event("deposit", "1")  # fsync fails after the line was written
    assert not m.healthy
    assert m.recover()  # outage over: tail re-anchored, healthy again
    monkeypatch.undo()
    try:
        AnchorLog(tmp_path / "a" / "log.jsonl", roots)
    except CheckpointError as exc:
        pytest.fail(f"anchor log unreadable after a transient fsync failure + recovery: {exc}")


def test_two_writers_corrupt_shared_anchor_log(tmp_path):
    key, roots = _setup(tmp_path)
    live = CheckpointManager(Ledger(tmp_path / "led" / "live.db"), AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock)
    replay = CheckpointManager(Ledger(tmp_path / "led" / "replay.db"), AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock)
    live.anchor("live 1")
    replay.anchor("replay 1")
    try:
        AnchorLog(tmp_path / "a" / "log.jsonl", roots)
    except CheckpointError as exc:
        pytest.fail(f"shared anchor log corrupted by a second writer: {exc}")


def test_rollback_detection_bypassed_by_editing_meta(tmp_path):
    key, roots = _setup(tmp_path)
    path = tmp_path / "led" / "l.db"
    ledger = Ledger(path)
    ledger.backup(tmp_path / "bk" / "old.db")
    m = CheckpointManager(ledger, AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock)
    ledger.seed_deposit_once("USDT", __import__("decimal").Decimal("100"))
    m.anchor("after deposit")
    ledger.close()
    import shutil
    shutil.copy(tmp_path / "bk" / "old.db", path)
    for s in ("-wal", "-shm"):
        (tmp_path / "led" / f"l.db{s}").unlink(missing_ok=True)
    rolled = Ledger(path)
    with pytest.raises(CheckpointError):
        CheckpointManager(rolled, AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock).verify_startup()
    # one UPDATE on an unauthenticated meta row
    with rolled._lock:
        rolled._conn.execute("UPDATE meta SET value='0123456789abcdef' WHERE key='ledger_id'")
        rolled._conn.execute("DELETE FROM meta WHERE key='last_anchor_cseq'")
    # Adjusted after the fix: identity and anchor bookkeeping now live in the
    # chained `bindings` table, so meta edits are irrelevant and startup must
    # still refuse (the original asserted only `result != {"anchored": False}`).
    with pytest.raises(CheckpointError):
        CheckpointManager(rolled, AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock).verify_startup()
    # Editing the chained identity itself is detected by chain verification,
    # and a ledger with a different identity is refused against this anchor log.
    with rolled._lock:
        rolled._conn.execute("UPDATE bindings SET value='0123456789abcdef' WHERE key='ledger_id'")
    assert not rolled.verify_chain()["ok"]
    with pytest.raises(CheckpointError, match="none for this ledger"):
        CheckpointManager(rolled, AnchorLog(tmp_path / "a" / "log.jsonl", roots), key, clock=_clock).verify_startup()
