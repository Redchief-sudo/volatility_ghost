"""Process kills during restore itself (Phase I-A checklist).

A ledger left by a replay killed mid-trading is restored repeatedly by real
processes that are SIGKILLed at random points inside ``restore()``. Every
interrupted restore must leave state from which a later, uninterrupted
restore recovers exactly: chain and anchors verify, ledger == venue, no
request left unreconciled, and fencing tokens strictly increase.
"""
from __future__ import annotations

import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

from persistence.checkpoint import AnchorLog, load_trusted_roots
from persistence.ledger import Ledger
from core.paper_config import load_paper_config
from tests.fixtures.synthetic_market import generate, write_config

REPO = Path(__file__).resolve().parents[2]
KILLS = int(os.getenv("VG_RESTORE_KILLS", "10"))


def _probe(config: Path, ledger: Path, kill_after: float | None) -> tuple[str, str]:
    proc = subprocess.Popen([sys.executable, "-m", "tests.fixtures.restore_probe", str(config), str(ledger)],
                            cwd=REPO, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    assert proc.stdout.readline().strip() == "RESTORING"
    if kill_after is not None:
        time.sleep(kill_after)
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
    out, _ = proc.communicate(timeout=60)
    restored = next((line for line in out.splitlines() if line.startswith("RESTORED")), "")
    kind = "killed-mid-restore" if proc.returncode == -signal.SIGKILL and not restored else ("completed" if restored else f"exit {proc.returncode}")
    return kind, restored


def test_kills_during_restore_never_corrupt_recovery(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", [(30, 0.0), (40, 0.004), (20, -0.006), (40, 0.003)] * 2)
    ledger = tmp_path / "l.db"
    config = write_config(tmp_path / "cfg.yaml", ledger, entries={"take_profit_r": 2.0, "trailing_stop": True})
    trader = subprocess.Popen([sys.executable, "-m", "scripts.replay", str(recording), "--config", str(config), "--ledger", str(ledger)],
                              cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(2.5)
    if trader.poll() is None:
        trader.send_signal(signal.SIGKILL)
    trader.wait(timeout=30)
    assert ledger.exists()

    rng = random.Random(int(os.getenv("VG_CRASH_SEED", "99")))
    outcomes = []
    for _ in range(KILLS):
        # restore() takes ~70 ms on this ledger: aim most kills inside it, some after
        outcomes.append(_probe(config, ledger, rng.uniform(0.0, 0.09))[0])
    kind, restored = _probe(config, ledger, None)
    assert kind == "completed", (kind, outcomes)
    state = json.loads(restored.split(" ", 1)[1])
    assert state["reconcile"] == "matched" and state["ledger"] == state["venue"], state
    assert state["open_dispatches"] == 0, state

    check = Ledger(ledger)
    assert check.verify_chain()["ok"]
    cp = load_paper_config(config).checkpoint
    log = AnchorLog(cp.anchor_log_path, load_trusted_roots(cp.trusted_keys_path))  # signatures, links, sequence
    tokens = [e["token"] for e in log.entries if e["reason"].startswith("ownership:")]
    assert tokens == sorted(set(tokens)), "fencing tokens must strictly increase across restarts"
    print("restore kill outcomes:", outcomes)
    assert outcomes.count("killed-mid-restore") >= KILLS // 3, outcomes
