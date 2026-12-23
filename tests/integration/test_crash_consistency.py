"""Crash consistency under SIGKILL at random points (no graceful shutdown).

For each kill point the surviving ledger must:
  1. verify its audit chain,
  2. satisfy the soak-report accounting invariants,
  3. restore into a fresh runtime whose paper venue reconciles exactly
     with the ledger (balances, reservations of working orders).
"""
from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

from core.paper_config import load_paper_config
from data.feeds.live.service import MarketDataService
from persistence.ledger import Ledger
from runtime.bootstrap import configured_rules
from runtime.paper import PaperTradingRuntime, RuntimeClock
from scripts.soak_report import audit
from strategies.registry import get_strategy
from tests.fixtures.synthetic_market import T0, generate, write_config

REPO = Path(__file__).resolve().parents[2]
KILLS = int(os.getenv("VG_CRASH_ITERATIONS", "8"))


async def _restore_and_reconcile(config_path: Path, ledger_path: Path) -> dict:
    cfg = load_paper_config(config_path)
    clock = RuntimeClock(replay=True)
    clock.observe(T0)
    market = MarketDataService(cfg.symbols, cfg.interval, clock=clock.now)
    ledger = Ledger(ledger_path, now=clock.now)
    owner = ledger.ownership()
    if owner is not None:
        # The killed process's lease must expire before anyone may take over
        # (VG-10); restore models that takeover.
        clock.observe(owner["lease_expires_at"])
    runtime = PaperTradingRuntime(cfg, market=market, ledger=ledger, rules=configured_rules(cfg),
                                  strategy=get_strategy(cfg.app.strategy.name, **cfg.app.strategy.params), clock=clock)
    await runtime.restore()
    result = await runtime.reconcile(engage_on_mismatch=False)
    ledger_balances = runtime.portfolio.nonzero_balances()
    venue_total = await runtime.venue.get_account_balances()
    working = {o.client_order_id: o for o in runtime.orders.open_orders()}
    for cid, sim_order in runtime.venue.orders.items():
        if sim_order.active:
            assert cid in working, f"venue holds working order {cid} the ledger considers closed"
    ledger.close()
    return {"reconcile": result, "ledger": ledger_balances, "venue": venue_total, "working": len(working)}


async def test_sigkill_at_random_points_leaves_recoverable_ledger(tmp_path):
    recording = generate(tmp_path / "rec.jsonl", [(30, 0.0), (40, 0.004), (20, -0.006), (40, 0.003), (30, -0.004)] * 3)
    rng = random.Random(int(os.getenv("VG_CRASH_SEED", "1234")))
    outcomes = []
    for i in range(KILLS):
        ledger_path = tmp_path / f"crash{i}.db"
        config = write_config(tmp_path / f"cfg{i}.yaml", ledger_path, entries={"take_profit_r": 2.0, "trailing_stop": True})
        proc = subprocess.Popen(
            [sys.executable, "-m", "scripts.replay", str(recording), "--config", str(config), "--ledger", str(ledger_path)],
            cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        delay = rng.uniform(0.6, 3.5)
        time.sleep(delay)
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=30)
        killed = proc.returncode == -signal.SIGKILL
        if not ledger_path.exists():
            outcomes.append(("too-early", delay))
            continue

        ledger = Ledger(ledger_path)
        chain = ledger.verify_chain()
        fills = len(ledger.load_fills())
        ledger.close()
        assert chain["ok"], (delay, chain["problems"])

        report = audit(ledger_path, max_open_minutes=10**9, max_gap_minutes=10**9)
        assert report["ok"], (delay, report["failures"])

        restored = await _restore_and_reconcile(config, ledger_path)
        assert restored["reconcile"]["status"] == "matched", (delay, restored)
        assert restored["ledger"] == restored["venue"], (delay, restored)
        outcomes.append(("killed" if killed else "completed", delay, fills, restored["working"]))
    print("crash outcomes (kind, delay_s, fills_at_kill, working_venue_orders):", outcomes)
    killed_runs = [o for o in outcomes if o[0] == "killed"]
    assert len(killed_runs) >= KILLS // 2, outcomes  # most iterations really died mid-run
    assert any(o[2] > 0 for o in killed_runs), outcomes  # and some died after trading began
