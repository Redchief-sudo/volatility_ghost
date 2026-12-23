"""The external auditor's Rev.2.5.2 forensic probes as permanent regressions
(auditor review of the Rev.2.5.3 probe rerun, E253-01..03).

The probe files in ``auditor_probes/`` are the auditor's, byte for byte
(``SHA256SUMS``; ``test_the_auditor_probes_are_unmodified`` enforces it).
They assert the *defective* Rev.2.5.2 behaviour, so on a corrected build
their own assertion fails. These tests therefore:

* require that a probe's assertion fails *exactly at its defect assertion*
  (file and line) - any other failure is a test failure, never "evidence"
  (E253-01);
* then assert the exact corrected state - phase, obligations, residual
  quantity, venue orders - and the follow-up steps the probe would have
  taken (E253-02/03);
* exercise both residual-inventory resolution paths (sell, attest).

Evidence class: SIMULATED (loopback fake Kraken, temporary ledgers).
Set ``VG_FORENSIC_EVIDENCE_DIR`` to keep each scenario's ledger and a JSON
summary of its durable state (raw ledger evidence for the auditor).
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import sqlite3
import traceback
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path

import pytest

import scripts.kraken_conformance as kc
from execution.exchange.kraken import KrakenSpotClient
from persistence.ledger import Ledger
from tests.fixtures.fake_kraken import API_KEY, SECRET, FakeKraken
from tests.unit.test_kraken_conformance_harness import LIMITS, _args, _failed, _real_orders, _run, _run_phase

PROBES = Path(__file__).parent / "auditor_probes"
INDEPENDENT = "vg_rev252_independent_probes.py"
FINAL = "vg_rev252_final_reconciliation_probe.py"
RUN_RESIDUAL = D("0.00005041")  # the BTC the probed run acquires on the fake venue (deterministic prices)


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name.removesuffix(".py"), PROBES / name)
    module = importlib.util.module_from_spec(spec)  # type: ignore[arg-type]
    spec.loader.exec_module(module)  # type: ignore[union-attr]
    return module


def _failed_at_defect_assertion(exc: pytest.ExceptionInfo, probe_file: str, line: int) -> None:
    """E253-01: the probe must fail at its defect assertion and nowhere else."""
    frame = traceback.extract_tb(exc.tb)[-1]
    assert Path(frame.filename).name == probe_file and frame.lineno == line, (
        f"the probe failed at {frame.filename}:{frame.lineno} ({frame.line!r}), not at its defect assertion {probe_file}:{line}")
    assert frame.line and frame.line.lstrip().startswith("assert ")


def _json_line(out: str, label: str) -> dict:
    lines = [ln for ln in out.splitlines() if ln.startswith(label + " ")]
    assert len(lines) == 1, out
    return json.loads(lines[0][len(label) + 1:])


def _export(venue, scenario: str) -> None:
    """Raw ledger evidence, when requested: the ledger file and its durable state."""
    target = os.environ.get("VG_FORENSIC_EVIDENCE_DIR")
    if not target:
        return
    out = Path(target) / scenario
    out.mkdir(parents=True, exist_ok=True)
    shutil.copy2(venue.ledger_path, out / "ledger.db")
    ledger = Ledger(venue.ledger_path)
    try:
        conn = sqlite3.connect(venue.ledger_path)
        conn.row_factory = sqlite3.Row
        dispatches = [dict(r) for r in conn.execute("SELECT dispatch_id, client_order_id, action, phase, token, ts, detail FROM dispatch_events ORDER BY id")]
        conn.close()
        summary = {
            "evidence_class": "SIMULATED",
            "run_state": json.loads(ledger.get_meta(kc.RUN_STATE_KEY) or "null"),
            "identity_conflicts": ledger.identity_conflicts(include_concluded=True),
            "orders": [{"client_order_id": o.client_order_id, "status": o.status.value, "exchange_order_id": o.exchange_order_id,
                        "side": o.side.value, "type": o.order_type.value, "quantity": str(o.quantity), "filled": str(o.filled_quantity),
                        "intent": o.intent} for o in ledger.load_orders()],
            "dispatch_events": dispatches,
            "hash_chain": ledger.verify_chain(),
            "venue_open_orders": [k for k, o in venue.orders.items() if o["status"] == "open"],
            "venue_balances": {k: str(v) for k, v in venue.balances.items()},
        }
    finally:
        ledger.close()
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str, sort_keys=True))


@pytest.fixture
async def venue(monkeypatch, tmp_path):
    # The probes write these themselves; monkeypatch restores whatever they leave behind.
    monkeypatch.setenv("KRAKEN_SIM_API_KEY", API_KEY)
    monkeypatch.setenv("KRAKEN_SIM_API_SECRET", SECRET)
    monkeypatch.setenv("VG_ACCOUNT_LOCK_DIR", str(tmp_path / "locks"))
    fake = FakeKraken()
    fake.ledger_path = tmp_path / "ledger.db"  # type: ignore[attr-defined]
    port = await fake.start()
    fake.base = f"http://127.0.0.1:{port}"  # type: ignore[attr-defined]
    yield fake
    await fake.stop()


def test_the_auditor_probes_are_unmodified():
    for line in (PROBES / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split()
        assert hashlib.sha256((PROBES / name).read_bytes()).hexdigest() == digest, f"{name} differs from the auditor's file"


# ------------------------------------------------------------------ EXT-02
async def _probe_recover(venue, capsys) -> None:
    probes = _load(INDEPENDENT)
    with pytest.raises(AssertionError) as exc:
        await probes.probe_recover(venue)
    _failed_at_defect_assertion(exc, INDEPENDENT, 32)
    printed = _json_line(capsys.readouterr().out, "RECOVERY")
    assert printed["ok"] is False and printed["phase"] == "needs-recovery"
    assert D(printed["inventory"]["quantity"]) == RUN_RESIDUAL


async def test_probe_recover_leaves_the_run_unfinished_while_inventory_is_unresolved(venue, capsys):
    await _probe_recover(venue, capsys)
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery"
    assert state["residual_inventory"] == {"asset": "BTC", "quantity": str(RUN_RESIDUAL), "status": "open"}
    assert [p for p in state["unresolved"] if p.startswith("residual run inventory")] == [
        f"residual run inventory {RUN_RESIDUAL} BTC unresolved (sell it with --recover --sell-residual, "
        "or attest keeping exactly that quantity with --attest-residual)"]
    assert [k for k, o in venue.orders.items() if o["status"] == "open"] == []  # the recovery cancelled the live stop
    # the probe's own follow-up (line 33): a second --recover is not refused, and changes nothing by itself
    retry = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not [c for c in retry.checks if c["check"].startswith("recovery: an unfinished conformance run")]
    assert not retry.ok and _run_phase(venue)["phase"] == "needs-recovery"
    assert _run_phase(venue)["residual_inventory"]["status"] == "open"
    # a new live run stays blocked while the obligation is open
    blocked = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    assert [c for c in blocked.checks if c["check"].startswith("no unfinished conformance run") and not c["ok"]]
    assert len([p for p in _real_orders(venue) if p["type"] == "buy"]) == 1  # no second run's buy
    _export(venue, "ext02_probe_recover_unresolved")


async def test_probe_recover_residual_resolved_by_selling_it(venue, capsys):
    await _probe_recover(venue, capsys)
    sells_before = len([p for p in _real_orders(venue) if p["type"] == "sell"])
    sold = await _run(_args(venue, "--recover", "--confirm-live", "--sell-residual", "--max-order-notional", "50", "--max-slippage", "0.01"))
    assert sold.ok, _failed(sold)
    state = _run_phase(venue)
    assert state["phase"] == "recovered" and "unresolved" not in state
    assert state["residual_inventory"]["status"] in ("zero", "dust")
    assert D(state["residual_inventory"]["quantity"]) < D("0.00005")  # below ordermin: unsellable dust at most
    recovery_sells = [p for p in _real_orders(venue) if p["type"] == "sell"][sells_before:]
    assert len(recovery_sells) == 1 and recovery_sells[0]["timeinforce"] == "IOC"
    assert D(recovery_sells[0]["volume"]) <= RUN_RESIDUAL  # never more than the run's own inventory
    finished = await _run(_args(venue, "--recover", "--confirm-live"))
    assert [c for c in finished.checks if c["check"].startswith("recovery: an unfinished conformance run") and not c["ok"]]
    after = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    # the run record no longer blocks the account; only the quiet-period rule does (the recovery just traded)
    assert [c for c in after.checks if c["check"].startswith("no unfinished conformance run") and c["ok"]]
    assert _failed(after) == ["account exclusively ours: no activity in the last 10.0 min (K25-13)",
                              "preflight gate: every prerequisite passed before any real order"]
    _export(venue, "ext02_probe_recover_sell_residual")


async def test_probe_recover_residual_resolved_by_attesting_to_keep_it(venue, capsys):
    await _probe_recover(venue, capsys)
    sells_before = len([p for p in _real_orders(venue) if p["type"] == "sell"])
    attested = await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "auditor scenario: kept deliberately"))
    assert attested.ok, _failed(attested)
    state = _run_phase(venue)
    assert state["phase"] == "recovered"
    assert state["residual_inventory"] == {"asset": "BTC", "quantity": str(RUN_RESIDUAL), "status": "attested"}
    assert state["residual_attestation"]["quantity"] == str(RUN_RESIDUAL)
    assert state["residual_attestation"]["reason"] == "auditor scenario: kept deliberately"
    assert len([p for p in _real_orders(venue) if p["type"] == "sell"]) == sells_before  # an attestation sells nothing
    _export(venue, "ext02_probe_recover_attest_residual")


async def test_an_attestation_must_match_the_residual_exactly(venue, capsys):
    """An attestation covers the quantity it named: if the residual changes afterwards, the
    obligation reopens (it is not a blanket waiver)."""
    await _probe_recover(venue, capsys)
    await _run(_args(venue, "--recover", "--confirm-live", "--attest-residual", "kept"))
    ledger = Ledger(venue.ledger_path)
    try:
        state = json.loads(ledger.get_meta(kc.RUN_STATE_KEY))
        state["phase"] = "needs-recovery"  # reopened, e.g. by an operator investigating
        state["residual_attestation"]["quantity"] = str(RUN_RESIDUAL - D("0.00000001"))
        ledger.set_meta(kc.RUN_STATE_KEY, json.dumps(state))
    finally:
        ledger.close()
    again = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not again.ok and _run_phase(venue)["phase"] == "needs-recovery"


# ------------------------------------------------------------------ EXT-03
async def test_probe_integrity_contradiction_is_contained(venue, capsys):
    probes = _load(INDEPENDENT)
    await probes.probe_integrity(venue)  # this probe has no assertion of its own
    printed = _json_line(capsys.readouterr().out, "CONTRADICTORY ID")
    assert printed["ok"] is False and len(printed["injected"]) == 1
    assert printed["orders"] == 2  # buy and stop only: nothing was admitted after the contradiction
    assert "run completion gate: every obligation resolved (K252-EXT-02/04)" in printed["failures"]
    assert "cleanup: every dispatched run order confirmed terminal before selling" in printed["failures"]
    ledger = Ledger(venue.ledger_path)
    try:
        conflicts = ledger.identity_conflicts()
        assert list(conflicts) == printed["injected"]
        assert [e["contradicting"] for e in conflicts[printed["injected"][0]]] == ["CONTRADICTORY-ID"]
        order = {o.client_order_id: o for o in ledger.load_orders()}[printed["injected"][0]]
        assert order.exchange_order_id != "CONTRADICTORY-ID"  # the established identity stands
    finally:
        ledger.close()
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery"
    assert any(p.startswith("contradictory venue evidence on record") for p in state["unresolved"])
    assert not [p for p in _real_orders(venue) if p["type"] == "sell" and p.get("timeinforce") == "IOC"]  # no cleanup sell
    _export(venue, "ext03_probe_integrity")


# ------------------------------------------------------------------ EXT-01
async def test_probe_unknown_cleanup_never_overlaps_sells(venue, capsys):
    """E253-02: overlap is enforced, not recorded. Instrumented beneath the probe's own
    AddOrder wrapper, every sell submission must find no other sell open at the venue, and
    every cleanup sell must be cancelled (confirmed) before the next is sent."""
    timeline: list[tuple[str, ...]] = []
    real_add, real_cancel = venue._p_AddOrder, venue._p_CancelOrder

    def add(p):
        result = real_add(p)
        if p.get("validate") != "true" and p.get("type") == "sell":
            txid = result["txid"][0]
            others = [k for k, o in venue.orders.items() if o["descr"]["type"] == "sell" and o["status"] == "open" and k != txid]
            assert others == [], f"sell {txid} sent while {others} still open at the venue"
            timeline.append(("add", txid))
        return result

    def cancel(p):
        result = real_cancel(p)
        timeline.append(("cancel", p.get("cl_ord_id"), str(result.get("count"))))
        return result

    venue._p_AddOrder, venue._p_CancelOrder = add, cancel
    probes = _load(INDEPENDENT)
    await probes.probe_unknown_cleanup(venue)
    printed = _json_line(capsys.readouterr().out, "CLEANUP LIVE")
    cleanup_ids = printed["cleanup_orders"]
    assert 1 <= len(cleanup_ids) <= kc.CLEANUP_SLOTS
    adds = [i for i, e in enumerate(timeline) if e[0] == "add" and e[1] in cleanup_ids]
    for earlier, later in zip(adds, adds[1:], strict=False):
        between = timeline[earlier + 1:later]
        assert [e for e in between if e[0] == "cancel" and e[2] == "1"], f"no confirmed cancel between {timeline[earlier]} and {timeline[later]}"
    assert printed["open_orders"] == [] and [k for k, o in venue.orders.items() if o["status"] == "open"] == []
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery"
    assert state["residual_inventory"] == {"asset": "BTC", "quantity": str(RUN_RESIDUAL), "status": "open"}
    assert venue.balances["XXBT"] == D("0.01") + RUN_RESIDUAL  # the account's own 0.01 BTC was never touched
    _export(venue, "ext01_probe_unknown_cleanup")


# ------------------------------------------------------------------ EXT-04
def test_final_reconciliation_probe_fails_only_at_its_defect_assertion(monkeypatch, capsys, tmp_path):
    import asyncio

    monkeypatch.setenv("VG_ACCOUNT_LOCK_DIR", str(tmp_path / "locks"))  # restored afterwards; the probe overwrites it
    monkeypatch.setenv("KRAKEN_SIM_API_KEY", API_KEY)
    monkeypatch.setenv("KRAKEN_SIM_API_SECRET", SECRET)
    probe = _load(FINAL)
    with pytest.raises(AssertionError) as exc:
        asyncio.run(probe.main())
    _failed_at_defect_assertion(exc, FINAL, 27)
    printed = _json_line(capsys.readouterr().out, "FINAL RECONCILIATION")
    assert printed["phase"] == "needs-recovery" and printed["ok"] is False
    assert printed["manual"] == "run left needs-recovery: ['final reconciliation failed']"
    assert printed["failed"] == ["run window: activity complete", "run completion gate: every obligation resolved (K252-EXT-02/04)"]
    assert kc._reconcile_run.__name__ == "_reconcile_run" and KrakenSpotClient.account_activity.__name__ == "account_activity"  # restored


async def _incomplete_final_run(venue, monkeypatch) -> None:
    """The final-reconciliation probe's injection (incomplete history during _reconcile_run only)."""
    real_reconcile, real_activity = kc._reconcile_run, KrakenSpotClient.account_activity

    async def incomplete(self, start, end):
        return replace(await real_activity(self, start, end), complete=False, incomplete_reason="injected final history gap")

    async def final(*a, **kw):
        monkeypatch.setattr(KrakenSpotClient, "account_activity", incomplete)
        try:
            return await real_reconcile(*a, **kw)
        finally:
            monkeypatch.setattr(KrakenSpotClient, "account_activity", real_activity)

    monkeypatch.setattr(kc, "_reconcile_run", final)
    report = await _run(_args(venue, "--live", "--confirm-live", *LIMITS))
    monkeypatch.setattr(kc, "_reconcile_run", real_reconcile)
    assert not report.ok
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and state["reconciliation"] == "failed"
    assert state["unresolved"] == ["final reconciliation failed"]


async def test_final_reconciliation_failure_then_recovery_on_complete_evidence(venue, monkeypatch):
    """E253-03: the refusal-and-recovery sequence, asserted."""
    await _incomplete_final_run(venue, monkeypatch)
    recovered = await _run(_args(venue, "--recover", "--confirm-live"))
    assert recovered.ok, _failed(recovered)
    window = [c for c in recovered.checks if c["check"] == "recovery: run window reconciled from the venue record (K252-EXT-04)"]
    assert len(window) == 1 and window[0]["ok"] and window[0]["problems"] == []
    state = _run_phase(venue)
    assert state["phase"] == "recovered" and state["reconciliation"] == "passed" and "unresolved" not in state
    assert state["residual_inventory"]["status"] in ("zero", "dust")
    _export(venue, "ext04_final_reconciliation_recovered")


async def test_final_reconciliation_failure_is_not_cleared_while_history_stays_incomplete(venue, monkeypatch):
    """Negative control: recovery on still-incomplete history concludes nothing."""
    await _incomplete_final_run(venue, monkeypatch)
    real_activity = KrakenSpotClient.account_activity

    async def incomplete(self, start, end):
        return replace(await real_activity(self, start, end), complete=False, incomplete_reason="history still unavailable")

    monkeypatch.setattr(KrakenSpotClient, "account_activity", incomplete)
    again = await _run(_args(venue, "--recover", "--confirm-live"))
    assert not again.ok
    state = _run_phase(venue)
    assert state["phase"] == "needs-recovery" and state["reconciliation"] == "failed"
    assert state["residual_inventory"]["status"] == "unknown"  # not "zero": the record could not be read
    _export(venue, "ext04_final_reconciliation_still_incomplete")
