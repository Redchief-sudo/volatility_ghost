"""IA-EXT-11: VOID is decided only by the disposition resolver. No venue
answer, generic state transition or direct status assignment can produce it.

IA-EXT-12: the venue's complete order history, terminal records included, is
part of the evidence. An order the venue accepted and then cancelled is
CANCELED, never VOID, even when a point lookup says "not found".
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.exchange.base import LiveOrderResult
from execution.order_state import ManagedOrder, VoidAuthorization, InvalidTransition
from persistence.ledger import LedgerIntegrityError
from tests.integration.test_phase1a_disposition import _ambiguous_exit, _past_deadline, _verdict
from tests.integration.test_venue_stops import Harness
from decimal import Decimal

D = Decimal
REPO = Path(__file__).resolve().parents[2]


# ------------------------------------------------------------- IA-EXT-11
async def test_venue_answer_claiming_void_is_refused_before_finality(tmp_path, monkeypatch):
    """Auditor's probe: an adapter reports VOID for an ambiguous order before
    the finality deadline."""
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    verdict = await _verdict(h, exit_)
    assert not verdict.void and verdict.awaiting_finality  # the resolver does not permit VOID

    async def says_void(symbol, cid):
        return LiveOrderResult(OrderStatus.VOID, cid, reason="adapter normalized an unexpected venue status")

    monkeypatch.setattr(h.rt.venue, "get_order", says_void)
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN
    [stored] = [o for o in h.rt.ledger.load_orders() if o.client_order_id == exit_.client_order_id]
    assert stored.status is OrderStatus.UNKNOWN
    assert h.rt.kill_switch.engaged  # protocol violation halts


async def test_venue_state_sink_cannot_void(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    await h.rt.orders.apply_venue_state(LiveOrderResult(OrderStatus.VOID, exit_.client_order_id))
    assert exit_.status is OrderStatus.UNKNOWN


def _order(status=OrderStatus.UNKNOWN) -> ManagedOrder:
    o = ManagedOrder("vg-x", "BTCUSDT", OrderSide.BUY, OrderType.LIMIT, D("1"), "open_long", limit_price=D("100"), time_in_force=TimeInForce.GTC)
    o.status = status
    return o


def test_transition_to_void_requires_the_resolvers_authorization():
    order = _order()
    with pytest.raises(InvalidTransition, match="disposition resolver"):
        order.transition(OrderStatus.VOID)
    with pytest.raises(InvalidTransition, match="only the disposition resolver"):
        VoidAuthorization.issue("vg-x", {"digest": "d"}, seal=object())  # forged seal
    from execution.order_state import _VOID_SEAL

    other = VoidAuthorization.issue("vg-other", {"digest": "d"}, seal=_VOID_SEAL)
    with pytest.raises(InvalidTransition):
        order.transition(OrderStatus.VOID, authorization=other)  # issued for a different order
    pending = _order(OrderStatus.PENDING)
    with pytest.raises(InvalidTransition):
        pending.transition(OrderStatus.VOID)  # every pre-acknowledgement state, not just UNKNOWN


async def test_ledger_refuses_a_void_written_by_assignment(tmp_path, monkeypatch):
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    exit_.status = OrderStatus.VOID  # bypassing transition() entirely
    with pytest.raises(LedgerIntegrityError, match="VOID without the disposition resolver's evidence"):
        h.rt.ledger.upsert_order(exit_, {"event": "venue_state"})


def test_every_void_reference_in_production_code_is_accounted_for():
    """Static inventory of the entry points (IA-EXT-11): ``OrderStatus.VOID``
    may be *produced* only by the resolver's authorized transition in
    OrderManager.reconcile_open_orders. Every other reference must be a
    comparison, guard or state-machine table entry listed here. A new
    reference fails this test until it is reviewed."""
    allowed = {
        ("core/constants.py", None),
        ("execution/order_state.py", "_ALLOWED"),  # state-machine table
        ("execution/order_state.py", "transition"),  # the guard itself
        ("execution/order_manager.py", "apply_venue_state"),  # rejection at the venue boundary
        ("execution/order_manager.py", "reconcile_open_orders"),  # the authorized transition
        # comparison (Rev.2.5.3, K252-EXT-07): a resolver-proven VOID is accepted as the evidence that
        # concludes an earlier owner's dispatch on takeover; it never produces VOID
        ("execution/order_manager.py", "reconcile_dispatch_journal"),
        ("persistence/ledger.py", "_guard_void"),
        ("persistence/ledger.py", "begin_dispatch"),  # refusal: a VOID order cannot be submitted
        ("execution/disposition.py", "order_history_problems"),  # comparison: a ledger VOID the venue has a record of
        ("persistence/ledger.py", "upsert_order"),  # financial-event notification for a persisted VOID
    }
    found = set()
    for path in REPO.glob("**/*.py"):
        rel = path.relative_to(REPO).as_posix()
        if rel.startswith(("tests/", ".venv/")) or "/site-packages/" in rel:
            continue
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            for fn in [n for n in ast.walk(node) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))] if isinstance(node, ast.Module) else []:
                for sub in ast.walk(fn):
                    if isinstance(sub, ast.Attribute) and sub.attr == "VOID" and isinstance(sub.value, ast.Name) and sub.value.id == "OrderStatus":
                        found.add((rel, fn.name))
            if isinstance(node, ast.Module):
                for stmt in node.body:
                    if isinstance(stmt, (ast.Assign, ast.AnnAssign)):
                        for sub in ast.walk(stmt):
                            if isinstance(sub, ast.Attribute) and sub.attr == "VOID" and getattr(sub.value, "id", None) == "OrderStatus":
                                target = stmt.targets[0] if isinstance(stmt, ast.Assign) else stmt.target
                                found.add((rel, getattr(target, "id", None)))
    assert ("execution/order_manager.py", "reconcile_open_orders") in found and ("persistence/ledger.py", "_guard_void") in found  # the scan sees them
    unexpected = {f for f in found if f not in allowed and f[0] != "core/constants.py"}
    assert not unexpected, f"new code paths reference OrderStatus.VOID: {sorted(unexpected)}"


def test_authorized_transition_is_the_only_void_producer():
    source = (REPO / "execution/order_manager.py").read_text()
    tree = ast.parse(source)
    producers = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "transition" and node.args:
            arg = node.args[0]
            if isinstance(arg, ast.Attribute) and arg.attr == "VOID":
                producers.append({kw.arg for kw in node.keywords})
    assert producers == [{"reason", "at", "authorization"}]


# ------------------------------------------------------------- IA-EXT-12
async def _accepted_then_cancelled_with_lost_response(h: Harness, monkeypatch):
    await h.open_long()
    real = h.rt.venue.place_limit_order

    async def accepted_but_lost(*a, **k):
        await real(*a, **k)  # the venue accepts it...
        raise TimeoutError("injected: response lost")  # ...but the answer never arrives

    monkeypatch.setattr(h.rt.venue, "place_limit_order", accepted_but_lost)
    order = await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("0.1"), order_type=OrderType.LIMIT,
                                     limit_price=D("50.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    monkeypatch.undo()
    assert order.status is OrderStatus.UNKNOWN
    await h.rt.venue.cancel_order("BTCUSDT", order.client_order_id)  # the venue later cancels it
    _past_deadline(h, order)

    async def not_found(symbol, cid):
        return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")

    monkeypatch.setattr(h.rt.venue, "get_order", not_found)  # the point lookup cannot see it
    return order


async def test_accepted_then_cancelled_order_is_canceled_not_void(tmp_path, monkeypatch):
    """Auditor's probe for IA-EXT-12."""
    h = Harness(tmp_path)
    order = await _accepted_then_cancelled_with_lost_response(h, monkeypatch)
    verdict = await _verdict(h, order)
    assert not verdict.void, "resolver permitted VOID for an order the venue accepted and cancelled"
    assert verdict.venue_record is not None and verdict.venue_record.status is OrderStatus.CANCELED
    await h.rt.orders.reconcile_open_orders()
    assert order.status is OrderStatus.CANCELED
    [stored] = [o for o in h.rt.ledger.load_orders() if o.client_order_id == order.client_order_id]
    assert stored.status is OrderStatus.CANCELED


async def test_void_refused_without_complete_order_history(tmp_path, monkeypatch):
    from dataclasses import replace

    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    real = h.rt.venue.account_activity

    async def without_orders(start, end):
        return replace(await real(start, end), order_history=(), order_history_complete=False)

    monkeypatch.setattr(h.rt.venue, "account_activity", without_orders)
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("order history incomplete" in r for r in verdict.reasons)


async def test_void_refused_by_venues_without_order_history(tmp_path, monkeypatch):
    from dataclasses import replace

    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    caps = h.rt.venue.capabilities()
    monkeypatch.setattr(h.rt.venue, "capabilities", lambda: replace(caps, order_history_audit=False))
    verdict = await _verdict(h, exit_)
    assert not verdict.void and any("no complete order history" in r for r in verdict.reasons)


async def test_request_rejected_at_intake_is_in_order_history(tmp_path, monkeypatch):
    """A request the venue received and rejected is a disposition on record,
    persisted across venue restarts."""
    h = Harness(tmp_path)
    await h.open_long()
    t0 = h.clock.now()
    result = await h.rt.venue.place_limit_order("BTCUSDT", "buy", "0.0000001", "100", "vg-tiny")  # below minimum
    assert result.status is OrderStatus.REJECTED
    history = h.rt.venue.order_history(t0, h.clock.now())
    assert [r.status for r in history if r.client_order_id == "vg-tiny"] == [OrderStatus.REJECTED]
    h.rt.venue.load()
    assert [r.status for r in h.rt.venue.order_history(t0, h.clock.now()) if r.client_order_id == "vg-tiny"] == [OrderStatus.REJECTED]


async def test_genuinely_lost_request_still_voids(tmp_path, monkeypatch):
    """Control: a request that never reached the venue has no history record;
    the resolver's VOID still works, through its sealed authorization."""
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    _past_deadline(h, exit_)
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.VOID and exit_.void_evidence and exit_.void_evidence["digest"]
    [stored] = [o for o in h.rt.ledger.load_orders() if o.client_order_id == exit_.client_order_id]
    assert stored.status is OrderStatus.VOID


# ---------------------------------------------- re-review (R7-F1, F11, F12)
async def test_point_lookup_terminal_status_without_venue_record_is_refused(tmp_path, monkeypatch):
    """R7-F1: a lost request (never reached the venue); before finality the
    adapter answers CANCELED. Without the venue's record of the order, no
    terminal status is applied - VOID under another name is refused too."""
    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)
    real_get = h.rt.venue.get_order

    async def says_cancelled(symbol, cid):
        if cid == exit_.client_order_id:
            return LiveOrderResult(OrderStatus.CANCELED, cid, reason="mis-normalised", filled_quantity=D("0"))
        return await real_get(symbol, cid)

    monkeypatch.setattr(h.rt.venue, "get_order", says_cancelled)
    await h.rt.orders.reconcile_open_orders()
    assert exit_.status is OrderStatus.UNKNOWN and h.rt.kill_switch.engaged


async def test_reconciliation_requires_venue_record_of_every_concluded_sent_order(tmp_path, monkeypatch):
    """R7-F1 (consistency direction ledger -> venue)."""
    from dataclasses import replace

    h = Harness(tmp_path)
    await h.open_long()
    assert (await h.rt.full_reconciliation())["ok"]
    entry = [o for o in h.rt.orders.orders.values() if o.intent == "open_long"][0]
    real = h.rt.venue.account_activity

    async def forgetful(start, end):
        a = await real(start, end)
        return replace(a, order_history=tuple(o for o in a.order_history if o.client_order_id != entry.client_order_id))

    monkeypatch.setattr(h.rt.venue, "account_activity", forgetful)
    full = await h.rt.full_reconciliation()
    assert not full["ok"] and any("venue has no record" in p for p in full["problems"]), full["problems"]


async def test_acknowledged_order_cancelled_at_venue_resolves_from_history(tmp_path, monkeypatch):
    """R7-F11: state push lost, point lookup says not found: the venue's
    history record (CANCELED) resolves it."""
    h = Harness(tmp_path)
    await h.open_long()
    order = await h.rt.orders.submit(symbol="BTCUSDT", side=OrderSide.BUY, quantity=D("0.1"), order_type=OrderType.LIMIT,
                                     limit_price=D("50.00"), time_in_force=TimeInForce.GTC, intent="open_long")
    assert order.status is OrderStatus.ACCEPTED
    h.rt.venue.state_sink = None
    await h.rt.venue.cancel_order("BTCUSDT", order.client_order_id)

    async def not_found(symbol, cid):
        return LiveOrderResult(OrderStatus.UNKNOWN, cid, reason="order_not_found")

    monkeypatch.setattr(h.rt.venue, "get_order", not_found)
    await h.rt.orders.reconcile_open_orders()
    assert order.status is OrderStatus.CANCELED and order.client_order_id not in h.rt.orders.unresolved


async def test_ledger_refuses_void_with_forged_authorization_before_finality(tmp_path, monkeypatch):
    """R7-F12: even code that reaches the seal cannot persist a VOID whose
    evidence was not taken after the journaled request deadline."""
    from execution.order_state import _VOID_SEAL

    h = Harness(tmp_path)
    exit_ = await _ambiguous_exit(h, monkeypatch)  # before finality
    deadline = h.rt.ledger.last_dispatch(exit_.client_order_id)["expires_at"]
    forged = {"digest": "x", "deadline": deadline.isoformat(), "window": [deadline.isoformat(), h.clock.now().isoformat()]}
    exit_.transition(OrderStatus.VOID, authorization=VoidAuthorization.issue(exit_.client_order_id, forged, seal=_VOID_SEAL))
    with pytest.raises(LedgerIntegrityError, match="before finality|not covering"):
        h.rt.ledger.upsert_order(exit_, {"event": "forged"})
    exit_.void_evidence = {"digest": "x"}
    with pytest.raises(LedgerIntegrityError, match="window and deadline"):
        h.rt.ledger.upsert_order(exit_, {"event": "forged"})


async def test_void_order_cannot_be_journaled(tmp_path):
    """R7-F12: begin_dispatch persists no VOID."""
    h = Harness(tmp_path)
    await h.rt.restore()
    o = ManagedOrder("vg-forged", "BTCUSDT", OrderSide.BUY, OrderType.LIMIT, D("1"), "open_long", limit_price=D("100"),
                     time_in_force=TimeInForce.GTC, status=OrderStatus.VOID)
    auth = h.rt.orders.fence.authorize()
    with pytest.raises(LedgerIntegrityError, match="cannot be submitted"):
        h.rt.ledger.begin_dispatch("submit", o, token=auth.token, expires_at=auth.expires_at)
