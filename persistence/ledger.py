from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
import threading
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from core.constants import OrderSide, OrderStatus, OrderType, TimeInForce
from execution.order_state import Fill, ManagedOrder
from risk.limits import RiskLimitState

SCHEMA_VERSION = 5
_OPTIONAL_COLUMNS: dict[str, tuple[str, ...]] = {"fills": ("cost",)}  # added in v5

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deposits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    amount TEXT NOT NULL,
    reason TEXT NOT NULL,
    ts TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    quantity TEXT NOT NULL,
    limit_price TEXT,
    trigger_price TEXT,
    time_in_force TEXT NOT NULL,
    intent TEXT NOT NULL,
    strategy TEXT,
    status TEXT NOT NULL,
    filled_quantity TEXT NOT NULL,
    average_price TEXT,
    fee TEXT NOT NULL,
    fee_asset TEXT,
    exchange_order_id TEXT,
    reason TEXT,
    stop_loss TEXT,
    take_profit TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE TABLE IF NOT EXISTS order_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_order_id TEXT NOT NULL,
    ts TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_order_events_cid ON order_events(client_order_id);
CREATE TABLE IF NOT EXISTS fills (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    fill_id TEXT NOT NULL UNIQUE,
    client_order_id TEXT NOT NULL REFERENCES orders(client_order_id),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity TEXT NOT NULL,
    price TEXT NOT NULL,
    fee TEXT NOT NULL,
    fee_asset TEXT NOT NULL,
    liquidity TEXT NOT NULL,
    ts TEXT NOT NULL,
    cost TEXT
);
CREATE INDEX IF NOT EXISTS idx_fills_symbol ON fills(symbol);
CREATE TABLE IF NOT EXISTS protections (
    symbol TEXT PRIMARY KEY,
    stop_loss TEXT,
    take_profit TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kill_switch (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    engaged INTEGER NOT NULL,
    reason TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS risk_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    peak_equity TEXT NOT NULL,
    day TEXT NOT NULL,
    day_start_equity TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS liquidations (
    symbol TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    since TEXT NOT NULL,
    escalated INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sim_orders (
    client_order_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_chain (
    seq INTEGER PRIMARY KEY,
    ts TEXT NOT NULL,
    kind TEXT NOT NULL,
    ref TEXT NOT NULL,
    digest TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_kind_ref ON audit_chain(kind, ref);
CREATE TABLE IF NOT EXISTS bindings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ownership (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL,
    token INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    lease_expires_at TEXT NOT NULL,
    released INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dispatch_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dispatch_id TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    action TEXT NOT NULL,
    phase TEXT NOT NULL,
    token INTEGER NOT NULL,
    expires_at TEXT,
    ts TEXT NOT NULL,
    detail TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dispatch_cid ON dispatch_events(client_order_id);
CREATE INDEX IF NOT EXISTS idx_dispatch_id ON dispatch_events(dispatch_id);
CREATE TABLE IF NOT EXISTS equity_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    equity TEXT NOT NULL,
    detail TEXT NOT NULL
);
"""


# Tables covered by the audit chain and their key column.
APPEND_ONLY = {"deposits": "id", "order_events": "id", "fills": "fill_id", "equity_snapshots": "id", "dispatch_events": "id"}
MUTABLE = {
    "orders": "client_order_id",
    "protections": "symbol",
    "kill_switch": "id",
    "risk_state": "id",
    "liquidations": "symbol",
    "sim_orders": "client_order_id",
    "bindings": "key",
}
GENESIS = "0" * 64


class LedgerIntegrityError(RuntimeError):
    """Raised when the ledger cannot be opened safely (schema or chain mode)."""


class OwnershipError(RuntimeError):
    """Base class for single-writer ownership failures (VG-10)."""


class OwnershipConflict(OwnershipError):
    """Another process holds an unexpired lease on this ledger."""


_WRITE_LOCK_HELD = "ledger write lock held by another process (an owner suspended mid-transaction?)"


class Fenced(OwnershipError):
    """This process's fencing token is no longer current: it must not write
    the ledger or dispatch to a venue."""


class LeaseExpired(Fenced):
    """This process's lease ran out. Even though no one else may have taken
    over, it must not write or renew: it has to reacquire ownership (a new
    token, after the takeover wait) and reconcile, i.e. restart."""


class DispatchRefused(OwnershipError):
    """This owner may not dispatch right now (takeover not ready, previous
    owner's requests not yet reconciled, lease too short). Ownership is not
    lost; the request is refused and nothing is sent."""


FinancialListener = Callable[[str, str], None]

# Events whose commit must be followed by an externally acknowledged
# checkpoint (VG-16). See persistence/checkpoint.py.
FINANCIAL_EVENTS = frozenset({"fill", "deposit", "void", "kill_switch", "liquidation", "ownership"})


def _canonical(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _dec(value: str | None) -> Decimal | None:
    return Decimal(value) if value is not None else None


def _s(value: Decimal | None) -> str | None:
    return str(value) if value is not None else None


class Ledger:
    """Durable, append-only trading ledger (SQLite WAL, synchronous=FULL).

    Every state change is committed before the call returns, so a crash at
    any point leaves a consistent ledger. Fills are unique by ``fill_id``;
    re-applying one is a no-op. Balances and positions are never stored;
    they are rebuilt from ``deposits`` + ``fills``.
    """

    def __init__(self, path: str | Path, *, now: Any = None, hmac_key: str | bytes | None = None):
        """``hmac_key`` (or env ``VG_LEDGER_HMAC_KEY``) keys the audit chain.

        Without a key the chain is plain SHA-256: it detects edits made with
        ordinary tools but an attacker with write access could recompute it.
        With a key kept outside the database, rewriting history also
        requires the key. The mode is fixed when the ledger is created.
        """
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or (lambda: datetime.now(timezone.utc))
        key = hmac_key if hmac_key is not None else os.getenv("VG_LEDGER_HMAC_KEY") or None
        self._key = key.encode() if isinstance(key, str) else key
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        # Single-writer fencing (VG-10): once ownership is acquired every write
        # transaction verifies this token is still the current one.
        self._fence_token: int | None = None
        self._financial_listeners: list[FinancialListener] = []
        try:
            self._migrate_or_create()
        except sqlite3.OperationalError as exc:
            self._conn.close()
            if "locked" not in str(exc):
                raise
            raise OwnershipConflict(f"{_WRITE_LOCK_HELD}: cannot open the ledger") from exc

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Write transaction. When ownership is held, the fencing token is
        checked inside the transaction (after the write lock is taken), so a
        stale owner can never commit, even after it wakes from a suspension."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute("SELECT token, owner_id, lease_expires_at, released FROM ownership WHERE id=1").fetchone()
                if self._fence_token is not None:
                    if row is None or row["token"] != self._fence_token:
                        current = row["token"] if row else None
                        raise Fenced(f"fencing token {self._fence_token} superseded by {current}")
                    if row["released"] or _dt(row["lease_expires_at"]) <= self._now():
                        raise LeaseExpired(f"lease of token {self._fence_token} expired at {row['lease_expires_at']}; reacquire ownership")
                elif row is not None and not row["released"] and _dt(row["lease_expires_at"]) > self._now():
                    # Single writer: while another process owns the ledger,
                    # a process that has not acquired ownership cannot write.
                    raise Fenced(f"ledger is owned by {row['owner_id']} until {row['lease_expires_at']}; acquire ownership to write")
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            self._conn.execute("COMMIT")

    @contextmanager
    def _unfenced_transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            self._conn.execute("COMMIT")

    # ------------------------------------------------------ financial hooks
    def add_financial_listener(self, listener: FinancialListener) -> None:
        """``listener(kind, ref)`` runs after a financial event commits."""
        self._financial_listeners.append(listener)

    def _financial(self, kind: str, ref: str) -> None:
        for listener in self._financial_listeners:
            listener(kind, ref)

    # ---------------------------------------------------------------- schema
    def _migrate_or_create(self) -> None:
        with self._lock:
            has_meta = self._conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone()
            version = None
            if has_meta:
                row = self._conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
                version = int(row["value"]) if row else None
        if version is not None and version > SCHEMA_VERSION:
            raise LedgerIntegrityError(f"ledger schema {version} is newer than code schema {SCHEMA_VERSION}")
        if version == 1:
            self._migrate_v1_to_v2()
            version = 2
        if version == 2:
            self._migrate_v2_to_v3()
            version = 3
        if version == 3:
            self._migrate_v3_to_v4()
            version = 4
        if version == 4:
            self._migrate_v4_to_v5()
        # executescript manages its own commit, so it runs outside transaction().
        self._conn.executescript(_SCHEMA)
        with self._unfenced_transaction() as conn:
            if conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone() is None:
                conn.execute("INSERT INTO meta(key, value) VALUES('schema_version', ?)", (str(SCHEMA_VERSION),))
                conn.execute("INSERT INTO meta(key, value) VALUES('chain_mode', ?)", (self._mode,))
                identity = uuid.uuid4().hex
                self._append_chain(conn, "genesis", "ledger", {"schema": SCHEMA_VERSION, "mode": self._mode, "ledger_id": identity})
                self._bind(conn, "ledger_id", identity)
        stored_mode = self.get_meta("chain_mode")
        if stored_mode != self._mode:
            raise LedgerIntegrityError(
                f"ledger chain mode is {stored_mode!r} but this process is configured for {self._mode!r}"
                " (set or unset VG_LEDGER_HMAC_KEY to match the ledger)"
            )

    @property
    def _mode(self) -> str:
        return "hmac-sha256" if self._key else "sha256"

    def _migrate_v1_to_v2(self) -> None:
        """Add trigger_price and the audit chain; chain all existing rows."""
        self._conn.executescript(_SCHEMA)  # creates audit_chain (IF NOT EXISTS)
        with self._unfenced_transaction() as conn:
            columns = {r["name"] for r in conn.execute("PRAGMA table_info(orders)")}
            if "trigger_price" not in columns:
                conn.execute("ALTER TABLE orders ADD COLUMN trigger_price TEXT")
            conn.execute("INSERT INTO meta(key, value) VALUES('chain_mode', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (self._mode,))
            self._append_chain(conn, "migration", "v1->v2", {"from": 1, "to": 2, "mode": self._mode})
            for table, key in {**APPEND_ONLY, **MUTABLE}.items():
                for row in conn.execute(f"SELECT {key} FROM {table} ORDER BY rowid").fetchall():
                    self._chain_row(conn, table, key, row[key])
            conn.execute("UPDATE meta SET value='2' WHERE key='schema_version'")

    def _migrate_v2_to_v3(self) -> None:
        """Add durable liquidation obligations and paper-venue order state."""
        self._conn.executescript(_SCHEMA)
        with self._unfenced_transaction() as conn:
            self._append_chain(conn, "migration", "v2->v3", {"from": 2, "to": 3})
            conn.execute("UPDATE meta SET value='3' WHERE key='schema_version'")

    def _migrate_v4_to_v5(self) -> None:
        """Add the venue-reported fill cost (Kraken rounds a trade's quote
        amount to its cost decimals; balances move by that amount)."""
        with self._unfenced_transaction() as conn:
            columns = {r["name"] for r in conn.execute("PRAGMA table_info(fills)")}
            if "cost" not in columns:
                conn.execute("ALTER TABLE fills ADD COLUMN cost TEXT")
            self._append_chain(conn, "migration", "v4->v5", {"from": 4, "to": 5})
            conn.execute("UPDATE meta SET value='5' WHERE key='schema_version'")

    def _migrate_v3_to_v4(self) -> None:
        """Add ownership fencing, the dispatch journal and a ledger identity."""
        self._conn.executescript(_SCHEMA)
        with self._unfenced_transaction() as conn:
            identity = uuid.uuid4().hex
            self._append_chain(conn, "migration", "v3->v4", {"from": 3, "to": 4, "ledger_id": identity})
            self._bind(conn, "ledger_id", identity)
            conn.execute("UPDATE meta SET value='4' WHERE key='schema_version'")

    # -------------------------------------------------------------- bindings
    # Facts that tie this ledger to external evidence (its identity, its paper
    # venue store, the last external checkpoint it saw). Kept in a chained
    # table, not ``meta``: editing or deleting one fails chain verification.
    def _bind(self, conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute("INSERT INTO bindings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
        self._chain_row(conn, "bindings", "key", key)

    def binding(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM bindings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def set_binding(self, key: str, value: str) -> None:
        with self.transaction() as conn:
            self._bind(conn, key, value)

    # ------------------------------------------------------ fill conflicts
    def record_fill_conflict(self, fill_id: str, evidence: dict[str, Any]) -> None:
        """Durably record contradictory venue deliveries for one fill id (a
        chained binding: deleting it is detected). Never cleared by code: the
        investigation's outcome must come through venue evidence and review."""
        key = f"fill_conflict:{fill_id}"
        with self.transaction() as conn:
            row = conn.execute("SELECT value FROM bindings WHERE key=?", (key,)).fetchone()
            record: dict[str, Any] = json.loads(row["value"]) if row else {"fill_id": fill_id, "deliveries": []}
            if record.get("concluded"):
                # Reopened by a new contradiction: the earlier conclusion stays on record.
                record.setdefault("earlier_conclusions", []).append(record.pop("concluded"))
            record["deliveries"].append(evidence)
            self._bind(conn, key, json.dumps(record, sort_keys=True))

    def conclude_fill_conflict(self, fill: Fill, conclusion: dict[str, Any], *, order: ManagedOrder | None = None) -> bool:
        """Close a recorded conflict on authoritative venue evidence (the
        conclusion carries it; ``fill`` is the venue's settled record). The
        deliveries stay on record. Returns True if the fill was booked here.

        One transaction (R255-03): the conclusion is written only together
        with the booked fill. If the fill is already booked its terms must be
        exactly the venue's; otherwise it is booked here with ``order`` (the
        order state it produces). On any failure, or a crash at any point,
        neither is written and the conflict stays open."""
        fill_id = fill.fill_id
        key = f"fill_conflict:{fill_id}"
        with self.transaction() as conn:
            booking = conn.execute("SELECT 1 FROM fills WHERE fill_id=?", (fill_id,)).fetchone() is None
            if booking:
                if order is None:
                    raise LedgerIntegrityError(f"conflict for fill {fill_id} cannot be concluded: the fill is not booked")
                self._insert_fill(conn, order, fill)
            booked = self._fill_row(conn.execute("SELECT * FROM fills WHERE fill_id=?", (fill_id,)).fetchone())
            if booked.terms() != fill.terms():
                raise LedgerIntegrityError(f"conflict for fill {fill_id} cannot be concluded: the booked fill differs {booked.differences(fill)}")
            row = conn.execute("SELECT value FROM bindings WHERE key=?", (key,)).fetchone()
            if row is None:
                raise LedgerIntegrityError(f"no recorded conflict for fill {fill_id}")
            record = json.loads(row["value"])
            if record.get("concluded"):
                if not booking:
                    raise LedgerIntegrityError(f"conflict for fill {fill_id} already concluded")
                # Concluded by Rev.2.5.5 or earlier without its fill: that conclusion never held.
                record.setdefault("earlier_conclusions", []).append(record.pop("concluded"))
            record["concluded"] = conclusion
            self._bind(conn, key, json.dumps(record, sort_keys=True))
        if booking:
            self._financial("fill", fill_id)
        return booking

    def fill_conflicts(self, *, include_concluded: bool = False) -> dict[str, list[dict[str, Any]]]:
        """Recorded fill conflicts (open ones unless ``include_concluded``).
        A conclusion counts only while its fill is booked: one recorded
        without it (Rev.2.5.5 and earlier could, R255-03) is still open."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT value, EXISTS(SELECT 1 FROM fills WHERE fill_id = substr(key, length('fill_conflict:') + 1)) AS booked"
                " FROM bindings WHERE key LIKE 'fill_conflict:%' ORDER BY key").fetchall()
        records = [(json.loads(r["value"]), r["booked"]) for r in rows]
        return {r["fill_id"]: r["deliveries"] for r, booked in records if include_concluded or not (r.get("concluded") and booked)}

    # ------------------------------------------- order identity conflicts
    def record_identity_conflict(self, client_order_id: str, evidence: dict[str, Any]) -> None:
        """Durably record venue evidence that contradicts an order's
        established exchange identity (K252-EXT-03). A chained binding, never
        cleared by code: an established identity is never replaced."""
        key = f"identity_conflict:{client_order_id}"
        with self.transaction() as conn:
            row = conn.execute("SELECT value FROM bindings WHERE key=?", (key,)).fetchone()
            record: dict[str, Any] = json.loads(row["value"]) if row else {"client_order_id": client_order_id, "contradictions": []}
            if record.get("concluded"):
                record.setdefault("earlier_conclusions", []).append(record.pop("concluded"))  # reopened
            record["contradictions"].append(evidence)
            self._bind(conn, key, json.dumps(record, sort_keys=True))

    def conclude_identity_conflict(self, client_order_id: str, conclusion: dict[str, Any]) -> None:
        """Close a recorded identity conflict on the venue's complete record
        (the conclusion carries it). The contradictions stay on record; a new
        one reopens it."""
        key = f"identity_conflict:{client_order_id}"
        with self.transaction() as conn:
            row = conn.execute("SELECT value FROM bindings WHERE key=?", (key,)).fetchone()
            if row is None:
                raise LedgerIntegrityError(f"no recorded identity conflict for {client_order_id}")
            record = json.loads(row["value"])
            if record.get("concluded"):
                raise LedgerIntegrityError(f"identity conflict for {client_order_id} already concluded")
            record["concluded"] = conclusion
            self._bind(conn, key, json.dumps(record, sort_keys=True))

    def identity_conflicts(self, *, include_concluded: bool = False) -> dict[str, list[dict[str, Any]]]:
        """Recorded identity conflicts (open ones unless ``include_concluded``)."""
        with self._lock:
            rows = self._conn.execute("SELECT value FROM bindings WHERE key LIKE 'identity_conflict:%' ORDER BY key").fetchall()
        records = [json.loads(r["value"]) for r in rows]
        return {r["client_order_id"]: r["contradictions"] for r in records if include_concluded or not r.get("concluded")}

    @property
    def ledger_id(self) -> str:
        value = self.binding("ledger_id")
        if value is None:
            raise LedgerIntegrityError("ledger has no identity binding")
        return value

    def was_migrated_from(self, version: int) -> bool:
        """True if the chain records a migration away from ``version``."""
        with self._lock:
            row = self._conn.execute("SELECT 1 FROM audit_chain WHERE kind='migration' AND ref LIKE ?", (f"v{version}->%",)).fetchone()
        return row is not None

    def assert_owner(self) -> None:
        """Raise ``Fenced`` if this process's token is no longer current."""
        if self._fence_token is None:
            raise Fenced("ownership not held")
        with self._lock:
            row = self._conn.execute("SELECT token, lease_expires_at, released FROM ownership WHERE id=1").fetchone()
        if row is None or row["token"] != self._fence_token:
            raise Fenced(f"fencing token {self._fence_token} superseded by {row['token'] if row else None}")
        if row["released"] or _dt(row["lease_expires_at"]) <= self._now():
            raise LeaseExpired(f"lease of token {self._fence_token} expired at {row['lease_expires_at']}")

    # ---------------------------------------------------------- audit chain
    def _hash(self, prev_hash: str, seq: int, kind: str, ref: str, digest: str) -> str:
        message = f"{prev_hash}|{seq}|{kind}|{ref}|{digest}".encode()
        if self._key:
            return hmac.new(self._key, message, hashlib.sha256).hexdigest()
        return hashlib.sha256(message).hexdigest()

    def _append_chain(self, conn: sqlite3.Connection, kind: str, ref: str, payload: dict[str, Any]) -> None:
        last = conn.execute("SELECT seq, hash FROM audit_chain ORDER BY seq DESC LIMIT 1").fetchone()
        seq = (last["seq"] + 1) if last else 1
        prev_hash = last["hash"] if last else GENESIS
        digest = hashlib.sha256(_canonical(payload)).hexdigest()
        conn.execute(
            "INSERT INTO audit_chain(seq, ts, kind, ref, digest, prev_hash, hash) VALUES(?, ?, ?, ?, ?, ?, ?)",
            (seq, _iso(self._now()), kind, ref, digest, prev_hash, self._hash(prev_hash, seq, kind, ref, digest)),
        )

    @staticmethod
    def _row_payload(conn: sqlite3.Connection, table: str, key: str, value: Any) -> dict[str, Any]:
        row = conn.execute(f"SELECT * FROM {table} WHERE {key}=?", (value,)).fetchone()
        if row is None:
            return {"__deleted__": True}
        # Columns added after a row was chained hash only when set, so rows
        # chained before the column existed verify unchanged.
        optional = _OPTIONAL_COLUMNS.get(table, ())
        return {k: row[k] for k in row.keys() if not (k in optional and row[k] is None)}

    def _chain_row(self, conn: sqlite3.Connection, table: str, key: str, value: Any) -> None:
        self._append_chain(conn, table, str(value), self._row_payload(conn, table, key, value))

    def chain_links(self, after: int, upto: int) -> list[list[Any]]:
        """Chain records ``after < seq <= upto`` as [seq, kind, ref, digest,
        prev_hash, hash]: lets an external signer check that a new head
        extends the last head it anchored."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT seq, kind, ref, digest, prev_hash, hash FROM audit_chain WHERE seq > ? AND seq <= ? ORDER BY seq", (after, upto)
            ).fetchall()
        return [[r["seq"], r["kind"], r["ref"], r["digest"], r["prev_hash"], r["hash"]] for r in rows]

    @property
    def chain_keyed(self) -> bool:
        """True when chain hashes are HMACs (a verifier without the key can
        check linkage only, not recompute them)."""
        return self._key is not None

    def chain_head(self) -> tuple[int, str]:
        with self._lock:
            row = self._conn.execute("SELECT seq, hash FROM audit_chain ORDER BY seq DESC LIMIT 1").fetchone()
        return (row["seq"], row["hash"]) if row else (0, GENESIS)

    def verify_chain(self, *, expect_head: tuple[int, str] | None = None) -> dict[str, Any]:
        """Prove the ledger is unmodified since it was written.

        1. every chain link recomputes and links to its predecessor;
        2. every append-only row matches exactly one chain entry, and every
           chain entry for an append-only table still has its row;
        3. every mutable row's current content matches its latest entry;
        4. optionally, the chain still contains an externally recorded head
           (``expect_head``) - this is what detects truncation of the tail.
        """
        problems: list[str] = []
        with self._lock:
            entries = self._conn.execute("SELECT * FROM audit_chain ORDER BY seq").fetchall()
            prev = GENESIS
            latest: dict[tuple[str, str], str] = {}
            counts: dict[tuple[str, str], int] = {}
            for expected_seq, entry in enumerate(entries, start=1):
                if entry["seq"] != expected_seq:
                    problems.append(f"chain gap or reorder at seq {entry['seq']} (expected {expected_seq})")
                    break
                if entry["prev_hash"] != prev:
                    problems.append(f"chain break at seq {entry['seq']}: prev_hash does not match")
                    break
                if entry["hash"] != self._hash(entry["prev_hash"], entry["seq"], entry["kind"], entry["ref"], entry["digest"]):
                    problems.append(f"chain entry {entry['seq']} hash does not recompute")
                    break
                prev = entry["hash"]
                key = (entry["kind"], entry["ref"])
                latest[key] = entry["digest"]
                counts[key] = counts.get(key, 0) + 1
            if expect_head is not None:
                seq, digest = expect_head
                match = next((e for e in entries if e["seq"] == seq), None)
                if match is None or match["hash"] != digest:
                    problems.append(f"externally anchored head seq {seq} not found or altered (truncation/rewrite)")
            for table, key in APPEND_ONLY.items():
                present = set()
                for row in self._conn.execute(f"SELECT {key} FROM {table}").fetchall():
                    ref = str(row[key])
                    present.add(ref)
                    digest = hashlib.sha256(_canonical(self._row_payload(self._conn, table, key, row[key]))).hexdigest()
                    if counts.get((table, ref), 0) != 1:
                        problems.append(f"{table}[{ref}] has {counts.get((table, ref), 0)} chain entries (expected 1)")
                    elif latest[(table, ref)] != digest:
                        problems.append(f"{table}[{ref}] content differs from its audit record")
                for (kind, ref) in counts:
                    if kind == table and ref not in present:
                        problems.append(f"{table}[{ref}] was deleted after being recorded")
            deleted = hashlib.sha256(_canonical({"__deleted__": True})).hexdigest()
            for table, key in MUTABLE.items():
                present = set()
                for row in self._conn.execute(f"SELECT {key} FROM {table}").fetchall():
                    ref = str(row[key])
                    present.add(ref)
                    digest = hashlib.sha256(_canonical(self._row_payload(self._conn, table, key, row[key]))).hexdigest()
                    if latest.get((table, ref)) != digest:
                        problems.append(f"{table}[{ref}] current content differs from its latest audit record")
                for (kind, ref), digest in latest.items():
                    if kind == table and ref not in present and digest != deleted:
                        problems.append(f"{table}[{ref}] was deleted without an audit record")
        head = (entries[-1]["seq"], entries[-1]["hash"]) if entries else (0, GENESIS)
        return {"ok": not problems, "problems": problems, "entries": len(entries), "head": {"seq": head[0], "hash": head[1]}, "mode": self._mode}

    # ------------------------------------------------------------- meta/cash
    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self.transaction() as conn:
            conn.execute("INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))

    def seed_deposit_once(self, asset: str, amount: Decimal, reason: str = "initial paper capital") -> bool:
        """Record the initial capital exactly once for the lifetime of the ledger."""
        with self.transaction() as conn:
            if conn.execute("SELECT value FROM meta WHERE key='seeded'").fetchone():
                return False
            cursor = conn.execute(
                "INSERT INTO deposits(asset, amount, reason, ts) VALUES(?, ?, ?, ?)",
                (asset.upper(), str(amount), reason, _iso(self._now())),
            )
            self._chain_row(conn, "deposits", "id", cursor.lastrowid)
            conn.execute("INSERT INTO meta(key, value) VALUES('seeded', ?)", (_iso(self._now()),))
        self._financial("deposit", str(cursor.lastrowid))
        return True

    def deposits(self) -> list[tuple[str, Decimal]]:
        with self._lock:
            rows = self._conn.execute("SELECT asset, amount FROM deposits ORDER BY id").fetchall()
        return [(row["asset"], Decimal(row["amount"])) for row in rows]

    def deposit_records(self) -> list[dict[str, Any]]:
        """Deposits with their ledger id: a venue deposit is attributable only
        to a ledger deposit with the same reference (``ledger-deposit-<id>``)."""
        with self._lock:
            rows = self._conn.execute("SELECT id, asset, amount, reason, ts FROM deposits ORDER BY id").fetchall()
        return [{"id": r["id"], "asset": r["asset"], "amount": Decimal(r["amount"]), "reason": r["reason"], "ts": _dt(r["ts"]), "reference": f"ledger-deposit-{r['id']}"} for r in rows]

    # ---------------------------------------------------------------- orders
    def upsert_order(self, order: ManagedOrder, detail: dict[str, Any] | None = None) -> None:
        with self.transaction() as conn:
            self._guard_void(conn, order)
            self._upsert(conn, order)
            self._chain_row(conn, "orders", "client_order_id", order.client_order_id)
            cursor = conn.execute(
                "INSERT INTO order_events(client_order_id, ts, status, detail) VALUES(?, ?, ?, ?)",
                (order.client_order_id, _iso(order.updated_at), order.status.value, json.dumps(detail or {}, default=str)),
            )
            self._chain_row(conn, "order_events", "id", cursor.lastrowid)
        if order.status is OrderStatus.VOID:
            self._financial("void", order.client_order_id)

    def get_fill(self, fill_id: str) -> Fill | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM fills WHERE fill_id=?", (fill_id,)).fetchone()
        return self._fill_row(row) if row else None

    def has_fill(self, fill_id: str) -> bool:
        with self._lock:
            return self._conn.execute("SELECT 1 FROM fills WHERE fill_id=?", (fill_id,)).fetchone() is not None

    def record_fill(self, order: ManagedOrder, fill: Fill) -> bool:
        """Atomically persist a fill and the order state it produced.

        Returns False (and writes nothing) if the fill was already recorded.
        """
        with self.transaction() as conn:
            exists = conn.execute("SELECT 1 FROM fills WHERE fill_id=?", (fill.fill_id,)).fetchone()
            if exists:
                return False
            self._insert_fill(conn, order, fill)
        self._financial("fill", fill.fill_id)
        return True

    def _insert_fill(self, conn: sqlite3.Connection, order: ManagedOrder, fill: Fill) -> None:
        """The one way a fill row is written: with the order state it
        produced, inside the caller's transaction."""
        self._guard_void(conn, order)
        self._upsert(conn, order)
        conn.execute(
            "INSERT INTO fills(fill_id, client_order_id, symbol, side, quantity, price, fee, fee_asset, liquidity, ts, cost)"
            " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                fill.fill_id,
                fill.client_order_id,
                fill.symbol,
                fill.side.value,
                str(fill.quantity),
                str(fill.price),
                str(fill.fee),
                fill.fee_asset,
                fill.liquidity,
                _iso(fill.timestamp),
                str(fill.cost) if fill.cost is not None else None,
            ),
        )
        self._chain_row(conn, "orders", "client_order_id", order.client_order_id)
        self._chain_row(conn, "fills", "fill_id", fill.fill_id)
        cursor = conn.execute(
            "INSERT INTO order_events(client_order_id, ts, status, detail) VALUES(?, ?, ?, ?)",
            (order.client_order_id, _iso(fill.timestamp), order.status.value, json.dumps({"fill_id": fill.fill_id, "qty": str(fill.quantity), "price": str(fill.price)})),
        )
        self._chain_row(conn, "order_events", "id", cursor.lastrowid)

    @staticmethod
    def _guard_void(conn: sqlite3.Connection, order: ManagedOrder) -> None:
        """A VOID is persisted only with the disposition resolver's evidence
        (IA-EXT-11): no code path can write one by setting a status."""
        if order.status is not OrderStatus.VOID:
            return
        row = conn.execute("SELECT status FROM orders WHERE client_order_id=?", (order.client_order_id,)).fetchone()
        if row is not None and row["status"] == OrderStatus.VOID.value:
            return
        evidence = order.void_evidence or {}
        if not evidence.get("digest"):
            raise LedgerIntegrityError(f"{order.client_order_id}: VOID without the disposition resolver's evidence refused")
        # Defense in depth against a forged authorization: the evidence must
        # name this order's journaled request deadline and have been taken
        # after it (finality), as the resolver's rules require.
        begin = conn.execute(
            "SELECT expires_at, ts FROM dispatch_events WHERE client_order_id=? AND action='submit' AND phase='begin' ORDER BY id DESC LIMIT 1",
            (order.client_order_id,),
        ).fetchone()
        try:
            window = evidence["window"]
            evaluated = _dt(window[1])
            deadline = _dt(evidence["deadline"])
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            raise LedgerIntegrityError(f"{order.client_order_id}: VOID evidence lacks its window and deadline") from exc
        if begin is None or begin["expires_at"] is None or _dt(begin["expires_at"]) != deadline:
            raise LedgerIntegrityError(f"{order.client_order_id}: VOID evidence does not name the order's journaled request deadline")
        if evaluated < deadline or _dt(window[0]) > _dt(begin["ts"]):
            raise LedgerIntegrityError(f"{order.client_order_id}: VOID evidence taken before finality or not covering the request")

    @staticmethod
    def _upsert(conn: sqlite3.Connection, order: ManagedOrder) -> None:
        conn.execute(
            """
            INSERT INTO orders(client_order_id, symbol, side, order_type, quantity, limit_price, trigger_price, time_in_force, intent,
                               strategy, status, filled_quantity, average_price, fee, fee_asset, exchange_order_id,
                               reason, stop_loss, take_profit, created_at, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(client_order_id) DO UPDATE SET
                status=excluded.status, filled_quantity=excluded.filled_quantity, average_price=excluded.average_price,
                fee=excluded.fee, fee_asset=excluded.fee_asset, exchange_order_id=excluded.exchange_order_id,
                reason=excluded.reason, updated_at=excluded.updated_at
            """,
            (
                order.client_order_id,
                order.symbol,
                order.side.value,
                order.order_type.value,
                str(order.quantity),
                _s(order.limit_price),
                _s(order.trigger_price),
                order.time_in_force.value,
                order.intent,
                order.strategy,
                order.status.value,
                str(order.filled_quantity),
                _s(order.average_price),
                str(order.fee),
                order.fee_asset,
                order.exchange_order_id,
                order.reason,
                _s(order.stop_loss),
                _s(order.take_profit),
                _iso(order.created_at),
                _iso(order.updated_at),
            ),
        )

    def load_orders(self, *, open_only: bool = False) -> list[ManagedOrder]:
        query = "SELECT * FROM orders"
        if open_only:
            open_states = [s.value for s in OrderStatus if s.is_open]
            query += f" WHERE status IN ({','.join('?' * len(open_states))})"
            params: tuple[Any, ...] = tuple(open_states)
        else:
            params = ()
        query += " ORDER BY created_at"
        with self._lock:
            rows = self._conn.execute(query, params).fetchall()
            fill_rows = self._conn.execute("SELECT client_order_id, fill_id FROM fills").fetchall()
        fill_ids: dict[str, set[str]] = {}
        for row in fill_rows:
            fill_ids.setdefault(row["client_order_id"], set()).add(row["fill_id"])
        return [self._order_from_row(row, fill_ids.get(row["client_order_id"], set())) for row in rows]

    @staticmethod
    def _order_from_row(row: sqlite3.Row, fill_ids: set[str]) -> ManagedOrder:
        order = ManagedOrder(
            client_order_id=row["client_order_id"],
            symbol=row["symbol"],
            side=OrderSide(row["side"]),
            order_type=OrderType(row["order_type"]),
            quantity=Decimal(row["quantity"]),
            intent=row["intent"],
            limit_price=_dec(row["limit_price"]),
            trigger_price=_dec(row["trigger_price"]),
            time_in_force=TimeInForce(row["time_in_force"]),
            strategy=row["strategy"],
            stop_loss=_dec(row["stop_loss"]),
            take_profit=_dec(row["take_profit"]),
            created_at=_dt(row["created_at"]),
        )
        order.status = OrderStatus(row["status"])
        order.filled_quantity = Decimal(row["filled_quantity"])
        order.average_price = _dec(row["average_price"])
        order.fee = Decimal(row["fee"])
        order.fee_asset = row["fee_asset"]
        order.exchange_order_id = row["exchange_order_id"]
        order.reason = row["reason"]
        order.updated_at = _dt(row["updated_at"])
        order.fill_ids = fill_ids
        return order

    def load_fills(self) -> list[Fill]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM fills ORDER BY seq").fetchall()
        return [self._fill_row(row) for row in rows]

    @staticmethod
    def _fill_row(row: sqlite3.Row) -> Fill:
        return Fill(
            fill_id=row["fill_id"],
            client_order_id=row["client_order_id"],
            symbol=row["symbol"],
            side=OrderSide(row["side"]),
            quantity=Decimal(row["quantity"]),
            price=Decimal(row["price"]),
            fee=Decimal(row["fee"]),
            fee_asset=row["fee_asset"],
            liquidity=row["liquidity"],
            timestamp=_dt(row["ts"]),
            cost=Decimal(row["cost"]) if "cost" in row.keys() and row["cost"] is not None else None,
        )

    def sent_submissions(self) -> frozenset[str]:
        """Orders whose submit request left (or may have left) this process:
        journaled and not concluded as unsent."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT b.client_order_id FROM dispatch_events b WHERE b.action='submit' AND b.phase='begin' AND NOT EXISTS ("
                " SELECT 1 FROM dispatch_events e WHERE e.dispatch_id=b.dispatch_id AND e.phase='end' AND json_extract(e.detail, '$.sent') = 0)"
            ).fetchall()
        return frozenset(r["client_order_id"] for r in rows)

    def acknowledged_orders(self) -> frozenset[str]:
        """Orders that any ledger event ever recorded as acknowledged by the venue."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT client_order_id FROM order_events WHERE status IN ('accepted', 'partially_filled', 'filled')"
            ).fetchall()
        return frozenset(r["client_order_id"] for r in rows)

    def order_events(self, client_order_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT ts, status, detail FROM order_events WHERE client_order_id=? ORDER BY id", (client_order_id,)
            ).fetchall()
        return [{"ts": r["ts"], "status": r["status"], "detail": json.loads(r["detail"])} for r in rows]

    # ----------------------------------------------------------- protections
    def save_protection(self, symbol: str, stop_loss: Decimal | None, take_profit: Decimal | None) -> None:
        with self.transaction() as conn:
            if stop_loss is None and take_profit is None:
                conn.execute("DELETE FROM protections WHERE symbol=?", (symbol,))
            else:
                conn.execute(
                    "INSERT INTO protections(symbol, stop_loss, take_profit, updated_at) VALUES(?, ?, ?, ?)"
                    " ON CONFLICT(symbol) DO UPDATE SET stop_loss=excluded.stop_loss, take_profit=excluded.take_profit,"
                    " updated_at=excluded.updated_at",
                    (symbol, _s(stop_loss), _s(take_profit), _iso(self._now())),
                )
            self._chain_row(conn, "protections", "symbol", symbol)

    def load_protections(self) -> dict[str, tuple[Decimal | None, Decimal | None]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM protections").fetchall()
        return {r["symbol"]: (_dec(r["stop_loss"]), _dec(r["take_profit"])) for r in rows}

    # ----------------------------------------------------- KillSwitchStore
    def load_kill_switch(self) -> tuple[bool, str | None]:
        with self._lock:
            row = self._conn.execute("SELECT engaged, reason FROM kill_switch WHERE id=1").fetchone()
        return (bool(row["engaged"]), row["reason"]) if row else (False, None)

    def save_kill_switch(self, engaged: bool, reason: str | None) -> None:
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO kill_switch(id, engaged, reason, updated_at) VALUES(1, ?, ?, ?)"
                " ON CONFLICT(id) DO UPDATE SET engaged=excluded.engaged, reason=excluded.reason, updated_at=excluded.updated_at",
                (int(engaged), reason, _iso(self._now())),
            )
            self._chain_row(conn, "kill_switch", "id", 1)
        self._financial("kill_switch", "1")

    # ------------------------------------------------------ RiskStateStore
    def load_risk_state(self) -> RiskLimitState | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM risk_state WHERE id=1").fetchone()
        if row is None:
            return None
        return RiskLimitState(
            peak_equity=Decimal(row["peak_equity"]), day=date.fromisoformat(row["day"]), day_start_equity=Decimal(row["day_start_equity"])
        )

    def save_risk_state(self, state: RiskLimitState) -> None:
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO risk_state(id, peak_equity, day, day_start_equity, updated_at) VALUES(1, ?, ?, ?, ?)"
                " ON CONFLICT(id) DO UPDATE SET peak_equity=excluded.peak_equity, day=excluded.day,"
                " day_start_equity=excluded.day_start_equity, updated_at=excluded.updated_at",
                (str(state.peak_equity), state.day.isoformat(), str(state.day_start_equity), _iso(self._now())),
            )
            self._chain_row(conn, "risk_state", "id", 1)

    # -------------------------------------------------------- liquidations
    def save_liquidation(self, symbol: str, job: dict[str, Any] | None) -> None:
        with self.transaction() as conn:
            if job is None:
                conn.execute("DELETE FROM liquidations WHERE symbol=?", (symbol,))
            else:
                conn.execute(
                    "INSERT INTO liquidations(symbol, reason, since, escalated, updated_at) VALUES(?, ?, ?, ?, ?)"
                    " ON CONFLICT(symbol) DO UPDATE SET reason=excluded.reason, since=excluded.since,"
                    " escalated=excluded.escalated, updated_at=excluded.updated_at",
                    (symbol, job["reason"], _iso(job["since"]), int(bool(job.get("escalated"))), _iso(self._now())),
                )
            self._chain_row(conn, "liquidations", "symbol", symbol)
        self._financial("liquidation", symbol)

    def load_liquidations(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM liquidations").fetchall()
        return {r["symbol"]: {"reason": r["reason"], "since": _dt(r["since"]), "escalated": bool(r["escalated"]), "attempts": 0} for r in rows}

    # ------------------------------------------------------ paper venue
    def load_sim_orders(self) -> dict[str, dict[str, Any]]:
        """Pre-v4 paper venue state (the paper venue now keeps its own store);
        read once to migrate it, then cleared with ``clear_sim_orders``."""
        with self._lock:
            rows = self._conn.execute("SELECT client_order_id, state FROM sim_orders").fetchall()
        return {r["client_order_id"]: json.loads(r["state"]) for r in rows}

    def clear_sim_orders(self) -> int:
        with self.transaction() as conn:
            ids = [r["client_order_id"] for r in conn.execute("SELECT client_order_id FROM sim_orders").fetchall()]
            for cid in ids:
                conn.execute("DELETE FROM sim_orders WHERE client_order_id=?", (cid,))
                self._chain_row(conn, "sim_orders", "client_order_id", cid)
        return len(ids)

    # ------------------------------------------------------------ ownership
    def ownership(self) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM ownership WHERE id=1").fetchone()
        if row is None:
            return None
        return {
            "owner_id": row["owner_id"],
            "token": row["token"],
            "acquired_at": _dt(row["acquired_at"]),
            "lease_expires_at": _dt(row["lease_expires_at"]),
            "released": bool(row["released"]),
        }

    def acquire_ownership(self, owner_id: str, lease_seconds: float, *, skew_seconds: float, min_token: int = 0) -> dict[str, Any]:
        """Take the single-writer lease and a new, strictly larger fencing token.

        Refused while another owner's lease is unexpired. ``ready_at`` is when
        requests the previous owner may still have in flight are certain to
        have expired at the venue: immediately after a clean release, else
        the previous lease expiry plus clock skew. ``min_token`` lets the
        caller impose the highest token anchored externally, so a ledger
        restored from an older backup can never reissue an old token.
        """
        try:
            return self._acquire_ownership(owner_id, lease_seconds, skew_seconds=skew_seconds, min_token=min_token)
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc):
                raise
            # A process holds the ledger's write lock (e.g. the previous owner
            # suspended inside a transaction). Its lease may have expired, but
            # it cannot be fenced while it holds the lock: refuse explicitly;
            # the operator must stop that process (systemd kill) first.
            raise OwnershipConflict(f"{_WRITE_LOCK_HELD}: stop it before taking over") from exc

    def _acquire_ownership(self, owner_id: str, lease_seconds: float, *, skew_seconds: float, min_token: int) -> dict[str, Any]:
        with self._unfenced_transaction() as conn:
            now = self._now()
            row = conn.execute("SELECT * FROM ownership WHERE id=1").fetchone()
            if row is not None and not row["released"] and row["owner_id"] != owner_id and _dt(row["lease_expires_at"]) > now:
                raise OwnershipConflict(f"ledger owned by {row['owner_id']} until {row['lease_expires_at']}")
            previous = int(row["token"]) if row is not None else 0
            token = max(previous, min_token) + 1
            if row is None or row["released"]:
                ready_at = now
            else:
                ready_at = max(now, _dt(row["lease_expires_at"]) + timedelta(seconds=skew_seconds))
            expires = now + timedelta(seconds=lease_seconds)
            conn.execute(
                "INSERT INTO ownership(id, owner_id, token, acquired_at, lease_expires_at, released) VALUES(1, ?, ?, ?, ?, 0)"
                " ON CONFLICT(id) DO UPDATE SET owner_id=excluded.owner_id, token=excluded.token, acquired_at=excluded.acquired_at,"
                " lease_expires_at=excluded.lease_expires_at, released=0",
                (owner_id, token, _iso(now), _iso(expires)),
            )
            self._append_chain(
                conn,
                "ownership",
                str(token),
                {"owner_id": owner_id, "token": token, "previous_token": previous, "previous_released": bool(row["released"]) if row else None, "ready_at": _iso(ready_at)},
            )
        self._fence_token = token
        self._financial("ownership", str(token))
        return {"token": token, "previous_token": previous, "ready_at": ready_at, "lease_expires_at": expires, "clean_handover": row is None or bool(row["released"])}

    def renew_ownership(self, lease_seconds: float, *, through: datetime | None = None) -> datetime:
        """Extend a live lease (refused once expired: ``LeaseExpired``).
        ``through`` lets a replay process, which advances time itself, cover
        a known jump before making it."""
        with self.transaction() as conn:  # fenced: only the current, unexpired owner renews
            start = max(self._now(), through) if through is not None else self._now()
            expires = start + timedelta(seconds=lease_seconds)
            conn.execute("UPDATE ownership SET lease_expires_at=? WHERE id=1", (_iso(expires),))
        return expires

    def release_ownership(self) -> None:
        """Clean handover: only call when no dispatch is in flight. An expired
        lease is not released (that would vouch for a period it did not own);
        the next owner then takes the ordinary takeover path."""
        try:
            with self.transaction() as conn:
                conn.execute("UPDATE ownership SET released=1, lease_expires_at=? WHERE id=1", (_iso(self._now()),))
        except LeaseExpired:
            pass
        self._fence_token = None

    @property
    def fence_token(self) -> int | None:
        return self._fence_token

    # ------------------------------------------------------ dispatch journal
    def begin_dispatch(
        self,
        action: str,
        order: ManagedOrder,
        *,
        token: int,
        expires_at: datetime | None,
        detail: dict[str, Any] | None = None,
    ) -> str:
        """Journal a venue request before it is sent (write-ahead), atomically
        with the order record for a submission. The fencing check runs in the
        same transaction, so a request is journaled only by the current owner."""
        if token != self._fence_token:
            raise Fenced(f"dispatch token {token} is not this ledger's fencing token {self._fence_token}")
        dispatch_id = uuid.uuid4().hex
        with self.transaction() as conn:
            if action == "submit":
                if order.status is OrderStatus.VOID:
                    raise LedgerIntegrityError(f"{order.client_order_id}: a VOID order cannot be submitted")
                self._upsert(conn, order)
                self._chain_row(conn, "orders", "client_order_id", order.client_order_id)
                cursor = conn.execute(
                    "INSERT INTO order_events(client_order_id, ts, status, detail) VALUES(?, ?, ?, ?)",
                    (order.client_order_id, _iso(order.updated_at), order.status.value, json.dumps({"event": "submit_intent", "dispatch_id": dispatch_id, **(detail or {})}, default=str)),
                )
                self._chain_row(conn, "order_events", "id", cursor.lastrowid)
            cursor = conn.execute(
                "INSERT INTO dispatch_events(dispatch_id, client_order_id, action, phase, token, expires_at, ts, detail) VALUES(?, ?, ?, 'begin', ?, ?, ?, ?)",
                (dispatch_id, order.client_order_id, action, token, _iso(expires_at) if expires_at else None, _iso(self._now()), json.dumps(detail or {}, default=str)),
            )
            self._chain_row(conn, "dispatch_events", "id", cursor.lastrowid)
        return dispatch_id

    def end_dispatch(self, dispatch_id: str, client_order_id: str, action: str, outcome: dict[str, Any]) -> None:
        with self.transaction() as conn:
            begin = conn.execute("SELECT token, expires_at FROM dispatch_events WHERE dispatch_id=? AND phase='begin'", (dispatch_id,)).fetchone()
            if begin is None:
                raise LedgerIntegrityError(f"dispatch {dispatch_id} has no begin record")
            cursor = conn.execute(
                "INSERT INTO dispatch_events(dispatch_id, client_order_id, action, phase, token, expires_at, ts, detail) VALUES(?, ?, ?, 'end', ?, ?, ?, ?)",
                (dispatch_id, client_order_id, action, begin["token"], begin["expires_at"], _iso(self._now()), json.dumps(outcome, default=str)),
            )
            self._chain_row(conn, "dispatch_events", "id", cursor.lastrowid)

    def authorize_dispatch_send(self, dispatch_id: str) -> None:
        """Record, durably and once, that a journaled dispatch was authorised
        to be sent (Rev.2.5.2: one send per journaled intent across every
        process and client instance). Raises ``DispatchRefused`` if it was
        authorised before or is already concluded, ``Fenced`` if this ledger
        no longer holds the dispatch's fencing token."""
        with self.transaction() as conn:
            begin = conn.execute("SELECT * FROM dispatch_events WHERE dispatch_id=? AND phase='begin'", (dispatch_id,)).fetchone()
            if begin is None:
                raise LedgerIntegrityError(f"dispatch {dispatch_id} has no begin record")
            if begin["token"] != self._fence_token:
                raise Fenced(f"dispatch {dispatch_id} was journaled under token {begin['token']}, this ledger holds {self._fence_token}")
            done = conn.execute("SELECT phase FROM dispatch_events WHERE dispatch_id=? AND phase IN ('authorize', 'end')", (dispatch_id,)).fetchone()
            if done is not None:
                raise DispatchRefused(f"dispatch {dispatch_id} already {'authorised a send' if done['phase'] == 'authorize' else 'concluded'}")
            cursor = conn.execute(
                "INSERT INTO dispatch_events(dispatch_id, client_order_id, action, phase, token, expires_at, ts, detail) VALUES(?, ?, ?, 'authorize', ?, ?, ?, '{}')",
                (dispatch_id, begin["client_order_id"], begin["action"], begin["token"], begin["expires_at"], _iso(self._now())),
            )
            self._chain_row(conn, "dispatch_events", "id", cursor.lastrowid)

    def dispatch_send_authorized(self, client_order_id: str, action: str = "submit") -> bool:
        """Whether any journaled ``action`` for the order ever authorised a
        send. Rows are written before signing (``authorize_dispatch_send``),
        so ``False`` - read by the current owner, whose fencing token every
        authorisation must match - proves the request was never signed by an
        adapter that enforces the boundary (Kraken)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM dispatch_events WHERE client_order_id=? AND action=? AND phase='authorize' LIMIT 1", (client_order_id, action)
            ).fetchone()
        return row is not None

    def open_dispatches(self) -> list[dict[str, Any]]:
        """Requests journaled but never concluded (crash or stale owner)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT b.* FROM dispatch_events b WHERE b.phase='begin' AND NOT EXISTS"
                " (SELECT 1 FROM dispatch_events e WHERE e.dispatch_id=b.dispatch_id AND e.phase='end') ORDER BY b.id"
            ).fetchall()
        return [self._dispatch_row(r) for r in rows]

    def last_dispatch(self, client_order_id: str, action: str = "submit") -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dispatch_events WHERE client_order_id=? AND action=? AND phase='begin' ORDER BY id DESC LIMIT 1", (client_order_id, action)
            ).fetchone()
        return self._dispatch_row(row) if row else None

    @staticmethod
    def _dispatch_row(r: sqlite3.Row) -> dict[str, Any]:
        return {
            "dispatch_id": r["dispatch_id"],
            "client_order_id": r["client_order_id"],
            "action": r["action"],
            "token": r["token"],
            "expires_at": _dt(r["expires_at"]) if r["expires_at"] else None,
            "ts": _dt(r["ts"]),
            "detail": json.loads(r["detail"]),
        }

    # ------------------------------------------------------------- backup
    def backup(self, destination: str | Path) -> Path:
        """Consistent online copy (SQLite backup API) for disaster recovery.
        A restored copy older than the latest external checkpoint is refused
        at startup (persistence.checkpoint)."""
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            target = sqlite3.connect(str(destination))
            try:
                self._conn.backup(target)
            finally:
                target.close()
        return destination

    # ------------------------------------------------------------- equity
    def record_equity(self, at: datetime, equity: Decimal, detail: dict[str, Any]) -> None:
        with self.transaction() as conn:
            cursor = conn.execute(
                "INSERT INTO equity_snapshots(ts, equity, detail) VALUES(?, ?, ?)",
                (_iso(at), str(equity), json.dumps(detail, default=str)),
            )
            self._chain_row(conn, "equity_snapshots", "id", cursor.lastrowid)

    def equity_history(self, limit: int = 500) -> list[tuple[datetime, Decimal]]:
        with self._lock:
            rows = self._conn.execute("SELECT ts, equity FROM equity_snapshots ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [(_dt(r["ts"]), Decimal(r["equity"])) for r in reversed(rows)]
