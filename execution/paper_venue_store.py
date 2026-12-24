"""Durable state of the paper venue, kept apart from the trading ledger.

The paper venue plays the role of an external exchange. Its balances, order
book of our orders, executed trades and balance movements live in their own
SQLite database so that (a) a crash of the trading process cannot make the
venue "forget" an execution the ledger never booked, and (b) venue history is
evidence independent of the ledger when an order's outcome is ambiguous
(VG-02). The trading process never writes this database directly; only the
simulator does, the way only the exchange writes its own books.

Every venue mutation is one transaction: balances + order state + the trades
and movements it produced. The venue commits before it notifies the client,
as a real venue's matching engine commits before it publishes.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from core.constants import OrderSide
from execution.exchange.base import BalanceMovement, VenueTrade
from persistence.ledger import Fenced

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS balances (asset TEXT PRIMARY KEY, free TEXT NOT NULL, locked TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS orders (
    client_order_id TEXT PRIMARY KEY,
    exchange_order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    active INTEGER NOT NULL,
    state TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_venue_orders_active ON orders(active);
CREATE TABLE IF NOT EXISTS trades (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_id TEXT NOT NULL UNIQUE,
    client_order_id TEXT,
    exchange_order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity TEXT NOT NULL,
    price TEXT NOT NULL,
    fee TEXT NOT NULL,
    fee_asset TEXT NOT NULL,
    liquidity TEXT NOT NULL,
    ts TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_venue_trades_ts ON trades(ts);
CREATE TABLE IF NOT EXISTS movements (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    movement_id TEXT NOT NULL UNIQUE,
    asset TEXT NOT NULL,
    amount TEXT NOT NULL,
    kind TEXT NOT NULL,
    reference TEXT NOT NULL,
    ts TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_venue_movements_ts ON movements(ts);
"""


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


@dataclass(frozen=True, slots=True)
class StoredOrder:
    client_order_id: str
    exchange_order_id: str
    symbol: str
    active: bool
    state: dict[str, Any]


class VenueStoreError(RuntimeError):
    """The venue store cannot be used safely."""


class PaperVenueStore:
    """SQLite (WAL, synchronous=FULL) persistence of the paper venue.

    Single writer: the matching engine that may write is the one whose
    ``claim`` holds the highest token (the ledger owner's fencing token).
    Every commit re-checks it inside the write transaction, so a stale
    process's simulator can never write the venue's record, however long it
    was suspended. The store is bound to exactly one ledger.
    """

    def __init__(self, path: str | Path, *, now: Callable[[], datetime] | None = None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._now = now or (lambda: datetime.now(timezone.utc))
        self._lock = threading.RLock()
        self._token: int | None = None
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(_SCHEMA)
        with self._tx() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
            if row is None:
                conn.execute("INSERT INTO meta(key, value) VALUES('schema_version', ?)", (str(SCHEMA_VERSION),))
                conn.execute("INSERT INTO meta(key, value) VALUES('store_id', ?)", (uuid.uuid4().hex,))
                self.is_new = True
            else:
                if int(row["value"]) != SCHEMA_VERSION:
                    raise VenueStoreError(f"paper venue store schema {row['value']} != {SCHEMA_VERSION}")
                self.is_new = conn.execute("SELECT value FROM meta WHERE key='history_start'").fetchone() is None

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _tx(self, *, write: bool = False) -> Any:
        store = self

        class _Tx:
            def __enter__(self) -> sqlite3.Connection:
                store._lock.acquire()
                store._conn.execute("BEGIN IMMEDIATE")
                if write:
                    try:
                        store._check_writer(store._conn)
                    except BaseException:
                        store._conn.execute("ROLLBACK")
                        store._lock.release()
                        raise
                return store._conn

            def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
                try:
                    store._conn.execute("ROLLBACK" if exc_type else "COMMIT")
                finally:
                    store._lock.release()

        return _Tx()

    # ------------------------------------------------------- single writer
    def _check_writer(self, conn: sqlite3.Connection) -> None:
        row = conn.execute("SELECT value FROM meta WHERE key='writer_token'").fetchone()
        current = int(row["value"]) if row else None
        if current is not None and current != self._token:
            raise Fenced(f"paper venue store is claimed by writer token {current}; this writer holds {self._token}")

    def claim(self, token: int, ledger_id: str) -> None:
        """Become the venue's only writer. Only the owner of the ledger this
        store is bound to may claim it (tokens of different ledgers are never
        compared), and tokens only increase."""
        with self._tx() as conn:
            bound = conn.execute("SELECT value FROM meta WHERE key='ledger_id'").fetchone()
            if bound is not None and bound["value"] != ledger_id:
                raise VenueStoreError(f"paper venue store belongs to ledger {bound['value']}, not {ledger_id}: refusing to claim it")
            row = conn.execute("SELECT value FROM meta WHERE key='writer_token'").fetchone()
            if row is not None and int(row["value"]) > token:
                raise Fenced(f"paper venue store already claimed by newer token {row['value']}")
            conn.execute("INSERT INTO meta(key, value) VALUES('writer_token', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(token),))
        self._token = token

    @property
    def store_id(self) -> str:
        value = self.get_meta("store_id")
        if value is None:
            raise VenueStoreError("paper venue store has no identity")
        return value

    def bind_ledger(self, ledger_id: str) -> None:
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT value FROM meta WHERE key='ledger_id'").fetchone()
            if row is not None and row["value"] != ledger_id:
                raise VenueStoreError(f"paper venue store belongs to ledger {row['value']}, not {ledger_id}")
            conn.execute("INSERT INTO meta(key, value) VALUES('ledger_id', ?) ON CONFLICT(key) DO NOTHING", (ledger_id,))

    # ------------------------------------------------------------------ meta
    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def initialize(self, history_start: datetime, origin: str) -> None:
        """Mark the store as holding venue history from ``history_start``.
        ``origin`` records how the venue came to exist (fresh, migrated)."""
        with self._tx(write=True) as conn:
            conn.execute("INSERT INTO meta(key, value) VALUES('history_start', ?) ON CONFLICT(key) DO NOTHING", (_iso(history_start),))
            conn.execute("INSERT INTO meta(key, value) VALUES('origin', ?) ON CONFLICT(key) DO NOTHING", (origin,))
        self.is_new = False

    @property
    def history_start(self) -> datetime:
        value = self.get_meta("history_start")
        if value is None:
            raise VenueStoreError("paper venue store not initialized")
        return datetime.fromisoformat(value)

    # --------------------------------------------------------------- writes
    def commit(
        self,
        *,
        balances: dict[str, tuple[Decimal, Decimal]],
        orders: Iterable[StoredOrder] = (),
        trades: Iterable[VenueTrade] = (),
        movements: Iterable[BalanceMovement] = (),
        initialize: tuple[datetime, str] | None = None,
    ) -> None:
        """Atomically persist one venue state transition (fenced). With
        ``initialize`` the same transaction also opens the venue's history,
        so a venue is either fully created or not at all."""
        at = _iso(self._now())
        with self._tx(write=True) as conn:
            if initialize is not None:
                conn.execute("INSERT INTO meta(key, value) VALUES('history_start', ?) ON CONFLICT(key) DO NOTHING", (_iso(initialize[0]),))
                conn.execute("INSERT INTO meta(key, value) VALUES('origin', ?) ON CONFLICT(key) DO NOTHING", (initialize[1],))
            for asset, (free, locked) in balances.items():
                conn.execute(
                    "INSERT INTO balances(asset, free, locked) VALUES(?, ?, ?)"
                    " ON CONFLICT(asset) DO UPDATE SET free=excluded.free, locked=excluded.locked",
                    (asset, str(free), str(locked)),
                )
            for order in orders:
                conn.execute(
                    "INSERT INTO orders(client_order_id, exchange_order_id, symbol, active, state, updated_at) VALUES(?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(client_order_id) DO UPDATE SET active=excluded.active, state=excluded.state, updated_at=excluded.updated_at",
                    (order.client_order_id, order.exchange_order_id, order.symbol, int(order.active), json.dumps(order.state, sort_keys=True), at),
                )
            for t in trades:
                conn.execute(
                    "INSERT INTO trades(trade_id, client_order_id, exchange_order_id, symbol, side, quantity, price, fee, fee_asset, liquidity, ts)"
                    " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (t.trade_id, t.client_order_id, t.exchange_order_id, t.symbol, t.side.value, str(t.quantity), str(t.price), str(t.fee), t.fee_asset, t.liquidity, _iso(t.timestamp)),
                )
            for m in movements:
                conn.execute(
                    "INSERT INTO movements(movement_id, asset, amount, kind, reference, ts) VALUES(?, ?, ?, ?, ?, ?)",
                    (m.movement_id, m.asset, str(m.amount), m.kind, m.reference, _iso(m.timestamp)),
                )
        if initialize is not None:
            self.is_new = False

    # ---------------------------------------------------------------- reads
    def load_balances(self) -> dict[str, tuple[Decimal, Decimal]]:
        with self._lock:
            rows = self._conn.execute("SELECT asset, free, locked FROM balances").fetchall()
        return {r["asset"]: (Decimal(r["free"]), Decimal(r["locked"])) for r in rows}

    def load_orders(self) -> list[StoredOrder]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM orders ORDER BY rowid").fetchall()
        return [StoredOrder(r["client_order_id"], r["exchange_order_id"], r["symbol"], bool(r["active"]), json.loads(r["state"])) for r in rows]

    def has_movement(self, movement_id: str) -> bool:
        with self._lock:
            return self._conn.execute("SELECT 1 FROM movements WHERE movement_id=?", (movement_id,)).fetchone() is not None

    def load_trades(self) -> list[VenueTrade]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM trades ORDER BY seq").fetchall()
        return [
            VenueTrade(
                trade_id=r["trade_id"],
                client_order_id=r["client_order_id"],
                exchange_order_id=r["exchange_order_id"],
                symbol=r["symbol"],
                side=OrderSide(r["side"]),
                quantity=Decimal(r["quantity"]),
                price=Decimal(r["price"]),
                fee=Decimal(r["fee"]),
                fee_asset=r["fee_asset"],
                liquidity=r["liquidity"],
                timestamp=datetime.fromisoformat(r["ts"]),
            )
            for r in rows
        ]

    def load_movements(self) -> list[BalanceMovement]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM movements ORDER BY seq").fetchall()
        return [
            BalanceMovement(r["movement_id"], r["asset"], Decimal(r["amount"]), r["kind"], r["reference"], datetime.fromisoformat(r["ts"]))
            for r in rows
        ]
