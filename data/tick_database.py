from __future__ import annotations

import heapq
import json
import sqlite3
import threading
from collections.abc import Iterable, Iterator
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick


def _ts(value: datetime) -> str:
    # Fixed-width microsecond ISO strings sort lexicographically == chronologically.
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


class TickDatabase:
    """SQLite (WAL) store for trades and order-book snapshots used for replay.

    Prices and sizes are stored as TEXT decimals so replay is bit-exact.
    Suitable for single-host paper research volumes; a columnar store is the
    right choice for multi-venue full-depth capture.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._ensure_tables()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _ensure_tables(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS ticks (
                    symbol TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    price TEXT NOT NULL,
                    size TEXT NOT NULL,
                    side TEXT NOT NULL,
                    source TEXT NOT NULL,
                    is_buyer_maker INTEGER,
                    trade_id TEXT,
                    UNIQUE(source, symbol, trade_id)
                );
                CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time ON ticks(symbol, timestamp);
                CREATE TABLE IF NOT EXISTS order_books (
                    symbol TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    bids TEXT NOT NULL,
                    asks TEXT NOT NULL,
                    source TEXT NOT NULL,
                    last_update_id INTEGER
                );
                CREATE INDEX IF NOT EXISTS idx_books_symbol_time ON order_books(symbol, timestamp);
                """
            )

    def insert_tick(self, tick: Tick) -> None:
        self.insert_ticks([tick])

    def insert_ticks(self, ticks: Iterable[Tick]) -> int:
        rows = [
            (
                t.symbol,
                _ts(t.timestamp),
                str(t.price),
                str(t.size),
                t.side,
                t.source,
                int(t.is_buyer_maker) if t.is_buyer_maker is not None else None,
                t.trade_id,
            )
            for t in ticks
        ]
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                before = self._conn.total_changes
                self._conn.executemany(
                    "INSERT OR IGNORE INTO ticks (symbol, timestamp, price, size, side, source, is_buyer_maker, trade_id)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                self._conn.execute("COMMIT")
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            return self._conn.total_changes - before

    def insert_order_book(self, book: OrderBookSnapshot) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO order_books (symbol, timestamp, bids, asks, source, last_update_id) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    book.symbol,
                    _ts(book.timestamp),
                    json.dumps([[str(level.price), str(level.size)] for level in book.bids]),
                    json.dumps([[str(level.price), str(level.size)] for level in book.asks]),
                    book.source,
                    book.last_update_id,
                ),
            )

    def _select(self, table: str, symbol: str, start: datetime | None, end: datetime | None, limit: int | None) -> list[sqlite3.Row]:
        query = f"SELECT * FROM {table} WHERE symbol = ?"
        params: list[Any] = [symbol.upper()]
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(_ts(start))
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(_ts(end))
        query += " ORDER BY timestamp, rowid"
        if limit is not None:
            query += " LIMIT ?"
            params.append(int(limit))
        with self._lock:
            return self._conn.execute(query, params).fetchall()

    def ticks(self, symbol: str, start: datetime | None = None, end: datetime | None = None, limit: int | None = None) -> list[Tick]:
        return [_row_to_tick(row) for row in self._select("ticks", symbol, start, end, limit)]

    def order_books(
        self, symbol: str, start: datetime | None = None, end: datetime | None = None, limit: int | None = None
    ) -> list[OrderBookSnapshot]:
        return [_row_to_book(row) for row in self._select("order_books", symbol, start, end, limit)]

    def replay(self, symbol: str, start: datetime, end: datetime) -> Iterator[Tick | OrderBookSnapshot]:
        """Chronological merge of trades and books (books first on ties)."""
        books = ((b.timestamp, 0, i, b) for i, b in enumerate(self.order_books(symbol, start, end)))
        ticks = ((t.timestamp, 1, i, t) for i, t in enumerate(self.ticks(symbol, start, end)))
        for _, _, _, event in heapq.merge(books, ticks):
            yield event


def _row_to_tick(row: sqlite3.Row) -> Tick:
    return Tick(
        symbol=row["symbol"],
        timestamp=datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")),
        price=Decimal(row["price"]),
        size=Decimal(row["size"]),
        side=row["side"],
        source=row["source"],
        is_buyer_maker=bool(row["is_buyer_maker"]) if row["is_buyer_maker"] is not None else None,
        trade_id=row["trade_id"],
    )


def _row_to_book(row: sqlite3.Row) -> OrderBookSnapshot:
    bids = tuple(OrderBookLevel(price=Decimal(p), size=Decimal(s)) for p, s in json.loads(row["bids"]))
    asks = tuple(OrderBookLevel(price=Decimal(p), size=Decimal(s)) for p, s in json.loads(row["asks"]))
    return OrderBookSnapshot(
        symbol=row["symbol"],
        timestamp=datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")),
        bids=bids,
        asks=asks,
        source=row["source"],
        last_update_id=row["last_update_id"],
    )
