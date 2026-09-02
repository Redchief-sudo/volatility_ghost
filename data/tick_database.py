from __future__ import annotations

import sqlite3
from collections.abc import Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

from data.tick_normalization import OrderBookSnapshot, Tick


class TickDatabase:
    """Minimal SQLite-backed tick and order-book store for replay.

    This is a scaffold. Production deployments should use a columnar or
    time-series store for high-frequency data.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._ensure_tables()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.path), check_same_thread=False)
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _ensure_tables(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ticks (
                    symbol TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    price REAL NOT NULL,
                    size REAL NOT NULL,
                    side TEXT NOT NULL,
                    source TEXT NOT NULL,
                    is_buyer_maker INTEGER,
                    trade_id TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_ticks_symbol_time
                ON ticks(symbol, timestamp)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS order_books (
                    symbol TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    bids TEXT NOT NULL,
                    asks TEXT NOT NULL,
                    source TEXT NOT NULL,
                    last_update_id INTEGER
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_books_symbol_time
                ON order_books(symbol, timestamp)
                """
            )

    def insert_tick(self, tick: Tick) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO ticks
                (symbol, timestamp, price, size, side, source, is_buyer_maker, trade_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tick.symbol,
                    tick.timestamp.isoformat().replace("+00:00", "Z"),
                    float(tick.price),
                    float(tick.size),
                    tick.side,
                    tick.source,
                    int(tick.is_buyer_maker) if tick.is_buyer_maker is not None else None,
                    tick.trade_id,
                ),
            )

    def insert_order_book(self, book: OrderBookSnapshot) -> None:
        import json

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO order_books
                (symbol, timestamp, bids, asks, source, last_update_id)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    book.symbol,
                    book.timestamp.isoformat().replace("+00:00", "Z"),
                    json.dumps([[str(l.price), str(l.size)] for l in book.bids]),
                    json.dumps([[str(l.price), str(l.size)] for l in book.asks]),
                    book.source,
                    book.last_update_id,
                ),
            )

    def ticks(
        self,
        symbol: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> list[Tick]:
        query = "SELECT * FROM ticks WHERE symbol = ?"
        params: list[Any] = [symbol.upper()]
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(start.isoformat().replace("+00:00", "Z"))
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(end.isoformat().replace("+00:00", "Z"))
        query += " ORDER BY timestamp"
        if limit is not None:
            query += f" LIMIT {int(limit)}"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [_row_to_tick(row) for row in rows]

    def order_books(
        self,
        symbol: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> list[OrderBookSnapshot]:
        query = "SELECT * FROM order_books WHERE symbol = ?"
        params: list[Any] = [symbol.upper()]
        if start is not None:
            query += " AND timestamp >= ?"
            params.append(start.isoformat().replace("+00:00", "Z"))
        if end is not None:
            query += " AND timestamp <= ?"
            params.append(end.isoformat().replace("+00:00", "Z"))
        query += " ORDER BY timestamp"
        if limit is not None:
            query += f" LIMIT {int(limit)}"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [_row_to_book(row) for row in rows]

    def replay(
        self,
        symbol: str,
        start: datetime,
        end: datetime,
    ) -> Iterator[Tick | OrderBookSnapshot]:
        ticks = self.ticks(symbol, start, end)
        books = self.order_books(symbol, start, end)
        events: list[tuple[datetime, Tick | OrderBookSnapshot]] = []
        events.extend((t.timestamp, t) for t in ticks)
        events.extend((b.timestamp, b) for b in books)
        events.sort(key=lambda item: item[0])
        for _, event in events:
            yield event


def _row_to_tick(row: sqlite3.Row) -> Tick:
    return Tick(
        symbol=row["symbol"],
        timestamp=datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")),
        price=Decimal(str(row["price"])),
        size=Decimal(str(row["size"])),
        side=row["side"],
        source=row["source"],
        is_buyer_maker=bool(row["is_buyer_maker"]) if row["is_buyer_maker"] is not None else None,
        trade_id=row["trade_id"],
    )


def _row_to_book(row: sqlite3.Row) -> OrderBookSnapshot:
    import json

    from data.tick_normalization import OrderBookLevel

    bids = tuple(
        OrderBookLevel(price=Decimal(p), size=Decimal(s)) for p, s in json.loads(row["bids"])
    )
    asks = tuple(
        OrderBookLevel(price=Decimal(p), size=Decimal(s)) for p, s in json.loads(row["asks"])
    )
    return OrderBookSnapshot(
        symbol=row["symbol"],
        timestamp=datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")),
        bids=bids,
        asks=asks,
        source=row["source"],
        last_update_id=row["last_update_id"],
    )
