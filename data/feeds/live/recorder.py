from __future__ import annotations

import gzip
import json
import logging
from collections.abc import Awaitable, Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import IO

from data.feeds.live.codec import decode, encode
from data.feeds.live.events import MarketEvent

logger = logging.getLogger(__name__)


class MarketRecorder:
    """Appends every normalized market event to daily JSONL files.

    Files are ``<dir>/<venue>-<YYYYMMDD>.jsonl``; each line is a codec
    payload. Writes are line-buffered and flushed every ``flush_every``
    events so a crash loses at most that many events.
    """

    def __init__(self, directory: Path, venue: str, *, flush_every: int = 200):
        self.directory = directory
        self.venue = venue
        self.flush_every = flush_every
        self.directory.mkdir(parents=True, exist_ok=True)
        self._handle: IO[str] | None = None
        self._day: str | None = None
        self._pending = 0
        self.events_written = 0

    def _rotate(self, now: datetime) -> None:
        day = now.strftime("%Y%m%d")
        if day == self._day and self._handle is not None:
            return
        self.close()
        path = self.directory / f"{self.venue}-{day}.jsonl"
        self._handle = path.open("a", encoding="utf-8")
        self._day = day
        logger.info("recorder_file_opened", extra={"path": str(path)})

    def write(self, event: MarketEvent, *, tag: str | None = None) -> None:
        self._rotate(datetime.now(timezone.utc))
        assert self._handle is not None
        payload = encode(event)
        if tag:
            payload["tag"] = tag
        self._handle.write(json.dumps(payload, separators=(",", ":")) + "\n")
        self.events_written += 1
        self._pending += 1
        if self._pending >= self.flush_every:
            self._handle.flush()
            self._pending = 0

    def tap(self, downstream: Callable[[MarketEvent], Awaitable[None]]) -> Callable[[MarketEvent], Awaitable[None]]:
        async def handler(event: MarketEvent) -> None:
            try:
                self.write(event)
            except OSError:
                logger.exception("recorder_write_failed")
            await downstream(event)

        return handler

    def close(self) -> None:
        if self._handle is not None:
            self._handle.flush()
            self._handle.close()
            self._handle = None


def read_recording(path: Path) -> Iterator[tuple[MarketEvent, str | None]]:
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as handle:  # type: ignore[operator]
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                data = json.loads(line)
                yield decode(data), data.get("tag")
            except (ValueError, KeyError) as exc:
                raise ValueError(f"{path}:{line_number}: invalid recording line: {exc}") from exc
