from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DataQualityReport:
    symbol: str
    count: int
    stale_count: int
    bad_tick_count: int
    gap_count: int
    suspicious_count: int
    issues: list[str]


def check_bar_quality(
    bars: Sequence[Any],
    symbol: str,
    expected_interval_seconds: float | None = None,
    stale_threshold_seconds: float = 60.0,
    max_price_change: float = 0.20,
    *,
    as_of: datetime | None = None,
) -> DataQualityReport:
    """Validate a series of normalized bars for bad, gap, and staleness issues.

    Staleness is a property of the feed, not of history: when ``as_of`` is
    given, ``stale_count`` is 1 if the newest bar's close time (timestamp +
    interval) lags ``as_of`` by more than ``stale_threshold_seconds``.

    ``bars`` should be objects with ``timestamp`` (ISO-8601 UTC string),
    ``open``, ``high``, ``low``, ``close`` (float), and ``volume`` (float).
    """
    issues: list[str] = []
    stale_count = 0
    bad_tick_count = 0
    gap_count = 0
    suspicious_count = 0

    previous: Any | None = None
    previous_ts: datetime | None = None

    for bar in bars:
        ts = _parse_timestamp(getattr(bar, "timestamp", None))
        if ts is None:
            issues.append("bar missing timestamp")
            bad_tick_count += 1
            continue

        open_price = float(getattr(bar, "open", 0.0))
        high = float(getattr(bar, "high", 0.0))
        low = float(getattr(bar, "low", 0.0))
        close = float(getattr(bar, "close", 0.0))
        volume = float(getattr(bar, "volume", 0.0))

        if min(open_price, high, low, close) <= 0 or volume < 0:
            issues.append(f"non-positive OHLCV at {ts.isoformat()}")
            bad_tick_count += 1
            continue

        if high < max(open_price, close) or low > min(open_price, close) or high < low:
            issues.append(f"OHLC relationship violation at {ts.isoformat()}")
            bad_tick_count += 1
            continue

        if previous is not None and previous_ts is not None:
            prev_close = float(getattr(previous, "close", 0.0))
            if prev_close > 0:
                change = abs(close - prev_close) / prev_close
                if change > max_price_change:
                    issues.append(
                        f"suspicious price jump of {change:.2%} at {ts.isoformat()}"
                    )
                    suspicious_count += 1

            if expected_interval_seconds is not None and expected_interval_seconds > 0:
                gap = (ts - previous_ts).total_seconds()
                if gap > expected_interval_seconds * 1.5:
                    issues.append(
                        f"data gap of {gap:.0f}s at {ts.isoformat()}"
                    )
                    gap_count += 1

        previous = bar
        previous_ts = ts

    if as_of is not None and previous_ts is not None:
        close_time = previous_ts.timestamp() + (expected_interval_seconds or 0.0)
        lag = _parse_timestamp(as_of).timestamp() - close_time
        if lag > stale_threshold_seconds:
            stale_count = 1
            issues.append(f"feed stale: newest bar closed {lag:.0f}s before as_of")

    return DataQualityReport(
        symbol=symbol,
        count=len(bars),
        stale_count=stale_count,
        bad_tick_count=bad_tick_count,
        gap_count=gap_count,
        suspicious_count=suspicious_count,
        issues=issues[:10],
    )


def check_tick_quality(
    ticks: Sequence[Any],
    symbol: str,
    stale_threshold_seconds: float = 60.0,
    max_price_change: float = 0.20,
    *,
    as_of: datetime | None = None,
) -> DataQualityReport:
    issues: list[str] = []
    stale_count = 0
    bad_tick_count = 0
    gap_count = 0
    suspicious_count = 0

    previous_ts: datetime | None = None
    previous_price: Decimal | None = None

    for tick in ticks:
        ts = _parse_timestamp(getattr(tick, "timestamp", None))
        price = _to_decimal(getattr(tick, "price", None))
        size = _to_decimal(getattr(tick, "size", None))

        if ts is None or price is None or size is None:
            issues.append("tick missing timestamp, price, or size")
            bad_tick_count += 1
            continue

        if price <= 0 or size <= 0:
            issues.append(f"non-positive price/size at {ts.isoformat()}")
            bad_tick_count += 1
            continue

        if previous_ts is not None:
            gap = (ts - previous_ts).total_seconds()
            if gap > stale_threshold_seconds:
                issues.append(f"tick gap of {gap:.0f}s at {ts.isoformat()}")
                gap_count += 1

        if previous_price is not None and previous_price > 0:
            change = abs(price - previous_price) / previous_price
            if float(change) > max_price_change:
                issues.append(
                    f"suspicious tick price jump of {float(change):.2%} at {ts.isoformat()}"
                )
                suspicious_count += 1

        previous_ts = ts
        previous_price = price

    if as_of is not None and previous_ts is not None:
        lag = (_parse_timestamp(as_of) - previous_ts).total_seconds()
        if lag > stale_threshold_seconds:
            stale_count = 1
            issues.append(f"feed stale: newest tick {lag:.0f}s before as_of")

    return DataQualityReport(
        symbol=symbol,
        count=len(ticks),
        stale_count=stale_count,
        bad_tick_count=bad_tick_count,
        gap_count=gap_count,
        suspicious_count=suspicious_count,
        issues=issues[:10],
    )


def _parse_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        text = value.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    return None


def _to_decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None
