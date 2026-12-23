from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping

from core.exceptions import MarketDataError
from core.models import MarketSnapshot


def normalize_bar(payload: Mapping[str, Any], *, symbol: str, source: str) -> MarketSnapshot:
    """Validate and normalize an exchange OHLCV payload."""

    try:
        timestamp = _timestamp(payload["timestamp"])
        open_price = float(payload["open"])
        high = float(payload["high"])
        low = float(payload["low"])
        close = float(payload["close"])
        volume = float(payload.get("volume", 0.0))
    except KeyError as exc:
        raise MarketDataError(f"bar is missing field: {exc.args[0]}") from exc
    except (TypeError, ValueError) as exc:
        raise MarketDataError("bar contains a non-numeric OHLCV value") from exc

    if min(open_price, high, low, close) <= 0:
        raise MarketDataError("OHLC prices must be positive")
    if volume < 0:
        raise MarketDataError("volume cannot be negative")
    if high < max(open_price, close) or low > min(open_price, close) or high < low:
        raise MarketDataError("bar violates OHLC price relationships")

    normalized_symbol = symbol.strip().upper()
    if not normalized_symbol:
        raise MarketDataError("symbol is required")
    if not source.strip():
        raise MarketDataError("source is required")

    return MarketSnapshot(
        symbol=normalized_symbol,
        timestamp=timestamp,
        open=open_price,
        high=high,
        low=low,
        close=close,
        volume=volume,
        source=source,
    )


def _timestamp(value: Any) -> str:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value)
        if seconds > 10_000_000_000:
            seconds /= 1000
        try:
            parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OSError, OverflowError, ValueError) as exc:
            raise MarketDataError("timestamp is outside the supported range") from exc
        return parsed.isoformat().replace("+00:00", "Z")

    if not isinstance(value, str) or not value.strip():
        raise MarketDataError("timestamp must be an ISO-8601 string or Unix timestamp")
    text = value.strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MarketDataError("timestamp must be valid ISO-8601") from exc
    if parsed.tzinfo is None:
        raise MarketDataError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
