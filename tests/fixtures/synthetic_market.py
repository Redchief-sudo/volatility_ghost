"""Deterministic synthetic market used by the end-to-end replay tests.

It produces the same normalized event stream the live recorder writes:
L2 books every ``step_s`` seconds, prints at the touch, and closed 1m bars.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from core.models import MarketSnapshot
from data.feeds.live.codec import encode
from data.feeds.live.events import BarEvent, BookEvent, TradeEvent
from data.tick_normalization import OrderBookLevel, OrderBookSnapshot, Tick

T0 = datetime(2026, 3, 2, tzinfo=timezone.utc)
TICK = Decimal("0.01")


def _q(value: float) -> Decimal:
    return Decimal(repr(value)).quantize(TICK, rounding=ROUND_HALF_UP)


def generate(
    path: Path,
    segments: list[tuple[int, float]],
    *,
    symbol: str = "BTCUSDT",
    start_price: float = 100.0,
    warmup_bars: int = 60,
    step_s: int = 2,
    seed: int = 7,
    depth_levels: int = 10,
    level_size: str = "2",
    start: datetime = T0,
) -> Path:
    """``segments`` = [(minutes, drift_per_minute_fraction), ...]."""
    rng = random.Random(seed)
    lines: list[str] = []
    price = start_price
    # Warmup history (tagged), ending right before ``start``.
    warm_prices = []
    p = start_price
    for _ in range(warmup_bars):
        p *= 1 + rng.uniform(-0.0008, 0.0008)
        warm_prices.append(p)
    warm_prices.reverse()
    for i, close in enumerate(warm_prices):
        ts = start - timedelta(minutes=warmup_bars - i)
        bar = MarketSnapshot(symbol, ts.isoformat().replace("+00:00", "Z"), close, close * 1.001, close * 0.999, close, 10.0, "synthetic")
        payload = encode(BarEvent(bar, ts + timedelta(minutes=1)))
        payload["tag"] = "warmup"
        lines.append(json.dumps(payload))

    uid = 1
    minute = 0
    for minutes, drift in segments:
        for _ in range(minutes):
            bar_start = start + timedelta(minutes=minute)
            open_price, high, low = price, price, price
            steps = 60 // step_s
            per_step = (1 + drift) ** (1 / steps) - 1
            volume = 0.0
            for s in range(steps):
                ts = bar_start + timedelta(seconds=s * step_s)
                price *= 1 + per_step + rng.uniform(-0.0002, 0.0002)
                high, low = max(high, price), min(low, price)
                mid = _q(price)
                bids = tuple(OrderBookLevel(mid - TICK * (i + 1), Decimal(level_size)) for i in range(depth_levels))
                asks = tuple(OrderBookLevel(mid + TICK * (i + 1), Decimal(level_size)) for i in range(depth_levels))
                lines.append(json.dumps(encode(BookEvent(OrderBookSnapshot(symbol, ts, bids, asks, "synthetic", uid)))))
                uid += 1
                aggressor_buy = s % 2 == 0
                trade_price = asks[0].price if aggressor_buy else bids[0].price
                tick = Tick(symbol, ts + timedelta(milliseconds=500), trade_price, Decimal("0.3"), "buy" if aggressor_buy else "sell", "synthetic", not aggressor_buy, str(uid))
                lines.append(json.dumps(encode(TradeEvent(tick))))
                volume += 0.3
            bar = MarketSnapshot(symbol, bar_start.isoformat().replace("+00:00", "Z"), open_price, high, low, price, volume, "synthetic")
            lines.append(json.dumps(encode(BarEvent(bar, bar_start + timedelta(minutes=1)))))
            minute += 1
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def write_config(path: Path, ledger: Path, **overrides: object) -> Path:
    risk = {"risk_fraction": 0.01, "max_position_fraction": 0.5, "max_daily_loss_fraction": 0.5, "max_drawdown_fraction": 0.5}
    risk.update(overrides.pop("risk", {}))  # type: ignore[arg-type]
    entries = {"atr_period": 14, "stop_atr_multiple": 2.0, "take_profit_r": 3.0, "max_entry_slippage_bps": 20, "max_exit_slippage_bps": 50, "reentry_cooldown_bars": 2, "trailing_stop": False}
    entries.update(overrides.pop("entries", {}))  # type: ignore[arg-type]
    ops = {"health_port": 0, "equity_interval_seconds": 10, "reconcile_interval_seconds": 30, "flatten_on_shutdown": False, "flatten_on_kill": True, "anomaly_threshold": 50}
    ops.update(overrides.pop("ops", {}))  # type: ignore[arg-type]
    strategy = overrides.pop("strategy", {"name": "breakout_ignition", "params": {"lookback": 5, "threshold": 0.002}})
    checkpoint = checkpoint_paths(ledger)
    checkpoint.update(overrides.pop("checkpoint", {}))  # type: ignore[arg-type]
    config = {
        "mode": "paper",
        "symbol": "BTCUSDT",
        "starting_cash": 10000,
        "strategy": strategy,
        "risk": risk,
        "execution": {"fee_bps": 10, "slippage_bps": 5, "quantity_step": 0.001, "minimum_quantity": 0.001, "minimum_notional": 5},
        "paper": {
            "venue": "binance",
            "symbols": ["BTCUSDT"],
            "interval": "1m",
            "warmup_bars": 40,
            "quote_asset": "USDT",
            "ledger_path": str(ledger),
            "instruments": {"BTCUSDT": {"base": "BTC", "quote": "USDT", "tick_size": 0.01, "quantity_step": 0.001, "minimum_quantity": 0.001, "minimum_notional": 5}},
            "simulator": {"maker_fee_bps": 2, "taker_fee_bps": 10, "latency_ms": 75, "fee_mode": "received", "queue_participation": 1.0},
            "entries": entries,
            "pretrade": {"max_order_notional": 5000, "max_gross_exposure_fraction": 0.9, "max_spread_bps": 25, "max_book_age_seconds": 5, "price_band_bps": 100, "max_open_orders_per_symbol": 2, "max_orders_per_minute": 30},
            "ops": ops,
            "checkpoint": checkpoint,
        },
    }
    import yaml

    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return path


def checkpoint_paths(ledger: Path) -> dict[str, str]:
    """Test checkpoint key material, outside the ledger's directory: one
    signing key and trust file per directory, an anchor log per ledger."""
    from persistence.checkpoint import SigningKey, write_trusted_roots

    keys = ledger.parent / "checkpoint_keys"
    key_path, trust_path = keys / "signing.pem", keys / "trusted.json"
    if not key_path.exists():
        write_trusted_roots(trust_path, [SigningKey.generate(key_path)])
    anchor = ledger.parent / "anchors" / f"{ledger.stem}.anchors.jsonl"
    return {"authority": "local_simulated", "anchor_log_path": str(anchor), "signing_key_path": str(key_path), "trusted_keys_path": str(trust_path)}
