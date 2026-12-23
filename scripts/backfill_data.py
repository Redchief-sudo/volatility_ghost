from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
from pathlib import Path

import aiohttp

from core.models import MarketSnapshot
from data.feeds.rest import RestMarketDataFeed

logger = logging.getLogger("volatility_ghost.backfill")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Download public OHLCV history")
    parser.add_argument("--exchange", choices=("binance", "bybit"), required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--interval", required=True)
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args()


def _write_csv(path: Path, bars: list[MarketSnapshot]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=("symbol", "timestamp", "open", "high", "low", "close", "volume"),
        )
        writer.writeheader()
        for bar in bars:
            writer.writerow(
                {
                    "symbol": bar.symbol,
                    "timestamp": bar.timestamp,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": bar.volume,
                }
            )


async def run(args: argparse.Namespace) -> int:
    async with aiohttp.ClientSession() as session:
        feed = RestMarketDataFeed(session)
        if args.exchange == "binance":
            bars = await feed.binance_bars(args.symbol, args.interval, args.limit)
        else:
            bars = await feed.bybit_bars(args.symbol, args.interval, args.limit)
    if not bars:
        logger.error(json.dumps({"event": "backfill_failed", "reason": "no valid bars"}))
        return 1
    await asyncio.to_thread(_write_csv, args.output, bars)
    logger.info(
        json.dumps(
            {
                "event": "backfill_complete",
                "exchange": args.exchange,
                "symbol": args.symbol.upper(),
                "bar_count": len(bars),
                "output": str(args.output),
            }
        )
    )
    return 0


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    return asyncio.run(run(parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
