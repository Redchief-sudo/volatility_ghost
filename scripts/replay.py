from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from core.logging_setup import setup_logging
from runtime.bootstrap import run_replay


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay recorded market data through the paper runtime")
    parser.add_argument("recordings", nargs="+", type=Path, help="JSONL(.gz) files written by the recorder")
    parser.add_argument("--config", type=Path, default=Path("config/settings.yaml"))
    parser.add_argument("--ledger", type=Path, required=True, help="fresh ledger path for this replay")
    parser.add_argument("--output", type=Path, help="write final state JSON here")
    args = parser.parse_args(argv)
    if args.ledger.exists():
        print(f"refusing to reuse existing ledger {args.ledger}; replays must start clean", file=sys.stderr)
        return 2
    setup_logging(None, level="WARNING")
    state = asyncio.run(run_replay(args.config, args.recordings, ledger_path=args.ledger))
    text = json.dumps(state, indent=2, default=str)
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
