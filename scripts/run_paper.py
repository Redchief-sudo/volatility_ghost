from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from core.exceptions import ConfigurationError
from runtime.bootstrap import run_paper


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the continuous paper-trading runtime")
    parser.add_argument("--config", type=Path, default=Path("config/settings.yaml"))
    parser.add_argument("--simulated-checkpoints", action="store_true",
                        help="accept paper.checkpoint.authority local_simulated; this run's evidence is SIMULATED")
    args = parser.parse_args(argv)
    try:
        return asyncio.run(run_paper(args.config, simulated_checkpoints=args.simulated_checkpoints))
    except ConfigurationError as exc:
        print(f'{{"event":"startup_rejected","error":"{exc}"}}', file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
