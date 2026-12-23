from __future__ import annotations

import json
import logging
from pathlib import Path

from core.config import load_config
from core.exceptions import VolatilityGhostError
from strategies.registry import available_strategies

logger = logging.getLogger("volatility_ghost.sanity")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        config = load_config(Path("config/settings.yaml"))
        if config.strategy.name not in available_strategies():
            raise ValueError(f"unregistered strategy: {config.strategy.name}")
    except (OSError, ValueError, VolatilityGhostError) as exc:
        logger.error(json.dumps({"event": "sanity_check_failed", "error": str(exc)}))
        return 1
    logger.info(
        json.dumps(
            {
                "event": "sanity_check_passed",
                "mode": config.mode.value,
                "symbol": config.symbol,
                "strategy": config.strategy.name,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
