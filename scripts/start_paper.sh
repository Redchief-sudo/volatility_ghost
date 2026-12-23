#!/usr/bin/env bash
# Continuous paper trading: live venue market data, simulated execution.
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -m scripts.run_paper --config "${VG_CONFIG:-config/settings.yaml}" "$@"
