#!/usr/bin/env bash
set -euo pipefail

exec python3 main.py --config config/settings.yaml "$@"
