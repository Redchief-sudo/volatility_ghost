#!/usr/bin/env bash
set -euo pipefail

echo '{"event":"startup_rejected","reason":"live runtime is not enabled until reconciliation and user-stream supervision are wired"}' >&2
exit 2
