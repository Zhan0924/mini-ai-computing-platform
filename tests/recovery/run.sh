#!/usr/bin/env bash
set -euo pipefail

# Assertions are test verdicts; ignore inherited PYTHONOPTIMIZE and leave no __pycache__.
exec python3 -EB "$(dirname -- "$0")/run.py" "$@"
