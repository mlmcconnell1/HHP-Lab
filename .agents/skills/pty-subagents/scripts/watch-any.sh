#!/usr/bin/env bash
# Exit when a selected worker reports an actionable Pulse event or its raw log
# has been quiet. Usage: watch-any.sh [--scratch DIR] [NAME...]
set -euo pipefail

script_dir=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
exec python3 "$script_dir/watch_pulse.py" "$@"
