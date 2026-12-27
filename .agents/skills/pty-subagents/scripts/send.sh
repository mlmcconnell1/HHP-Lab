#!/usr/bin/env bash
# Send keystrokes to one launched worker.
# Usage: send.sh [--scratch DIR] NAME [--enter|--esc|TEXT...]
set -euo pipefail

usage() { echo "usage: $0 [--scratch DIR] NAME [--enter|--esc|TEXT...]" >&2; }
scratch=${PTY_AGENTS_DIR:-${TMPDIR:-/tmp}/pty-subagents}
while (($#)); do
  case $1 in
    --scratch) (($# >= 2)) || { usage; exit 2; }; scratch=$2; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    --) shift; break ;;
    *) break ;;
  esac
done
(( $# >= 1 )) || { usage; exit 2; }
name=$1; shift
[[ -n $name && $name != . && $name != .. && $name != */* ]] || { echo "send.sh: invalid NAME" >&2; exit 2; }
input=$scratch/$name/in.stream
[[ -f $input && -w $input ]] || { echo "send.sh: input stream is not writable: $input" >&2; exit 1; }
(( $# >= 1 )) || { usage; exit 2; }
case $1 in
  --enter|--esc) (($# == 1)) || { usage; exit 2; } ;;
esac
pulse=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/pulse.py
if [[ -f $scratch/$name/status.json ]]; then
  if ! PYTHONDONTWRITEBYTECODE=1 python3 "$pulse" report "$scratch/$name" unknown input_sent >/dev/null 2>&1; then
    echo "send.sh: Pulse input invalidation failed; continuing with send" >&2
  fi
fi

case $1 in
  --enter)
    printf '\r' >> "$input"
    ;;
  --esc)
    printf '\033' >> "$input"
    ;;
  *)
    text=$1; shift
    while (($#)); do text+=" $1"; shift; done
    printf '%s' "$text" >> "$input"
    sleep "${SEND_DELAY:-0.5}"
    printf '\r' >> "$input"
    ;;
esac
