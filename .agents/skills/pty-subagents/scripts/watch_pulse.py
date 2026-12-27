#!/usr/bin/env python3
"""Pulse aware polling used by watch-any.sh."""

import argparse
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import time


ACTIONABLE = {"approval", "question", "ready", "exited"}


def pulse_status(bundle):
    try:
        import pulse
        value = pulse.read_status(bundle)
        return value if isinstance(value, dict) else None
    except (ImportError, OSError, ValueError, TypeError, json.JSONDecodeError):
        return None


def workers(scratch, names):
    if names:
        candidates = [(name, scratch / name) for name in names]
    else:
        candidates = [(path.name, path) for path in sorted(scratch.iterdir())
                      if path.is_dir() and not path.name.startswith(".")]
    return [(name, bundle) for name, bundle in candidates
            if bundle.is_dir() and ((bundle / "raw.log").exists() or (bundle / "status.json").exists())]


def summary(scratch, names):
    now = time.time()
    rows = []
    for name, bundle in workers(scratch, names):
        status = pulse_status(bundle)
        if status is None:
            rows.append({"worker": name, "provider": "unknown", "state": "unsupported", "age": None})
            continue
        try:
            timestamp = float(status["timestamp"])
            if not math.isfinite(timestamp):
                raise ValueError("non-finite timestamp")
            age = max(0, int(now - timestamp))
            rows.append({"worker": name, "provider": status.get("provider", "unknown"), "state": status.get("state", "unknown"), "age": age})
        except (KeyError, TypeError, ValueError):
            rows.append({"worker": name, "provider": "unknown", "state": "malformed", "age": None})
    return rows


def load_cursors(path):
    try:
        data = json.loads(path.read_text())
        if not isinstance(data, dict) or not isinstance(data.get("events", {}), dict) or not isinstance(data.get("quiet", {}), dict):
            return {"events": {}, "quiet": {}}
        events = {}
        for name, identity in data.get("events", {}).items():
            if (isinstance(name, str) and isinstance(identity, list) and len(identity) == 2
                    and isinstance(identity[0], str) and isinstance(identity[1], int)
                    and not isinstance(identity[1], bool) and identity[1] >= 0):
                events[name] = identity
        quiet = {}
        for name, signature in data.get("quiet", {}).items():
            if isinstance(name, str) and (signature is None or (isinstance(signature, int) and not isinstance(signature, bool) and signature >= 0)):
                quiet[name] = signature
        return {"events": events, "quiet": quiet}
    except (OSError, ValueError, TypeError):
        return {"events": {}, "quiet": {}}


def save_cursors(path, cursors):
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        json.dump(cursors, stream, sort_keys=True)
    os.replace(stream.name, path)


def pulse_event(row, now, quiet):
    status = row["status"]
    try:
        timestamp = float(status["timestamp"])
        sequence = int(status["sequence"])
        if not math.isfinite(timestamp) or timestamp > now + 5 or sequence < 1:
            return None
        state = str(status["state"]).lower()
        if state not in ACTIONABLE:
            return None
        return {"worker": row["worker"], "reason": state, "event": status.get("event", ""),
                "sequence": sequence, "launch_id": status.get("launch_id", "")}
    except (KeyError, TypeError, ValueError):
        return None


def watch(scratch, names, quiet, interval, maxwait):
    cursor_path = scratch / ".watch-any-cursors.json"
    cursors = load_cursors(cursor_path)
    start = time.time()
    raw_seen = {}
    while True:
        now = time.time()
        pending = []
        quiet_candidate = None
        for name, bundle in workers(scratch, names):
            status = pulse_status(bundle)
            acknowledged_actionable = False
            if status is not None:
                ev = pulse_event({"worker": name, "status": status}, now, quiet)
                identity = [ev["launch_id"], ev["sequence"]] if ev else None
                acknowledged_actionable = bool(ev and identity == cursors["events"].get(name))
                if ev and identity != cursors["events"].get(name):
                    pending.append((name, ev))
            if status and status.get("event") == "session_ready":
                continue
            raw = bundle / "raw.log"
            try:
                size = raw.stat().st_size
                old = raw_seen.get(name)
                if old is None or old[0] != size:
                    raw_seen[name] = (size, now)
            except OSError:
                size = None
                old = raw_seen.get(name)
                if old is None:
                    raw_seen[name] = (None, now)
            old = raw_seen.get(name)
            healthy = False
            if status is not None:
                try:
                    timestamp = float(status["timestamp"])
                    healthy = math.isfinite(timestamp) and 0 <= now - timestamp <= max(quiet, 60) and str(status["state"]).lower() == "working"
                except (KeyError, TypeError, ValueError):
                    pass
            quiet_signature = old[0] if old is not None else None
            if (old is not None and not healthy and not acknowledged_actionable and now - old[1] >= quiet
                    and cursors["quiet"].get(name, object()) != quiet_signature):
                quiet_candidate = (name, quiet_signature)
        if pending:
            # Persist all observed actionable events together, so simultaneous
            # workers are consumed as one wake and a restart cannot skip peers.
            for name, ev in pending:
                cursors["events"][name] = [ev["launch_id"], ev["sequence"]]
            save_cursors(cursor_path, cursors)
            for _, ev in pending:
                print(json.dumps(ev, sort_keys=True), flush=True)
            return 0
        if quiet_candidate:
            name, signature = quiet_candidate
            cursors["quiet"][name] = signature
            save_cursors(cursor_path, cursors)
            detail = f"raw.log={signature}" if signature is not None else "raw.log=missing"
            print(f"QUIET: {name} after {int(now-start)}s ({detail})", flush=True)
            return 0
        if now - start >= maxwait:
            print("MAXWAIT reached", flush=True)
            return 0
        time.sleep(min(interval, maxwait - (now - start)))


def main(argv=None):
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument("--status", action="store_true", help="print worker/provider/state/age summary")
    parser.add_argument("--scratch", default=os.environ.get("PTY_AGENTS_DIR", str(Path(os.environ.get("TMPDIR", "/tmp")) / "pty-subagents")))
    parser.add_argument("names", nargs="*")
    args = parser.parse_args(argv)
    scratch = Path(args.scratch)
    if not scratch.is_dir():
        print(f"watch-any.sh: scratch directory does not exist: {scratch}", file=sys.stderr)
        return 1
    if any(not n or n in {".", ".."} or "/" in n for n in args.names):
        print("watch-any.sh: invalid NAME", file=sys.stderr)
        return 2
    if args.status:
        print(json.dumps(summary(scratch, args.names), sort_keys=True))
        return 0
    try:
        quiet, interval, maxwait = (int(os.environ.get(k, d)) for k, d in (("QUIET", "30"), ("INTERVAL", "5"), ("MAXWAIT", "1800")))
        if quiet < 0 or interval < 1 or maxwait < 0:
            raise ValueError
    except ValueError:
        print("watch-any.sh: QUIET, MAXWAIT, and INTERVAL must be non-negative/positive integers", file=sys.stderr)
        return 2
    return watch(scratch, args.names, quiet, interval, maxwait)


if __name__ == "__main__":
    raise SystemExit(main())
