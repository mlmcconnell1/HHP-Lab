#!/usr/bin/env python3
"""Small, best-effort worker status pulse for PTY supervisors.

Shared contract for adjacent helpers:
  initialize(bundle, provider) -> snapshot dict
  report(bundle, state, event, **fields) -> snapshot dict
  read_status(bundle) -> snapshot dict or None

The bundle contains status.json (the current snapshot) and events.jsonl (one
accepted snapshot per line). Writers take an advisory lock on .pulse.lock,
append history, then atomically replace status.json. Snapshots contain state,
event, sequence, launch_id, provider, worker, timestamp (epoch seconds), and
optional turn_id/session_id. Unknown fields are ignored; prompts, tool payloads,
and credentials must never be passed here. A launch starts at sequence zero.

Use state=unknown,event=input_sent to invalidate readiness as soon as user input
is sent. This state is accepted from every non-exited state. Exited is terminal
for its launch. Other stale transitions are ignored: starting only initializes,
working cannot replace approval/question/ready, and ready cannot replace a
more specific approval/question state. A first session ID binds the launch;
foreign sessions are ignored. A different turn ID is accepted only after
input_sent, and the previous turn ID is then stale. Missing correlation IDs
remain absent; callers can add them later. Lock acquisition is bounded.

Reporting is intentionally best effort for supervisors: CLI failures do not
affect the worker process. On POSIX, flock serializes threads/processes sharing
the bundle. The lock file is persistent and must not be removed while in use.
"""

import argparse
import math
import fcntl
import json
import os
import tempfile
import time
import uuid
import errno
from pathlib import Path


STATES = {"starting", "working", "approval", "question", "ready", "exited", "unknown"}


def _bundle_path(bundle):
    return Path(bundle)


def _locked(bundle):
    path = _bundle_path(bundle)
    path.mkdir(parents=True, exist_ok=True)
    stream = (path / ".pulse.lock").open("a+")
    deadline = time.monotonic() + 2.0
    while True:
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                stream.close()
                raise
            if time.monotonic() >= deadline:
                stream.close()
                raise TimeoutError("timed out waiting for pulse bundle lock")
            time.sleep(0.01)
    return path, stream


def _read(path):
    try:
        with (path / "status.json").open(encoding="utf-8") as stream:
            value = json.load(stream)
        return value if _valid_snapshot(value) else None
    except (OSError, ValueError):
        return None


def read_status(bundle):
    """Return the current status snapshot, or None when it is absent/invalid."""
    return _read(_bundle_path(bundle))


def _valid_snapshot(value):
    if not isinstance(value, dict):
        return False
    required = ("state", "event", "sequence", "launch_id", "provider", "worker", "timestamp")
    if any(key not in value for key in required):
        return False
    return (isinstance(value["state"], str) and value["state"] in STATES
            and isinstance(value["event"], str)
            and isinstance(value["sequence"], int) and not isinstance(value["sequence"], bool)
            and value["sequence"] >= 0 and isinstance(value["launch_id"], str)
            and isinstance(value["provider"], str) and isinstance(value["worker"], str)
            and isinstance(value["timestamp"], (int, float))
            and 0 <= value["timestamp"] < 10**12
            and math.isfinite(value["timestamp"])
            and all(key not in value or isinstance(value[key], str)
                    for key in ("turn_id", "session_id")))


def _latest_event(path, launch_id=None):
    valid = []
    try:
        with (path / "events.jsonl").open(encoding="utf-8") as stream:
            for line in stream:
                try:
                    candidate = json.loads(line)
                except ValueError:
                    continue
                if not _valid_snapshot(candidate):
                    continue
                valid.append(candidate)
    except OSError:
        pass
    if not valid:
        return None
    selected_launch = launch_id or valid[-1]["launch_id"]
    matching = [item for item in valid if item["launch_id"] == selected_launch]
    return max(matching, key=lambda item: item["sequence"]) if matching else None


def _current(path):
    status = _read(path)
    history = _latest_event(path, status.get("launch_id") if status else None)
    if history is not None and (status is None or history["sequence"] > status["sequence"]):
        return history
    return status


def _write(path, snapshot):
    fd, name = tempfile.mkstemp(prefix=".status-", dir=str(path))
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        json.dump(snapshot, stream, separators=(",", ":"), sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(name, path / "status.json")


def _append(path, snapshot):
    with (path / "events.jsonl").open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(snapshot, separators=(",", ":"), sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def _snapshot(state, event, sequence, launch_id, provider, worker, fields):
    snap = {"state": state, "event": str(event), "sequence": sequence,
            "launch_id": launch_id, "provider": provider, "worker": worker,
            "timestamp": time.time()}
    for key in ("turn_id", "session_id"):
        if fields.get(key) is not None:
            snap[key] = str(fields[key])
    return snap


def initialize(bundle, provider):
    """Create a new launch and its initial starting snapshot."""
    path, lock = _locked(bundle)
    try:
        snap = _snapshot("starting", "initialized", 0, str(uuid.uuid4()),
                         str(provider), path.name, {})
        _append(path, snap)
        _write(path, snap)
        return snap
    finally:
        lock.close()


def _accepted(previous, state, event):
    if previous is None:
        return True
    if previous.get("state") == "exited":
        return False
    if state == "unknown" and event == "input_sent":
        return True
    old = previous.get("state")
    if state == "starting":
        return False
    if old == "approval" and state == "working" and event in {"permission_answered", "permission_resolved"}:
        return True
    if old in {"approval", "question"} and state in {"working", "ready"}:
        return False
    if old == "ready" and state == "working":
        return False
    return True


def report(bundle, state, event, **fields):
    """Append and publish a state event; ignored stale reports return current."""
    if state not in STATES:
        raise ValueError("unsupported pulse state: %s" % state)
    path, lock = _locked(bundle)
    try:
        previous = _current(path)
        requested_launch = fields.get("launch_id")
        if previous and requested_launch is not None and requested_launch != previous.get("launch_id"):
            return previous
        requested_session = fields.get("session_id")
        current_session = previous.get("session_id") if previous else None
        if requested_session is not None and current_session is not None and str(requested_session) != current_session:
            return previous
        requested_turn = fields.get("turn_id")
        current_turn = previous.get("turn_id") if previous else None
        # ACP knows the next command ID at dispatch. PTYs learn it at submit.
        # Permission replies retain the active ID.
        if (current_turn is not None and requested_turn is not None
                and str(requested_turn) != current_turn and event != "input_sent"
                and not (previous["event"] == "input_sent" and state == "working")):
            return previous
        if (previous and requested_turn is not None
                and str(requested_turn) == previous.get("closed_turn_id")
                and state != "working"):
            return previous
        if previous and str(event) == previous.get("event") and state == previous.get("state"):
            correlation = ("turn_id", "session_id")
            if (state == "approval" or any(fields.get(key) is not None for key in correlation)) and all(
                    fields.get(key) is None or str(fields[key]) == previous.get(key)
                    for key in correlation):
                return previous
        if previous and not _accepted(previous, state, str(event)):
            return previous
        if previous is None:
            previous = _snapshot("starting", "initialized", 0,
                                 str(requested_launch or uuid.uuid4()),
                                 str(fields.get("provider", "unknown")), path.name, {})
        snap = _snapshot(state, event, int(previous.get("sequence", 0)) + 1,
                         previous["launch_id"], previous.get("provider", "unknown"),
                         previous.get("worker", path.name), fields)
        for key in ("turn_id", "session_id"):
            if key not in fields and previous.get(key) is not None:
                snap[key] = previous[key]
        if event == "input_sent" and current_turn is not None:
            if previous["state"] == "ready" or previous.get("closed_turn_id") == current_turn:
                snap["closed_turn_id"] = current_turn
        _append(path, snap)
        _write(path, snap)
        return snap
    finally:
        lock.close()


def main(argv=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init")
    init.add_argument("bundle")
    init.add_argument("provider")
    rep = sub.add_parser("report")
    rep.add_argument("bundle")
    rep.add_argument("state", choices=sorted(STATES))
    rep.add_argument("event")
    rep.add_argument("--turn-id")
    rep.add_argument("--session-id")
    args = parser.parse_args(argv)
    result = (initialize(args.bundle, args.provider) if args.command == "init"
              else report(args.bundle, args.state, args.event,
                          **{k: v for k, v in vars(args).items()
                             if k in {"turn_id", "session_id"} and v is not None}))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
