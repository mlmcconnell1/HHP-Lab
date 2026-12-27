#!/usr/bin/env python3
"""Provider hook adapter and launch-scoped hook configuration helpers."""

import argparse
import json
import os
import shlex
import sys
from pathlib import Path

import pulse


def _identifiers(payload):
    turn_id = payload.get("turn_id")
    session_id = payload.get("session_id")
    return {key: value for key, value in (("turn_id", turn_id), ("session_id", session_id))
            if value is not None}


def event_report(payload, provider):
    event = payload.get("hook_event_name") or payload.get("event") or ""
    ids = _identifiers(payload)
    if event in {"SessionStart", "session_start"}:
        return "unknown", "session_started", ids
    if event in {"UserPromptSubmit", "user_prompt_submit"}:
        return "working", "prompt_submitted", ids
    if event in {"PermissionRequest", "permission_request"}:
        return "approval", "permission_requested", ids
    if event in {"Stop", "stop"}:
        return "ready", "turn_stopped", ids
    if event in {"Interrupt", "StopFailure", "interrupt", "stop_failure"}:
        return "unknown", event.lower(), ids
    if event in {"Notification", "notification"}:
        kind = payload.get("notification_type") or payload.get("type") or ""
        if kind == "permission_prompt":
            return "approval", "permission_notification", ids
        if kind in {"elicitation_dialog", "elicitation_url_dialog"}:
            return "question", "elicitation_notification", ids
    return None


def process_payload(payload, bundle, provider):
    if payload.get("agent_id"):
        return pulse.read_status(bundle)
    hook_event = payload.get("hook_event_name") or payload.get("event") or ""
    result = event_report(payload, provider)
    if result is None:
        return None
    state, event, ids = result
    current = pulse.read_status(bundle)
    session_id = ids.get("session_id")
    if current and current.get("session_id") and session_id and current["session_id"] != session_id:
        return current
    if current and current.get("state") == "approval" and event in {
            "permission_requested", "permission_notification"}:
        return current
    if current and current.get("state") == "ready" and hook_event in {"Notification", "notification"}:
        kind = payload.get("notification_type") or payload.get("type") or ""
        if kind == "permission_prompt":
            return current
    return pulse.report(bundle, state, event, **ids)


def codex_hooks_json(script_path):
    """Return stable Codex hook definitions for explicit operator review."""
    command = "python3 " + shlex.quote(str(Path(script_path).resolve()))
    return {"hooks": {
        event: [{"hooks": [{"type": "command", "command": command}]}]
        for event in ("SessionStart", "UserPromptSubmit", "PermissionRequest", "Stop", "Interrupt")
    }}


def codex_inline_config(script_path):
    command = "python3 " + shlex.quote(str(Path(script_path).resolve()))
    return ["hooks.%s=[{hooks=[{type=\"command\",command=%s}]}]" % (event, json.dumps(command))
            for event in ("SessionStart", "UserPromptSubmit", "PermissionRequest", "Stop", "Interrupt")]


def claude_settings(script_path):
    command = "python3 " + shlex.quote(str(Path(script_path).resolve()))
    events = ("SessionStart", "UserPromptSubmit", "PermissionRequest", "Stop", "StopFailure", "Interrupt", "Notification")
    return {"hooks": {
        event: [{"hooks": [{"type": "command", "command": command, "timeout": 3}]}]
        for event in events
    }}


def _main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--bundle", default=os.environ.get("PULSE_BUNDLE"))
    parser.add_argument("--provider", default=os.environ.get("PULSE_PROVIDER", "unknown"))
    parser.add_argument("--emit-codex-hooks", metavar="SCRIPT")
    parser.add_argument("--emit-codex-config", metavar="SCRIPT")
    parser.add_argument("--emit-claude-settings", metavar="SCRIPT")
    args = parser.parse_args(argv)
    if args.emit_codex_hooks:
        print(json.dumps(codex_hooks_json(args.emit_codex_hooks), indent=2))
        return 0
    if args.emit_codex_config:
        print("\n".join(codex_inline_config(args.emit_codex_config)))
        return 0
    if args.emit_claude_settings:
        print(json.dumps(claude_settings(args.emit_claude_settings), indent=2))
        return 0
    if not args.bundle:
        print("pulse_hooks: PULSE_BUNDLE or --bundle is required", file=sys.stderr)
        return 2
    try:
        payload = json.load(sys.stdin)
        process_payload(payload, args.bundle, args.provider)
    except Exception as exc:  # Reporting must not disrupt the provider.
        print("pulse_hooks: status report failed: " + str(exc), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
