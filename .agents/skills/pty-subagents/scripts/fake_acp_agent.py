#!/usr/bin/env python3
"""Fake ACP v1 stdio agent used by test_acp_agent.py.

Not a real agent - it implements just enough of ACP v1 to exercise the
supervised helper (scripts/acp-agent.py). Behavior is selected with the
FAKE_ACP_BEHAVIOR environment variable (inherited from the helper subprocess).
Every message received from the client is echoed to stderr as an "RCV" line,
which lets tests assert what the helper actually sent on the wire.

Never deletes files; exits cleanly on stdin EOF.
"""

import json
import os
import sys

BEHAVIOR = os.environ.get("FAKE_ACP_BEHAVIOR", "normal")
SID = "sess-1"
PERM_ID = "p-1"  # string id on purpose: ACP allows string request ids
print("FAKE_PID=%d" % os.getpid(), file=sys.stderr, flush=True)


def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def recv():
    line = sys.stdin.readline()
    if not line:
        return None
    try:
        return json.loads(line)
    except ValueError:
        return {"_raw": line.strip()}


def rcv(msg):
    print("RCV " + json.dumps(msg), file=sys.stderr, flush=True)


# -- initialize handshake -------------------------------------------------
init = recv()
if init is None or init.get("method") != "initialize":
    print("FATAL expected initialize first", file=sys.stderr, flush=True)
    sys.exit(2)
rcv(init)

if BEHAVIOR == "never_init":
    sys.stdin.readline()
    sys.exit(0)
if BEHAVIOR == "init_error":
    send({"jsonrpc": "2.0", "id": init["id"],
          "error": {"code": -32000, "message": "denied"}})
    sys.exit(0)
if BEHAVIOR == "bad_init_version":
    send({"jsonrpc": "2.0", "id": init["id"], "result": {
        "protocolVersion": 2,
        "agentCapabilities": {},
        "agentInfo": {"name": "fake"}}})
    sys.exit(0)
if BEHAVIOR == "null_init_result":
    send({"jsonrpc": "2.0", "id": init["id"], "result": None})
    sys.exit(0)
if BEHAVIOR == "bad_capabilities":
    send({"jsonrpc": "2.0", "id": init["id"], "result": {
        "protocolVersion": 1, "agentCapabilities": [],
        "agentInfo": {"name": "fake"}}})
    sys.exit(0)

caps = {"loadSession": False} if BEHAVIOR == "no_load_capability" \
    else {"loadSession": True}
# authMethods is advertised (as Cline does), not required.
send({"jsonrpc": "2.0", "id": init["id"], "result": {
    "protocolVersion": 1,
    "agentCapabilities": caps,
    "authMethods": ["prompt"],
    "agentInfo": {"name": "fake-acp-agent", "version": "1.0"}}})

# -- session loop ----------------------------------------------------------
active_prompt = None
active_permissions = []
prompt_number = 0
cancel_requested = False
for line in sys.stdin:
    if not line.strip():
        continue
    try:
        msg = json.loads(line)
    except ValueError:
        continue
    rcv(msg)
    method = msg.get("method")

    if method == "session/new":
        send({"jsonrpc": "2.0", "id": msg["id"],
              "result": {"sessionId": SID}})
    elif method == "session/load":
        SID = msg["params"]["sessionId"]
        send({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
    elif method == "session/set_model":
        if BEHAVIOR == "set_model_error":
            send({"jsonrpc": "2.0", "id": msg["id"],
                  "error": {"code": -32000, "message": "unknown model"}})
        else:
            send({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
    elif method == "session/prompt":
        if BEHAVIOR == "never_answer_prompt":
            continue  # hang until EOF
        if BEHAVIOR == "malformed_line":
            sys.stdout.write("this is not json\n")
            sys.stdout.flush()
            continue
        if BEHAVIOR == "bad_jsonrpc":
            send({"jsonrpc": "1.0", "id": msg["id"],
                  "result": {"stopReason": "end_turn"}})
            continue
        if BEHAVIOR == "unmatched_id":
            send({"jsonrpc": "2.0", "id": 99999,
                  "result": {"stopReason": "end_turn"}})
            continue
        if BEHAVIOR == "duplicate_response":
            response = {"jsonrpc": "2.0", "id": msg["id"],
                        "result": {"stopReason": "end_turn"}}
            send(response)
            send(response)
            continue
        if BEHAVIOR == "invalid_utf8":
            sys.stdout.buffer.write(b"\xff\xfe\n")
            sys.stdout.buffer.flush()
            continue
        if BEHAVIOR == "unknown_request":
            send({"jsonrpc": "2.0", "id": "unknown-1",
                  "method": "client/unsupported", "params": {}})
        if BEHAVIOR == "no_stop_reason":
            send({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
            continue
        if BEHAVIOR == "prompt_rpc_error":
            send({"jsonrpc": "2.0", "id": msg["id"],
                  "error": {"code": -32001, "message": "boom"}})
            continue
        if BEHAVIOR == "exit_mid_prompt":
            sys.exit(0)  # vanish without answering the prompt

        # Each prompt waits on its permission and then returns to this outer
        # loop, allowing a later prompt to run in the same session.
        active_prompt = msg["id"]
        prompt_number += 1
        active_permissions = ["p-%d" % prompt_number]
        cancel_requested = False
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": SID,
            "update": {"kind": "agent_message_chunk",
                       "content": [{"type": "text", "text": "hi"}]}}})
        send({"jsonrpc": "2.0", "id": active_permissions[0],
              "method": "session/request_permission",
              "params": {"sessionId": ("other-session" if BEHAVIOR == "wrong_permission_session" else SID),
                         "toolCall": {"toolCallId": "call_1",
                                      "title": "Read file",
                                      "kind": "read", "status": "pending"},
                         "options": [{"optionId": "allow-once",
                                      "name": "Allow once",
                                      "kind": "allow_once"},
                                     {"optionId": "reject-once",
                                      "name": "Reject once",
                                      "kind": "reject_once"}]}})
        if BEHAVIOR == "multiple_permissions":
            active_permissions.append("p-%d-b" % prompt_number)
            send({"jsonrpc": "2.0", "id": active_permissions[1],
                  "method": "session/request_permission",
                  "params": {"sessionId": SID,
                             "toolCall": {"toolCallId": "call_2", "title": "Write file",
                                          "kind": "edit", "status": "pending"},
                             "options": [{"optionId": "allow-once", "name": "Allow once",
                                          "kind": "allow_once"},
                                         {"optionId": "reject-once", "name": "Reject once",
                                          "kind": "reject_once"}]}})
    elif method == "session/cancel":
        cancel_requested = True
    elif msg.get("id") in active_permissions and active_prompt is not None:
        outcome = msg.get("result", {}).get("outcome", {})
        if outcome.get("outcome") == "cancelled" or cancel_requested:
            send({"jsonrpc": "2.0", "id": active_prompt,
                  "error": {"code": -32800, "message": "request cancelled"}})
            active_prompt = None
            active_permissions = []
            cancel_requested = False
            continue
        active_permissions.remove(msg["id"])
        if active_permissions:
            continue
        else:
            send({"jsonrpc": "2.0", "id": active_prompt,
                  "result": {"stopReason": "end_turn"}})
        active_prompt = None
        cancel_requested = False
