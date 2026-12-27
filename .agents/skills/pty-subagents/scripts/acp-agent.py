#!/usr/bin/env python3
"""Supervised ACP v1 transport helper.

Speaks Agent Client Protocol v1 (stdio transport) to an ACP agent launched as a
subprocess, and exposes a newline-delimited JSON control/event interface on its
own stdin/stdout so an orchestrating agent can supervise the session:

  control (stdin)   {"cmd":"start","argv":[...],"cwd":"/abs","sessionId":null}
                     {"cmd":"prompt","commandId":1,"text":"..."}
                     {"cmd":"permission","id":12,"response":{"outcome":"selected","optionId":"allow-once"}}
                     {"cmd":"cancel"}
                     {"cmd":"shutdown"}

  events (stdout)   {"event":"ready","sessionId":"...","agentInfo":{...}}
                     {"event":"update","sessionId":"...","update":{...}}
                     {"event":"permission","id":12,"sessionId":"...","toolCall":{...},"options":[...]}
                     {"event":"result","commandId":1,"sessionId":"...","stopReason":"end_turn"}
                     {"event":"error","commandId":null,"fatal":true,"code":"...","message":"..."}
                     {"event":"exit","reason":"...","status":0,"signal":null}

The agent's stderr is passed through untouched and never parsed. The helper:
- launches the agent by argv without a shell;
- initializes protocol version/capabilities, creates a session with an absolute
  cwd, or loads an explicitly requested session when the agent advertises
  loadSession;
- permits one prompt at a time, forwarding session updates and permission
  requests while a prompt RPC is pending (never auto-approving anything);
- validates permission replies against the pending request and offered options;
- makes cancellation explicit: sends session/cancel and answers pending
  permission requests with the "cancelled" outcome;
- rejects agent RPCs it does not implement (-32601 method not found);
- treats malformed protocol, RPC errors, unexpected EOF/child exit (including
  exit 0 while a request is pending), unsupported resume/version, and timeouts
  as failures - never as successful completion.

Only the owned child process is cleaned up; no files are deleted. All waits are
bounded (see ACP_* environment variables). Exit code 0 = clean shutdown.
"""

import json
import os
import signal
import subprocess
import sys
import threading
import time
import math
import queue
import select
import argparse
from pathlib import Path

try:
    import pulse
except ImportError:  # Pulse is optional for legacy invocations.
    pulse = None

PROTOCOL_VERSION = 1
CLIENT_NAME = "agentenv-acp-helper"
CLIENT_VERSION = "1.0.0"

# JSON-RPC / ACP error codes used on the wire.
ERR_METHOD_NOT_FOUND = -32601
ERR_REQUEST_CANCELLED = -32800

# Internal error codes surfaced in "error" events.
CODE_TIMEOUT = "timeout"
CODE_UNEXPECTED_EOF = "unexpected_eof"
CODE_AGENT_EXITED = "agent_exited"
CODE_MALFORMED = "malformed_protocol"
CODE_RPC_ERROR = "rpc_error"
CODE_UNSUPPORTED_VERSION = "unsupported_version"
CODE_UNSUPPORTED_RESUME = "unsupported_resume"
CODE_INVALID_PERMISSION = "invalid_permission"
CODE_BAD_COMMAND = "bad_command"
CODE_STATE = "state_error"
CODE_INTERNAL = "internal"


def _env_float(name, default):
    try:
        value = float(os.environ.get(name, default))
    except (TypeError, ValueError):
        value = float(default)
    return value if math.isfinite(value) and value > 0 else float(default)


INIT_TIMEOUT = _env_float("ACP_INIT_TIMEOUT", 30.0)
TURN_TIMEOUT = _env_float("ACP_TURN_TIMEOUT", 600.0)
SHUTDOWN_TIMEOUT = _env_float("ACP_SHUTDOWN_TIMEOUT", 10.0)
KILL_TIMEOUT = _env_float("ACP_KILL_TIMEOUT", 5.0)
WRITE_TIMEOUT = _env_float("ACP_WRITE_TIMEOUT", 5.0)
MAX_LINE_BYTES = 4 * 1024 * 1024


class AcpError(Exception):
    """Raised for control-protocol errors; carries the event code."""

    def __init__(self, code, message, fatal=False):
        super().__init__(message)
        self.code = code
        self.message = message
        self.fatal = fatal


class AcpClient:
    """Drives one ACP agent subprocess over stdio."""

    def __init__(self, argv, cwd, requested_session_id, requested_model_id=None,
                 pulse_bundle=None):
        self.argv = list(argv)
        self.cwd = cwd
        self.requested_session_id = requested_session_id
        self.requested_model_id = requested_model_id
        self.pulse_bundle = pulse_bundle
        self._pulse_lock = threading.Lock()
        self.proc = None
        self._emit_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._responses = {}            # agent rpc id -> response object
        self._pending_prompts = {}      # agent rpc id -> control commandId
        self._pending_permissions = {}  # agent rpc id -> permission info
        self._active_prompt = None      # (commandId, agent rpc id)
        self._session_id = None
        self._agent_info = None
        self._capabilities = {}
        self._eof = False
        self._child_rc = None
        self._fatal = None              # (code, message) after fatal failure
        self._started = False
        self._shutdown = False
        self._cancelling = False
        self._finished = False       # session ended (fatal or clean)
        self._exit_emitted = False
        self._ended = threading.Event()
        self._sent_wait_ids = set()  # ids of requests we await a response for
        self._rpc_seq = 2

    def pulse_report(self, state, event, **fields):
        if self.pulse_bundle is None or pulse is None:
            return
        try:
            with self._pulse_lock:
                pulse.report(self.pulse_bundle, state, event, **fields)
        except Exception as exc:
            # Disable a broken reporter so every permission reply doesn't
            # have to wait for the same failed file operation.
            self.pulse_bundle = None
            print(f"Pulse reporting unavailable ({type(exc).__name__}). Use ACP events.",
                  file=sys.stderr, flush=True)

    # ------------------------------------------------------------- emit

    def emit(self, event):
        with self._emit_lock:
            sys.stdout.write(json.dumps(event) + "\n")
            sys.stdout.flush()

    def emit_error(self, code, message, fatal, command_id=None):
        self.emit({
            "event": "error",
            "commandId": command_id,
            "fatal": fatal,
            "code": code,
            "message": message,
        })

    # -------------------------------------------------- agent transport

    def _spawn(self):
        try:
            self.proc = subprocess.Popen(
                self.argv,
                cwd=self.cwd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=None,  # agent stderr stays separate (passed through)
                text=False,
                bufsize=0,
            )
        except (OSError, ValueError) as exc:
            raise AcpError(CODE_INTERNAL,
                           "failed to launch agent subprocess: %s" % exc,
                           fatal=True)
        self._started = True
        os.set_blocking(self.proc.stdin.fileno(), False)
        threading.Thread(target=self._reader, name="acp-agent-reader",
                         daemon=True).start()

    def _send(self, msg):
        if self.proc is None or self.proc.stdin is None:
            raise AcpError(CODE_STATE, "agent not running", fatal=True)
        with self._write_lock:
            try:
                data = (json.dumps(msg) + "\n").encode("utf-8")
                view = memoryview(data)
                deadline = time.monotonic() + WRITE_TIMEOUT
                while view:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise AcpError(CODE_TIMEOUT, "timed out writing to agent", fatal=True)
                    _, writable, _ = select.select([], [self.proc.stdin], [], remaining)
                    if not writable:
                        raise AcpError(CODE_TIMEOUT, "timed out writing to agent", fatal=True)
                    written = os.write(self.proc.stdin.fileno(), view)
                    view = view[written:]
            except AcpError:
                raise
            except (BrokenPipeError, OSError) as exc:
                raise AcpError(CODE_AGENT_EXITED,
                               "failed to write to agent stdin: %s" % exc,
                               fatal=True)



    def _reader(self):
        """Read agent stdout lines; dispatch responses/notifications/requests."""
        try:
            while True:
                raw_line = self.proc.stdout.readline(MAX_LINE_BYTES + 2)
                if raw_line == b"":
                    self._on_agent_eof()
                    return
                if len(raw_line) > MAX_LINE_BYTES + 1 or not raw_line.endswith(b"\n"):
                    self._on_protocol_error("agent message exceeds the line limit or lacks newline")
                    return
                try:
                    line = raw_line.decode("utf-8", "strict")
                except UnicodeDecodeError:
                    self._on_protocol_error("agent wrote invalid UTF-8 to stdout")
                    return
                line = line.rstrip("\n")
                if not line.strip():
                    continue  # tolerate blank lines; not protocol data
                try:
                    msg = json.loads(line)
                except ValueError:
                    self._on_protocol_error("agent wrote a non-JSON line to stdout")
                    continue
                if not isinstance(msg, dict):
                    self._on_protocol_error("agent wrote a non-object JSON message")
                    continue
                if "method" in msg:
                    self._on_agent_request_or_notification(msg)
                else:
                    self._on_agent_response(msg)
        except Exception as exc:  # pragma: no cover - defensive
            self._on_protocol_error("reader failure: %s" % exc)

    def _on_agent_eof(self):
        with self._lock:
            if self._exit_emitted:
                self._pending_prompts.clear()
                self._pending_permissions.clear()
                self._active_prompt = None
                self._cond.notify_all()
                return
            self._eof = True
            self._child_rc = self.proc.poll() if self.proc else None
            clean = self._shutdown
            pending_prompts = dict(self._pending_prompts)
            self._pending_prompts.clear()
            self._pending_permissions.clear()
            self._active_prompt = None
            if not clean:
                self._fatal = (CODE_AGENT_EXITED,
                               "agent closed stdout unexpectedly")
        if not clean:
            code = CODE_UNEXPECTED_EOF if self._child_rc is None else CODE_AGENT_EXITED
            message = "agent closed stdout while %s pending" % (
                "requests were" if pending_prompts else "idle")
            self.pulse_report("exited", "agent_exit", session_id=self._session_id,
                              reason="agent_exited")
            self.emit_error(code, message, fatal=True)
            for rpc_id, command_id in pending_prompts.items():
                self.emit_error(code, message, fatal=True, command_id=command_id)
            reason = "agent_exited" if self._child_rc is not None else "eof"
            self._stop_child(reason)
            return
        self._stop_child("shutdown")

    def _on_protocol_error(self, message):
        with self._lock:
            if self._fatal is not None:
                return
            self._fatal = (CODE_MALFORMED, message)
            pending_prompts = dict(self._pending_prompts)
            self._pending_prompts.clear()
            self._pending_permissions.clear()
            self._active_prompt = None
        self.pulse_report("exited", "protocol_error", session_id=self._session_id)
        self.emit_error(CODE_MALFORMED, message, fatal=True)
        for rpc_id, command_id in pending_prompts.items():
            self.emit_error(CODE_MALFORMED, message, fatal=True,
                            command_id=command_id)
        self._stop_child("fatal")
        self._ended.set()
        with self._cond:
            self._cond.notify_all()

    def _on_agent_request_or_notification(self, msg):
        method = msg.get("method")
        params = msg.get("params") or {}
        if msg.get("jsonrpc") != "2.0" or not isinstance(params, dict):
            self._on_protocol_error("agent request/notification has invalid JSON-RPC envelope")
            return
        if "id" in msg and (not isinstance(msg["id"], (str, int))
                             or isinstance(msg["id"], bool)):
            self._on_protocol_error("agent request has invalid id")
            return
        if "id" in msg:
            # A request from the agent: only permission requests are implemented.
            if method == "session/request_permission":
                self._on_request_permission(msg["id"], params)
            else:
                self._reject_agent_rpc(msg["id"], method)
            return
        # Notification.
        if method == "session/update":
            session_id = params.get("sessionId")
            if self._session_id is not None and session_id != self._session_id:
                self._on_protocol_error("session/update has unexpected sessionId")
                return
            self.emit({"event": "update",
                       "sessionId": session_id,
                       "update": params.get("update")})
        # Other notifications ($/cancel_request, ...) are intentionally ignored.

    def _on_request_permission(self, rpc_id, params):
        if not isinstance(rpc_id, (str, int)) or isinstance(rpc_id, bool):
            self._on_protocol_error("permission request has invalid id")
            return
        options = params.get("options") or []
        if not isinstance(options, list):
            self._on_protocol_error("permission request options must be a list")
            return
        info = {
            "sessionId": params.get("sessionId"),
            "toolCall": params.get("toolCall"),
            "options": options,
            "answered": False,
        }
        with self._lock:
            if rpc_id in self._pending_permissions:
                duplicate = True
            else:
                duplicate = False
            cancel_now = self._cancelling or self._finished
            if self._active_prompt is None and not cancel_now:
                outside_turn = True
            else:
                outside_turn = False
            if not duplicate and not cancel_now:
                self._pending_permissions[rpc_id] = info
        if duplicate:
            self._on_protocol_error("agent reused a pending permission request id")
            return
        if outside_turn:
            self._on_protocol_error("permission request arrived outside an active prompt")
            return
        if cancel_now:
            self._send({"jsonrpc": "2.0", "id": rpc_id,
                        "result": {"outcome": {"outcome": "cancelled"}}})
            return
        self.pulse_report("approval", "permission_requested",
                          session_id=info["sessionId"])
        self.emit({"event": "permission", "id": rpc_id,
                   "sessionId": info["sessionId"],
                   "toolCall": info["toolCall"],
                   "options": options})

    def _reject_agent_rpc(self, rpc_id, method):
        self._send({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "error": {
                "code": ERR_METHOD_NOT_FOUND,
                "message": "method not implemented by client: %s" % method,
            },
        })

    def _on_agent_response(self, msg):
        rpc_id = msg.get("id")
        if rpc_id is None or not isinstance(rpc_id, (str, int)) or isinstance(rpc_id, bool):
            self._on_protocol_error("agent response has missing or invalid id")
            return
        if msg.get("jsonrpc") != "2.0":
            self._on_protocol_error(
                "agent response has invalid jsonrpc version %r"
                % msg.get("jsonrpc"))
            return
        if ("result" in msg) == ("error" in msg):
            self._on_protocol_error(
                "agent response must contain exactly one of result/error")
            return
        with self._lock:
            if rpc_id not in self._sent_wait_ids:
                unmatched = True
            elif rpc_id in self._responses:
                unmatched = True
            else:
                unmatched = False
                self._responses[rpc_id] = msg
                self._cond.notify_all()
        if unmatched:
            self._on_protocol_error(
                "agent response id %r does not match any outstanding request"
                % (rpc_id,))

    # ---------------------------------------------------------- waiting

    def _wait_response(self, rpc_id, timeout):
        """Block until an agent response for rpc_id arrives.

        Returns the full JSON-RPC response object. Raises AcpError on timeout,
        unexpected EOF, or fatal protocol failure.
        """
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                if rpc_id in self._responses:
                    self._sent_wait_ids.discard(rpc_id)
                    return self._responses.pop(rpc_id)
                if self._fatal is not None:
                    code, message = self._fatal
                    raise AcpError(code, message, fatal=True)
                if self._eof:
                    raise AcpError(
                        CODE_AGENT_EXITED if self._child_rc is not None
                        else CODE_UNEXPECTED_EOF,
                        "agent process ended while waiting for response",
                        fatal=True)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._sent_wait_ids.discard(rpc_id)
                    raise AcpError(CODE_TIMEOUT,
                                   "timed out waiting for agent response",
                                   fatal=False)
                self._cond.wait(remaining)

    # -------------------------------------------------- init / session

    def initialize_and_create_session(self):
        """Run initialize + session setup; emits ready or fatal error events."""
        try:
            self._spawn()
            self._initialize()
            session_id = self._setup_session()
            self._session_id = session_id
            if self.requested_model_id:
                self._set_model(session_id)
        except AcpError as exc:
            self._fatal = (exc.code, exc.message)
            self.pulse_report("exited", "startup_error")
            self.emit_error(exc.code, exc.message, fatal=True)
            self._stop_child("fatal")
            self._ended.set()
            return
        self.pulse_report("unknown", "session_ready", session_id=session_id)
        self.emit({"event": "ready",
                   "sessionId": session_id,
                   "agentInfo": self._agent_info,
                   "modelId": self.requested_model_id})

    def _initialize(self):
        with self._lock:
            self._sent_wait_ids.add(0)
        self._send({
            "jsonrpc": "2.0",
            "id": 0,
            "method": "initialize",
            "params": {
                "protocolVersion": PROTOCOL_VERSION,
                "clientCapabilities": {},
                "clientInfo": {
                    "name": CLIENT_NAME,
                    "version": CLIENT_VERSION,
                },
            },
        })
        resp = self._wait_response(0, INIT_TIMEOUT)
        if "error" in resp:
            self._raise_rpc_error(resp["error"], fatal=True)
        result = resp.get("result")
        if not isinstance(result, dict):
            raise AcpError(CODE_MALFORMED,
                           "agent returned a non-object initialize result", fatal=True)
        if result.get("protocolVersion") != PROTOCOL_VERSION:
            raise AcpError(CODE_UNSUPPORTED_VERSION,
                           "agent negotiated protocol version %r; this helper "
                           "only supports %d" % (result.get("protocolVersion"),
                                                PROTOCOL_VERSION),
                           fatal=True)
        # authMethods advertises the authentication methods an agent can use
        # (e.g. Cline with a configured provider always sends a non-empty list);
        # it is not a demand to authenticate here, so it is not a blocker.
        self._agent_info = result.get("agentInfo")
        capabilities = result.get("agentCapabilities", {})
        if not isinstance(capabilities, dict):
            raise AcpError(CODE_MALFORMED,
                           "agentCapabilities must be an object", fatal=True)
        self._capabilities = capabilities

    def _setup_session(self):
        if self.requested_session_id:
            if not self._capabilities.get("loadSession"):
                raise AcpError(CODE_UNSUPPORTED_RESUME,
                               "agent does not advertise loadSession; cannot "
                               "resume session %r" % self.requested_session_id,
                               fatal=True)
            method = "session/load"
            params = {"sessionId": self.requested_session_id,
                      "cwd": self.cwd, "mcpServers": []}
        else:
            method = "session/new"
            params = {"cwd": self.cwd, "mcpServers": []}
        with self._lock:
            self._sent_wait_ids.add(1)
        self._send({"jsonrpc": "2.0", "id": 1,
                    "method": method, "params": params})
        resp = self._wait_response(1, INIT_TIMEOUT)
        if "error" in resp:
            self._raise_rpc_error(resp["error"], fatal=True)
        result = resp.get("result")
        if not isinstance(result, dict):
            raise AcpError(CODE_RPC_ERROR,
                           "agent returned a non-object result for %s" % method,
                           fatal=True)
        returned = result.get("sessionId")
        if method == "session/new":
            if not isinstance(returned, str) or not returned:
                raise AcpError(CODE_RPC_ERROR,
                               "agent returned no sessionId for %s" % method,
                               fatal=True)
            return returned
        # session/load: the session id is already known from the request; a
        # returned id is optional, but if present it must match.
        if returned is not None and returned != self.requested_session_id:
            raise AcpError(CODE_RPC_ERROR,
                           "agent returned sessionId %r for load of %r"
                           % (returned, self.requested_session_id),
                           fatal=True)
        return self.requested_session_id

    def _set_model(self, session_id):
        with self._lock:
            self._sent_wait_ids.add(2)
        self._send({"jsonrpc": "2.0", "id": 2,
                    "method": "session/set_model",
                    "params": {"sessionId": session_id,
                               "modelId": self.requested_model_id}})
        resp = self._wait_response(2, INIT_TIMEOUT)
        if "error" in resp:
            self._raise_rpc_error(resp["error"], fatal=True)
        if not isinstance(resp.get("result"), dict):
            raise AcpError(CODE_RPC_ERROR,
                           "agent returned invalid result for session/set_model",
                           fatal=True)

    # --------------------------------------------------------- prompts

    def claim_prompt(self, command_id):
        if self._session_id is None:
            raise AcpError(CODE_STATE, "no session; send start first")
        if self._finished or self._fatal is not None:
            raise AcpError(CODE_STATE, "session terminated; cannot send prompt")
        rpc_id = self._next_rpc_id()
        with self._lock:
            if self._active_prompt is not None:
                raise AcpError(CODE_STATE,
                               "a prompt is already in progress; one at a time")
            self._pending_prompts[rpc_id] = command_id
            self._active_prompt = (command_id, rpc_id)
            self._cancelling = False
            self._sent_wait_ids.add(rpc_id)
        self.pulse_report("unknown", "input_sent", session_id=self._session_id,
                          turn_id=command_id)
        self.pulse_report("working", "prompt_dispatched", session_id=self._session_id,
                          turn_id=command_id)
        return rpc_id

    def prompt(self, command_id, text, rpc_id):
        try:
            self._send({
            "jsonrpc": "2.0",
            "id": rpc_id,
            "method": "session/prompt",
            "params": {
                "sessionId": self._session_id,
                "prompt": [{"type": "text", "text": text}],
            },
            })
        except AcpError as exc:
            self._finish_prompt(rpc_id)
            self._report_fatal_turn(command_id, exc.message)
            return
        try:
            resp = self._wait_response(rpc_id, TURN_TIMEOUT)
        except AcpError as exc:
            self._finish_prompt(rpc_id)
            if exc.code == CODE_TIMEOUT:
                self._report_fatal_turn(command_id, exc.message, exc.code)
            elif not self._shutdown:
                self.emit_error(exc.code, exc.message, fatal=exc.fatal, command_id=command_id)
            return
        self._finish_prompt(rpc_id)
        if "error" in resp:
            err = resp["error"]
            if isinstance(err, dict) and err.get("code") == ERR_REQUEST_CANCELLED:
                self.pulse_report("ready", "prompt_cancelled", session_id=self._session_id,
                                  turn_id=command_id)
                self.emit({"event": "result", "commandId": command_id,
                           "sessionId": self._session_id,
                           "stopReason": "cancelled"})
                return
            if not self._shutdown:
                self.pulse_report("ready", "prompt_error", session_id=self._session_id,
                                  turn_id=command_id)
                self.emit_error(CODE_RPC_ERROR,
                                "agent RPC error %s: %s"
                                % (err.get("code") if isinstance(err, dict) else "?",
                                   err.get("message") if isinstance(err, dict) else err),
                                fatal=False, command_id=command_id)
            return
        result = resp.get("result")
        stop_reason = result.get("stopReason") if isinstance(result, dict) else None
        if not isinstance(stop_reason, str) or not stop_reason:
            # Never invent a stop reason: a malformed result is a protocol
            # failure, not successful completion.
            self._report_fatal_turn(command_id,
                                    "agent returned malformed prompt result "
                                    "(missing/invalid stopReason)")
            return
        self.pulse_report("ready", "turn_completed", session_id=self._session_id,
                          turn_id=command_id)
        self.emit({"event": "result", "commandId": command_id,
                   "sessionId": self._session_id,
                   "stopReason": stop_reason})

    def _report_fatal_turn(self, command_id, message, code=CODE_MALFORMED):
        with self._lock:
            if self._fatal is None:
                self._fatal = (code, message)
        self.pulse_report("exited", "prompt_error", session_id=self._session_id,
                          turn_id=command_id)
        self.emit_error(code, message, fatal=True,
                        command_id=command_id)
        self._stop_child("fatal")
        with self._cond:
            self._cond.notify_all()

    def _finish_prompt(self, rpc_id):
        with self._lock:
            self._pending_prompts.pop(rpc_id, None)
            if self._active_prompt and self._active_prompt[1] == rpc_id:
                self._active_prompt = None
            # Permission requests belong to a turn; drop stale ones now that the
            # turn resolved. Unanswered ones are never auto-approved.
            for pid in list(self._pending_permissions):
                if not self._pending_permissions[pid]["answered"]:
                    del self._pending_permissions[pid]

    def _next_rpc_id(self):
        with self._lock:
            self._rpc_seq += 1
            return self._rpc_seq

    @staticmethod
    def _raise_rpc_error(error_obj, fatal):
        if isinstance(error_obj, dict):
            code = error_obj.get("code")
            message = error_obj.get("message")
        else:
            code, message = None, str(error_obj)
        raise AcpError(CODE_RPC_ERROR,
                       "agent RPC error %s: %s" % (code, message),
                       fatal=fatal)

    # ------------------------------------------------------- permissions

    def respond_permission(self, rpc_id, response):
        if self._finished:
            raise AcpError(CODE_STATE,
                           "session terminated; cannot answer permission")
        with self._lock:
            info = self._pending_permissions.get(rpc_id)
            if info is None:
                raise AcpError(CODE_STATE, "no pending permission request with id %r" % (rpc_id,))
            if info["answered"]:
                raise AcpError(CODE_STATE,
                               "permission request %r already answered"
                               % (rpc_id,))
            if info["sessionId"] != self._session_id:
                raise AcpError(CODE_INVALID_PERMISSION,
                               "permission request belongs to another session")
        outcome = response.get("outcome") if isinstance(response, dict) else None
        if outcome == "cancelled":
            payload = {"outcome": "cancelled"}
        elif outcome == "selected":
            option_id = response.get("optionId") if isinstance(response, dict) else None
            offered = [o.get("optionId") for o in info["options"] if isinstance(o, dict)]
            if option_id is None or option_id not in offered:
                raise AcpError(CODE_INVALID_PERMISSION,
                               "optionId %r is not among offered options %r"
                               % (option_id, offered))
            payload = {"outcome": "selected", "optionId": option_id}
        else:
            raise AcpError(CODE_INVALID_PERMISSION,
                           "decision outcome must be 'selected' or "
                           "'cancelled', got %r" % outcome)
        with self._lock:
            if info["answered"]:
                raise AcpError(CODE_STATE, "permission request %r already answered" % rpc_id)
            info["answered"] = True
        self.pulse_report("unknown", "input_sent", session_id=self._session_id,
                          turn_id=self._active_prompt[0] if self._active_prompt else None)
        with self._lock:
            other_pending = any(not item["answered"] for key, item in self._pending_permissions.items()
                                if key != rpc_id)
            active = self._active_prompt
        self.pulse_report("approval" if other_pending else "working",
                          "permission_replied", session_id=self._session_id,
                          turn_id=active[0] if active else None)
        try:
            self._send({"jsonrpc": "2.0", "id": rpc_id,
                        "result": {"outcome": payload}})
        except AcpError:
            with self._lock:
                self._pending_permissions.pop(rpc_id, None)
            raise
        with self._lock:
            self._pending_permissions.pop(rpc_id, None)

    # ------------------------------------------------------- cancellation

    def send_cancel(self, notify=True):
        """Send session/cancel (if a prompt is active) and answer pending
        permission requests with the cancelled outcome, per ACP v1."""
        if self._finished:
            return
        with self._lock:
            self._cancelling = True
            active = self._active_prompt
        if active is not None:
            self.pulse_report("unknown", "input_sent", session_id=self._session_id,
                              turn_id=active[0])
            self.pulse_report("working", "cancel_sent", session_id=self._session_id,
                              turn_id=active[0])
        if notify and self._session_id is not None:
            self._send({"jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {"sessionId": self._session_id}})
        with self._lock:
            pending = [(pid, info) for pid, info in self._pending_permissions.items()
                       if not info["answered"]]
            for pid, info in pending:
                info["answered"] = True
        for pid, info in pending:
            self._send({"jsonrpc": "2.0", "id": pid,
                        "result": {"outcome": {"outcome": "cancelled"}}})
            with self._lock:
                self._pending_permissions.pop(pid, None)

    # ------------------------------------------------------- shutdown

    def _stop_child(self, reason):
        """Bounded cleanup of the owned child; idempotent, emits exit once."""
        with self._lock:
            if self._exit_emitted:
                return
            self._exit_emitted = True
            self._finished = True
            proc = self.proc
        if proc is None:
            self.pulse_report("exited", "agent_exit", reason=reason)
            self.emit({"event": "exit", "reason": reason,
                       "status": None, "signal": None})
            self._ended.set()
            return
        try:
            if proc.stdin is not None:
                try:
                    proc.stdin.close()
                except OSError:
                    pass
            try:
                proc.wait(timeout=SHUTDOWN_TIMEOUT)
            except subprocess.TimeoutExpired:
                try:
                    proc.terminate()
                    proc.wait(timeout=KILL_TIMEOUT)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=KILL_TIMEOUT)
        except Exception:
            pass
        with self._lock:
            self._child_rc = proc.returncode
            self._exit_emitted = True
        if self._child_rc is not None and self._child_rc < 0:
            exit_reason = "killed_by_helper"
        else:
            exit_reason = reason
        self.pulse_report("exited", "agent_exit", session_id=self._session_id,
                          reason=exit_reason, status=self._child_rc)
        self.emit({"event": "exit", "reason": exit_reason,
                   "status": self._child_rc, "signal": None})
        self._ended.set()

    def shutdown(self):
        if self.proc is None:
            return
        self._shutdown = True
        if not self._finished:
            try:
                self.send_cancel(notify=True)
            except AcpError:
                pass
        self._stop_child("shutdown")


def emit_pre_client(code, message):
    print(json.dumps({"event": "error", "commandId": None,
                      "fatal": False, "code": code, "message": message}),
          flush=True)


def parse_start(ctrl):
    argv = ctrl.get("argv")
    if not isinstance(argv, list) or not argv or not all(
            isinstance(a, str) and a for a in argv):
        raise AcpError(CODE_BAD_COMMAND,
                       "start requires non-empty argv list of strings")
    cwd = ctrl.get("cwd", os.getcwd())
    if not isinstance(cwd, str) or not os.path.isabs(cwd) or not os.path.isdir(cwd):
        raise AcpError(CODE_BAD_COMMAND,
                       "cwd must be an existing absolute directory: %r" % cwd)
    session_id = ctrl.get("sessionId")
    if session_id is not None and (not isinstance(session_id, str) or not session_id):
        raise AcpError(CODE_BAD_COMMAND, "sessionId must be a non-empty string or null")
    model_id = ctrl.get("modelId")
    if model_id is not None and (not isinstance(model_id, str) or not model_id):
        raise AcpError(CODE_BAD_COMMAND, "modelId must be a non-empty string or null")
    return argv, cwd, session_id, model_id


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name")
    parser.add_argument("--scratch")
    args = parser.parse_args()
    if args.scratch and not args.name:
        parser.error("--scratch requires --name")
    pulse_bundle = None
    if args.name is not None:
        if not args.name or args.name in (".", "..") or os.path.basename(args.name) != args.name:
            parser.error("--name must be a single non-empty path component")
        scratch = args.scratch or os.environ.get("PTY_AGENTS_DIR") or os.path.join(
            os.environ.get("TMPDIR", "/tmp"), "pty-subagents")
        pulse_bundle = Path(scratch).expanduser().resolve() / args.name
        try:
            pulse_bundle.mkdir(mode=0o700, parents=True, exist_ok=False)
        except FileExistsError:
            parser.error(f"worker bundle already exists: {pulse_bundle}")
        except OSError as exc:
            print(f"Pulse bundle unavailable ({type(exc).__name__}). Use ACP events.",
                  file=sys.stderr, flush=True)
            pulse_bundle = None
        if pulse_bundle is not None:
            try:
                pulse.initialize(pulse_bundle, "acp")
            except Exception as exc:
                print(f"Pulse initialization failed ({type(exc).__name__}). Use ACP events.",
                      file=sys.stderr, flush=True)
                pulse_bundle = None
    client = None
    running = False

    def shutdown_on_exit(signum, frame):
        if client is not None:
            try:
                client.shutdown()
            except Exception:
                pass
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, shutdown_on_exit)
    signal.signal(signal.SIGINT, shutdown_on_exit)
    controls = queue.Queue()

    def read_controls():
        while True:
            line = sys.stdin.readline(MAX_LINE_BYTES + 1)
            controls.put(line)
            if line == "":
                return

    threading.Thread(target=read_controls, name="acp-control-reader", daemon=True).start()
    try:
        while True:
            try:
                line = controls.get(timeout=0.1)
            except queue.Empty:
                if client is not None and client._ended.is_set():
                    break
                continue
            if line == "":
                break
            if len(line.encode("utf-8", "replace")) > MAX_LINE_BYTES or not line.endswith("\n"):
                if client is not None:
                    client.emit_error(CODE_BAD_COMMAND, "control message exceeds the line limit", fatal=False)
                else:
                    emit_pre_client(CODE_BAD_COMMAND, "control message exceeds the line limit")
                continue
            line = line.strip()
            if not line:
                continue
            try:
                ctrl = json.loads(line)
            except ValueError:
                if client is not None:
                    client.emit_error(CODE_BAD_COMMAND,
                                      "control line is not valid JSON", fatal=False)
                else:
                    emit_pre_client(CODE_BAD_COMMAND,
                                    "control line is not valid JSON")
                continue
            if not isinstance(ctrl, dict):
                if client is not None:
                    client.emit_error(CODE_BAD_COMMAND,
                                      "control message must be an object", fatal=False)
                continue
            cmd = ctrl.get("cmd")
            try:
                if cmd == "start":
                    if client is not None:
                        raise AcpError(CODE_STATE, "already started")
                    argv, cwd, session_id, model_id = parse_start(ctrl)
                    client = AcpClient(argv, cwd, session_id, model_id, pulse_bundle)
                    client.initialize_and_create_session()
                    running = True
                elif cmd == "prompt":
                    if client is None:
                        raise AcpError(CODE_STATE, "no start command yet")
                    command_id = ctrl.get("commandId")
                    text = ctrl.get("text")
                    if (not isinstance(command_id, int) or isinstance(command_id, bool)
                            or not isinstance(text, str)):
                        raise AcpError(CODE_BAD_COMMAND,
                                       "prompt requires int commandId and string text")
                    # Run the turn on a worker so the control loop keeps
                    # reading stdin and can answer permission requests while the
                    # prompt is pending. Claim synchronously to preserve control
                    # message order; only sending/waiting runs in the worker.
                    rpc_id = client.claim_prompt(command_id)
                    def prompt_worker(owned_client, owned_command_id, owned_text,
                                      owned_rpc_id):
                        try:
                            owned_client.prompt(owned_command_id, owned_text,
                                                owned_rpc_id)
                        except AcpError as exc:
                            if not owned_client._shutdown:
                                owned_client.emit_error(exc.code, exc.message,
                                                  fatal=exc.fatal,
                                                  command_id=owned_command_id)
                    threading.Thread(target=prompt_worker,
                                     args=(client, command_id, text, rpc_id),
                                     daemon=True).start()
                elif cmd == "permission":
                    if client is None:
                        raise AcpError(CODE_STATE, "no start command yet")
                    rpc_id = ctrl.get("id")
                    response = ctrl.get("response")
                    valid_id = (isinstance(rpc_id, int) and not isinstance(rpc_id, bool)) or (
                        isinstance(rpc_id, str) and rpc_id)
                    if not valid_id or not isinstance(response, dict):
                        raise AcpError(CODE_BAD_COMMAND,
                                       "permission requires id (int or string) "
                                       "and response object")
                    client.respond_permission(rpc_id, response)
                elif cmd == "cancel":
                    if client is None:
                        raise AcpError(CODE_STATE, "no start command yet")
                    client.send_cancel(notify=True)
                elif cmd == "shutdown":
                    if client is not None:
                        client.shutdown()
                    running = False
                    break
                else:
                    raise AcpError(CODE_BAD_COMMAND,
                                   "unknown control command: %r" % cmd)
            except AcpError as exc:
                cmd_id = ctrl.get("commandId") if isinstance(ctrl.get("commandId"), int) else None
                if client is not None:
                    client.emit_error(exc.code, exc.message, fatal=exc.fatal,
                                      command_id=cmd_id)
                    if exc.fatal:
                        with client._lock:
                            if client._fatal is None:
                                client._fatal = (exc.code, exc.message)
                        client._stop_child("fatal")
                else:
                    emit_pre_client(exc.code, exc.message)
        if client is not None and running:
            client.shutdown()
        if client is not None and client._exit_emitted and not client._ended.is_set():
            client._ended.wait(SHUTDOWN_TIMEOUT + (2 * KILL_TIMEOUT) + 1)
    except KeyboardInterrupt:
        pass
    if client is not None and (
            client._fatal is not None or
            (client._shutdown and client._child_rc not in (0, None))):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
