#!/usr/bin/env python3
"""Black-box tests for scripts/acp-agent.py using a fake ACP agent fixture.

The helper is run as a real subprocess (the pty-subagents supervision path);
the fake agent (fake_acp_agent.py) implements just enough ACP v1 to drive the
scenarios. No real API calls are made and nothing is deleted. The fake agent's
stderr echoes every message it receives ("RCV" lines), which lets these tests
assert exactly what the helper put on the wire.
"""

import json
import os
import queue
import select
import subprocess
import sys
import threading
import time
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
HELPER = SCRIPTS / "acp-agent.py"
FAKE = SCRIPTS / "fake_acp_agent.py"

START = {"cmd": "start", "argv": [sys.executable, str(FAKE)],
         "cwd": str(SCRIPTS)}


class TimeoutError(Exception):
    pass


class Harness:
    """Spawns the helper and drives its control/event NDJSON interface."""

    def __init__(self, behavior="normal", env=None, pulse_enabled=False):
        e = os.environ.copy()
        e["FAKE_ACP_BEHAVIOR"] = behavior
        if env:
            e.update(env)
        self.bundle = None
        command = [sys.executable, str(HELPER)]
        if pulse_enabled:
            self.bundle = Path(tempfile.mkdtemp(prefix="pulse-acp-")) / "worker"
            command += ["--name", self.bundle.name, "--scratch", str(self.bundle.parent)]
        self.proc = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True, bufsize=1, env=e)
        self.seen = []
        self.events_queue = queue.Queue()
        self.reader = threading.Thread(target=self._read_events, daemon=True)
        self.reader.start()

    def _read_events(self):
        for line in self.proc.stdout:
            if line.strip():
                try:
                    self.events_queue.put(json.loads(line))
                except ValueError as exc:
                    self.events_queue.put(exc)
        self.events_queue.put(None)

    def send(self, obj):
        self.proc.stdin.write(json.dumps(obj) + "\n")
        self.proc.stdin.flush()

    def next_event(self, timeout=8.0):
        try:
            ev = self.events_queue.get(timeout=timeout)
        except queue.Empty:
            raise TimeoutError("no event within %.1fs" % timeout)
        if isinstance(ev, Exception):
            raise ev
        if ev is None:
            return None
        self.seen.append(ev)
        return ev

    def events(self, event, timeout=8.0):
        """Wait for the first event with the given name."""
        while True:
            ev = self.next_event(timeout)
            if ev is None:
                return None
            if ev["event"] == event:
                return ev

    def currentderr(self):
        try:
            _, err = self.proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            _, err = self.proc.communicate()
        return err or ""

    def pulse_status(self):
        with (self.bundle / "status.json").open(encoding="utf-8") as stream:
            return json.load(stream)

    def wait_child_pid(self, timeout=5):
        ready, _, _ = select.select([self.proc.stderr], [], [], timeout)
        if not ready:
            raise TimeoutError("fake agent did not report its pid")
        line = self.proc.stderr.readline()
        if not line.startswith("FAKE_PID="):
            raise AssertionError("unexpected first fake-agent stderr line: %r" % line)
        return int(line.split("=", 1)[1])

    def assert_child_gone(self, pid):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)
        raise AssertionError("owned fake agent %d is still alive" % pid)

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        for stream in (self.proc.stdin, self.proc.stdout, self.proc.stderr):
            if stream is not None:
                stream.close()


class AcpHelperTest(unittest.TestCase):
    def setUp(self):
        self.harnesses = []

    def tearDown(self):
        for h in self.harnesses:
            h.close()

    def harness(self, behavior="normal", env=None):
        h = Harness(behavior, env)
        self.harnesses.append(h)
        return h

    def pulse_harness(self, behavior="normal"):
        h = Harness(behavior, pulse_enabled=True)
        self.harnesses.append(h)
        return h

    def start_and_ready(self, behavior="normal", session_id=None, model_id=None):
        h = self.harness(behavior)
        start = dict(START)
        if session_id is not None:
            start["sessionId"] = session_id
        if model_id is not None:
            start["modelId"] = model_id
        h.send(start)
        ready = h.events("ready")
        self.assertIsNotNone(ready, "expected ready event: %r" % h.seen)
        return h, ready

    # ------------------------------------------------------------- basic


    def test_authmethods_advertised_still_succeeds(self):
        # Cline 3.0.73 advertises non-empty authMethods with a configured
        # provider; that must not block session setup. The fake agent always
        # advertises ["prompt"], so simply reaching "ready" proves the helper
        # accepted it.
        h, ready = self.start_and_ready()
        self.assertEqual(ready["sessionId"], "sess-1")
        err = h.currentderr()
        self.assertIn('"method": "session/new"', err)

    def test_pulse_start_prompt_denial_and_completion(self):
        h = self.pulse_harness()
        h.send(START)
        self.assertEqual(h.events("ready")["sessionId"], "sess-1")
        status = h.pulse_status()
        self.assertEqual((status["state"], status["event"]), ("unknown", "session_ready"))
        h.send({"cmd": "prompt", "commandId": 70, "text": "hello"})
        permission = h.events("permission")
        status = h.pulse_status()
        self.assertEqual((status["state"], status["event"], status["turn_id"]),
                         ("approval", "permission_requested", "70"))
        h.send({"cmd": "permission", "id": permission["id"],
                "response": {"outcome": "selected", "optionId": "reject-once"}})
        self.assertEqual(h.events("result")["commandId"], 70)
        status = h.pulse_status()
        self.assertEqual((status["state"], status["event"]), ("ready", "turn_completed"))
        h.send({"cmd": "shutdown"})
        h.events("exit")
        self.assertEqual(h.pulse_status()["state"], "exited")

    def test_unusable_scratch_preserves_acp_protocol(self):
        # A regular file cannot contain a bundle, even under a privileged runner.
        commands = [START, {"cmd": "shutdown"}]
        result = subprocess.run(
            [sys.executable, str(HELPER), "--name", "worker", "--scratch", str(FAKE)],
            input="".join(json.dumps(c) + "\n" for c in commands),
            text=True, capture_output=True, timeout=8, check=True)
        self.assertEqual([json.loads(line)["event"] for line in result.stdout.splitlines()],
                         ["ready", "exit"])
        self.assertIn("Pulse bundle unavailable", result.stderr)

    def test_mixed_workers_report_both_turns_once(self):
        import pulse
        import pulse_hooks

        h = self.pulse_harness()
        h.send(START)
        self.assertIsNotNone(h.events("ready"))
        scratch = h.bundle.parent
        pty = scratch / "parser"
        pulse.initialize(pty, "codex")
        (pty / "raw.log").touch()
        legacy = scratch / "legacy"
        legacy.mkdir()
        (legacy / "raw.log").touch()

        def watch(*names, quiet=30):
            return subprocess.check_output(
                ["bash", str(SCRIPTS / "watch-any.sh"), "--scratch", str(scratch), *names],
                env=dict(os.environ, MAXWAIT="0", QUIET=str(quiet)), text=True, timeout=4
            ).strip()

        self.assertEqual(watch("worker", quiet=0), "MAXWAIT reached")
        for turn in ("1", "2"):
            if turn == "2":
                pulse.report(pty, "unknown", "input_sent")
            payload = {"session_id": "parser-session", "turn_id": turn}
            pulse_hooks.process_payload(dict(payload, hook_event_name="UserPromptSubmit"), pty, "codex")
            h.send({"cmd": "prompt", "commandId": int(turn), "text": "inspect"})
            permission = h.events("permission")
            pulse_hooks.process_payload(dict(payload, hook_event_name="Stop"), pty, "codex")
            events = [json.loads(line) for line in watch().splitlines()]
            self.assertEqual({e["worker"]: e["reason"] for e in events},
                             {"parser": "ready", "worker": "approval"})
            h.send({"cmd": "permission", "id": permission["id"],
                    "response": {"outcome": "selected", "optionId": "reject-once"}})
            self.assertEqual(h.events("result")["commandId"], int(turn))
            self.assertEqual(json.loads(watch())["event"], "turn_completed")
            self.assertEqual(watch("parser", "worker", quiet=0), "MAXWAIT reached")
        self.assertIn("QUIET: legacy", watch(quiet=0))
        h.send({"cmd": "shutdown"})
        self.assertIsNotNone(h.events("exit"))
        self.assertEqual(json.loads(watch())["reason"], "exited")

    def test_pulse_multiple_permissions_preserve_approval_until_last_reply(self):
        h = self.pulse_harness("multiple_permissions")
        h.send(START)
        h.events("ready")
        h.send({"cmd": "prompt", "commandId": 71, "text": "two tools"})
        permissions = [h.events("permission"), h.events("permission")]
        self.assertEqual(h.pulse_status()["state"], "approval")
        h.send({"cmd": "permission", "id": permissions[0]["id"],
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        deadline = time.monotonic() + 3
        while h.pulse_status()["event"] != "permission_replied" and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertEqual(h.pulse_status()["event"], "permission_replied")
        self.assertEqual(h.pulse_status()["state"], "approval")
        h.send({"cmd": "permission", "id": permissions[1]["id"],
                "response": {"outcome": "selected", "optionId": "reject-once"}})
        self.assertEqual(h.events("result")["commandId"], 71)
        self.assertEqual(h.pulse_status()["state"], "ready")
        h.send({"cmd": "shutdown"})
        h.events("exit")

    def test_pulse_cancel_resume_and_fatal_exit(self):
        h = self.pulse_harness()
        h.send(dict(START, sessionId="old-9"))
        h.events("ready")
        self.assertEqual(h.pulse_status()["session_id"], "old-9")
        h.send({"cmd": "prompt", "commandId": 72, "text": "cancel"})
        self.assertIsNotNone(h.events("permission"))
        h.send({"cmd": "cancel"})
        self.assertEqual(h.events("result")["stopReason"], "cancelled")
        self.assertEqual(h.pulse_status()["event"], "prompt_cancelled")
        h.send({"cmd": "shutdown"})
        h.events("exit")
        self.assertEqual(h.pulse_status()["state"], "exited")

        fatal = self.pulse_harness("exit_mid_prompt")
        fatal.send(START)
        fatal.events("ready")
        fatal.send({"cmd": "prompt", "commandId": 73, "text": "die"})
        fatal.events("error")
        fatal.events("exit")
        self.assertEqual(fatal.pulse_status()["state"], "exited")

    def test_initialize_handshake_and_session_new(self):
        h, ready = self.start_and_ready()
        self.assertEqual(ready["sessionId"], "sess-1")
        self.assertEqual(ready["agentInfo"]["name"], "fake-acp-agent")
        err = h.currentderr()
        self.assertIn('"method": "initialize"', err)
        self.assertIn('"protocolVersion": 1', err)
        self.assertIn('"clientCapabilities": {}', err)
        self.assertIn('"method": "session/new"', err)
        self.assertNotIn('"method": "session/load"', err)

    def test_session_load_uses_requested_id_and_empty_result(self):
        h, ready = self.start_and_ready(session_id="old-9")
        self.assertEqual(ready["sessionId"], "old-9")
        err = h.currentderr()
        self.assertIn('"method": "session/load"', err)
        self.assertIn('"sessionId": "old-9"', err)
        self.assertNotIn('"method": "session/new"', err)

    def test_optional_model_selection_is_applied_before_ready(self):
        h, ready = self.start_and_ready(model_id="mercury-3")
        self.assertEqual(ready["modelId"], "mercury-3")
        err = h.currentderr()
        self.assertIn('"method": "session/set_model"', err)
        self.assertIn('"modelId": "mercury-3"', err)

    def test_model_selection_error_prevents_ready(self):
        h = self.harness("set_model_error")
        start = dict(START, modelId="missing-model")
        h.send(start)
        err = h.events("error")
        self.assertEqual(err["code"], "rpc_error")
        self.assertTrue(err["fatal"])
        self.assertNotIn("ready", [e["event"] for e in h.seen])
        self.assertIsNotNone(h.events("exit"))

    def test_prompt_turn_success_with_forwarded_update(self):
        h, ready = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 7, "text": "hello"})
        upd = h.events("update")
        self.assertEqual(upd["sessionId"], "sess-1")
        self.assertEqual(upd["update"]["kind"], "agent_message_chunk")
        perm = h.events("permission")
        self.assertEqual(perm["id"], "p-1")  # string id
        self.assertEqual(perm["sessionId"], "sess-1")
        self.assertEqual(perm["toolCall"]["toolCallId"], "call_1")
        self.assertEqual(perm["options"][0]["optionId"], "allow-once")
        h.send({"cmd": "permission", "id": "p-1",
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        result = h.events("result")
        self.assertEqual(result["commandId"], 7)
        self.assertEqual(result["stopReason"], "end_turn")
        h.send({"cmd": "shutdown"})
        exit_ev = h.events("exit")
        self.assertEqual(exit_ev["reason"], "shutdown")
        self.assertEqual(exit_ev["status"], 0)
        # A clean shutdown must never produce fatal errors or duplicate exits.
        fatals = [e for e in h.seen if e["event"] == "error" and e["fatal"]]
        self.assertEqual(fatals, [])
        exits = [e for e in h.seen if e["event"] == "exit"]
        self.assertEqual(len(exits), 1)

    def test_permission_cancelled_outcome(self):
        h, ready = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 3, "text": "t"})
        perm = h.events("permission")
        h.send({"cmd": "permission", "id": perm["id"],
                "response": {"outcome": "cancelled"}})
        result = h.events("result")
        self.assertEqual(result["commandId"], 3)
        self.assertEqual(result["stopReason"], "cancelled")
        h.send({"cmd": "shutdown"})
        h.events("exit")
        self.assertIn('"outcome": {"outcome": "cancelled"}', h.currentderr())

    def test_invalid_permission_decision_keeps_request_pending(self):
        h, _ = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 31, "text": "read"})
        permission = h.events("permission")
        h.send({"cmd": "permission", "id": permission["id"],
                "response": {"outcome": "selected", "optionId": "not-offered"}})
        err = h.events("error")
        self.assertEqual(err["code"], "invalid_permission")
        h.send({"cmd": "permission", "id": permission["id"],
                "response": {"outcome": "selected", "optionId": "reject-once"}})
        self.assertEqual(h.events("result")["commandId"], 31)
        h.send({"cmd": "shutdown"})
        h.events("exit")
        wire = h.currentderr()
        self.assertIn('"optionId": "reject-once"', wire)
        self.assertNotIn('"optionId": "not-offered"', wire)

    def test_two_prompt_turns_run_in_one_session(self):
        h, ready = self.start_and_ready()
        self.assertEqual(ready["sessionId"], "sess-1")
        for command_id, text in ((41, "first turn"), (42, "second turn")):
            h.send({"cmd": "prompt", "commandId": command_id, "text": text})
            update = h.events("update")
            self.assertEqual(update["sessionId"], ready["sessionId"])
            permission = h.events("permission")
            h.send({"cmd": "permission", "id": permission["id"],
                    "response": {"outcome": "selected", "optionId": "allow-once"}})
            result = h.events("result")
            self.assertEqual(result["commandId"], command_id)
            self.assertEqual(result["stopReason"], "end_turn")
        h.send({"cmd": "shutdown"})
        h.events("exit")
        wire = h.currentderr()
        self.assertIn('"text": "first turn"', wire)
        self.assertIn('"text": "second turn"', wire)

    def test_unknown_agent_request_gets_method_not_found(self):
        h, _ = self.start_and_ready("unknown_request")
        h.send({"cmd": "prompt", "commandId": 43, "text": "t"})
        permission = h.events("permission")
        h.send({"cmd": "permission", "id": permission["id"],
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        self.assertEqual(h.events("result")["commandId"], 43)
        h.send({"cmd": "shutdown"})
        h.events("exit")
        self.assertIn('"code": -32601', h.currentderr())

    def test_permission_for_wrong_session_cannot_be_answered(self):
        h, _ = self.start_and_ready("wrong_permission_session")
        h.send({"cmd": "prompt", "commandId": 4, "text": "t"})
        permission = h.events("permission")
        h.send({"cmd": "permission", "id": permission["id"],
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        err = h.events("error")
        self.assertEqual(err["code"], "invalid_permission")

    def test_cancel_notification_answers_pending_permissions(self):
        h, ready = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 5, "text": "t"})
        h.events("permission")
        h.send({"cmd": "cancel"})
        result = h.events("result")
        self.assertEqual(result["commandId"], 5)
        self.assertEqual(result["stopReason"], "cancelled")
        err = h.currentderr()
        self.assertIn('"method": "session/cancel"', err)
        self.assertIn('"outcome": "cancelled"', err)

    def test_shutdown_resolves_pending_permissions(self):
        h, _ = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 12, "text": "t"})
        h.events("permission")
        h.send({"cmd": "shutdown"})
        exit_ev = h.events("exit")
        self.assertEqual(exit_ev["reason"], "shutdown")
        err = h.currentderr()
        self.assertIn('"method": "session/cancel"', err)
        self.assertIn('"outcome": "cancelled"', err)

    def test_concurrent_prompt_rejected_with_state_error(self):
        h, ready = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 1, "text": "a"})
        h.events("permission")
        h.send({"cmd": "prompt", "commandId": 2, "text": "b"})
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "state_error")
        self.assertFalse(err_ev["fatal"])
        self.assertEqual(err_ev["commandId"], 2)
        h.send({"cmd": "permission", "id": "p-1",
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        result = h.events("result")
        self.assertEqual(result["commandId"], 1)
        self.assertEqual(result["stopReason"], "end_turn")
        err = h.currentderr()
        self.assertEqual(err.count('"method": "session/prompt"'), 1)
        self.assertIn('"text": "a"', err)

    def test_prompt_rpc_error_is_non_fatal(self):
        h, ready = self.start_and_ready("prompt_rpc_error")
        h.send({"cmd": "prompt", "commandId": 9, "text": "t"})
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "rpc_error")
        self.assertFalse(err_ev["fatal"])
        self.assertEqual(err_ev["commandId"], 9)
        h.send({"cmd": "shutdown"})
        exit_ev = h.events("exit")
        self.assertEqual(exit_ev["reason"], "shutdown")

    # ------------------------------------------------- protocol failures

    def test_malformed_line_from_agent_is_fatal_and_self_cleanup(self):
        h, ready = self.start_and_ready("malformed_line")
        h.send({"cmd": "prompt", "commandId": 4, "text": "t"})
        # The helper emits one fatal error for the protocol violation plus one
        # for the affected prompt command; both arrive, in either order.
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "malformed_protocol")
        self.assertTrue(err_ev["fatal"])
        # The helper must tear the agent down on its own - no shutdown command
        # is sent to it here.
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))
        self.assertTrue(any(e["event"] == "error" and e["fatal"]
                            and e["commandId"] == 4 for e in h.seen),
                        "expected a fatal error attributed to commandId 4")
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)
        err = h.currentderr()
        pid = int(next(line.split("=", 1)[1] for line in err.splitlines()
                       if line.startswith("FAKE_PID=")))
        h.assert_child_gone(pid)

    def test_missing_stop_reason_is_fatal(self):
        h, ready = self.start_and_ready("no_stop_reason")
        h.send({"cmd": "prompt", "commandId": 6, "text": "t"})
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "malformed_protocol")
        self.assertTrue(err_ev["fatal"])
        self.assertEqual(err_ev["commandId"], 6)
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))

    def test_bad_jsonrpc_version_response_is_fatal(self):
        h, ready = self.start_and_ready("bad_jsonrpc")
        h.send({"cmd": "prompt", "commandId": 2, "text": "t"})
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "malformed_protocol")
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))

    def test_invalid_utf8_is_fatal(self):
        h, _ = self.start_and_ready("invalid_utf8")
        h.send({"cmd": "prompt", "commandId": 44, "text": "t"})
        err = h.events("error")
        self.assertEqual(err["code"], "malformed_protocol")
        self.assertIn("invalid UTF-8", err["message"])
        self.assertTrue(err["fatal"])
        h.events("exit")
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)

    def test_unmatched_response_id_is_fatal(self):
        h, ready = self.start_and_ready("unmatched_id")
        h.send({"cmd": "prompt", "commandId": 2, "text": "t"})
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "malformed_protocol")
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))

    def test_duplicate_response_id_is_fatal(self):
        h, _ = self.start_and_ready("duplicate_response")
        h.send({"cmd": "prompt", "commandId": 9, "text": "t"})
        err = h.events("error")
        self.assertEqual(err["code"], "malformed_protocol")
        self.assertTrue(err["fatal"])
        h.events("exit")
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)

    def test_bad_init_version_is_fatal(self):
        h = self.harness("bad_init_version")
        h.send(START)
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "unsupported_version")
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)

    def test_invalid_init_shapes_are_fatal(self):
        for behavior in ("null_init_result", "bad_capabilities"):
            with self.subTest(behavior=behavior):
                h = self.harness(behavior)
                h.send(START)
                err = h.events("error")
                self.assertEqual(err["code"], "malformed_protocol")
                self.assertTrue(err["fatal"])
                self.assertIsNotNone(h.events("exit"))
                h.proc.wait(timeout=5)
                self.assertNotEqual(h.proc.returncode, 0)

    def test_resume_without_load_capability_is_fatal(self):
        h = self.harness("no_load_capability")
        start = dict(START)
        start["sessionId"] = "old-1"
        h.send(start)
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "unsupported_resume")
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))
        err = h.currentderr()
        self.assertNotIn('"method": "session/load"', err)

    def test_init_rpc_error_is_fatal(self):
        h = self.harness("init_error")
        h.send(START)
        err_ev = h.events("error")
        self.assertEqual(err_ev["code"], "rpc_error")
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))

    def test_child_exit_mid_prompt_is_fatal(self):
        h, ready = self.start_and_ready("exit_mid_prompt")
        h.send({"cmd": "prompt", "commandId": 4, "text": "t"})
        err_ev = h.events("error")
        self.assertIn(err_ev["code"], ("agent_exited", "unexpected_eof"))
        self.assertTrue(err_ev["fatal"])
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("agent_exited", "eof"))
        # The prompt that was in flight must be attributed a fatal error too.
        self.assertTrue(any(e["event"] == "error" and e["fatal"]
                            and e["commandId"] == 4 for e in h.seen),
                        "expected a fatal error attributed to commandId 4")
        self.assertEqual(exit_ev["status"], 0)
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)

    def test_prompt_timeout_reports_timeout(self):
        h = self.harness("never_answer_prompt", env={"ACP_TURN_TIMEOUT": "2"})
        h.send(START)
        ready = h.events("ready")
        self.assertIsNotNone(ready)
        h.send({"cmd": "prompt", "commandId": 1, "text": "t"})
        err_ev = h.events("error", timeout=10)
        self.assertEqual(err_ev["code"], "timeout")
        self.assertTrue(err_ev["fatal"])
        self.assertEqual(err_ev["commandId"], 1)
        exit_ev = h.events("exit")
        self.assertIn(exit_ev["reason"], ("fatal", "killed_by_helper"))

    def test_concurrent_prompt_claim_is_atomic(self):
        h, _ = self.start_and_ready()
        h.send({"cmd": "prompt", "commandId": 1, "text": "a"})
        h.send({"cmd": "prompt", "commandId": 2, "text": "b"})
        state = h.events("error")
        self.assertEqual(state["code"], "state_error")
        self.assertEqual(state["commandId"], 2)
        h.events("permission")
        h.send({"cmd": "permission", "id": "p-1",
                "response": {"outcome": "selected", "optionId": "allow-once"}})
        self.assertEqual(h.events("result")["commandId"], 1)

    def test_start_validation_errors(self):
        for bad in (
            {"cmd": "start", "argv": [sys.executable, str(FAKE)],
             "cwd": "relative/path"},
            {"cmd": "start", "argv": [], "cwd": str(SCRIPTS)},
            {"cmd": "start", "argv": [sys.executable], "cwd": 123},
            {"cmd": "start", "argv": [sys.executable], "cwd": ""},
            {"cmd": "start", "argv": [sys.executable], "sessionId": ""},
            {"cmd": "start", "argv": [sys.executable, str(FAKE)],
             "cwd": str(SCRIPTS), "sessionId": 123},
            {"cmd": "nonsense"},
        ):
            h = self.harness()
            h.send(bad)
            err_ev = h.events("error")
            self.assertEqual(err_ev["code"], "bad_command")
            self.assertFalse(err_ev["fatal"])

    def test_failed_agent_launch_exits_nonzero(self):
        h = self.harness()
        h.send({"cmd": "start", "argv": ["/definitely/missing/acp-agent"],
                "cwd": str(SCRIPTS)})
        err = h.events("error")
        self.assertEqual(err["code"], "internal")
        self.assertTrue(err["fatal"])
        self.assertIsNotNone(h.events("exit"))
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)

    def test_init_timeout_exits_nonzero_and_cleans_up(self):
        h = self.harness("never_init", env={"ACP_INIT_TIMEOUT": "0.2"})
        h.send(START)
        err = h.events("error")
        self.assertEqual(err["code"], "timeout")
        self.assertTrue(err["fatal"])
        self.assertIsNotNone(h.events("exit"))
        h.proc.wait(timeout=5)
        self.assertNotEqual(h.proc.returncode, 0)
        err = h.currentderr()
        pid = int(next(line.split("=", 1)[1] for line in err.splitlines()
                       if line.startswith("FAKE_PID=")))
        h.assert_child_gone(pid)

    def test_sigterm_during_initialization_cleans_up_child(self):
        h = self.harness("never_init")
        h.send(START)
        pid = h.wait_child_pid()
        h.proc.terminate()
        h.proc.wait(timeout=5)
        h.assert_child_gone(pid)

    def test_controller_eof_cleans_up_child(self):
        h = self.harness("normal")
        h.send(START)
        pid = h.wait_child_pid()
        h.proc.stdin.close()
        h.proc.wait(timeout=5)
        self.assertEqual(h.proc.returncode, 0)
        h.assert_child_gone(pid)

if __name__ == "__main__":
    unittest.main()
