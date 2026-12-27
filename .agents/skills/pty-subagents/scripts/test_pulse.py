"""Tests for the worker pulse status and history contract."""

import json
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock
from pathlib import Path

import pulse


class PulseTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.bundle = Path(self.tmp.name) / "worker-a"

    def tearDown(self):
        self.tmp.cleanup()

    def test_initialize_report_and_cli(self):
        initial = pulse.initialize(str(self.bundle), "codex")
        self.assertEqual(initial["state"], "starting")
        self.assertEqual(initial["sequence"], 0)
        self.assertEqual(initial["worker"], "worker-a")
        self.assertEqual(pulse.read_status(self.bundle), initial)
        done = subprocess.run(
            [sys.executable, str(Path(pulse.__file__)), "report", str(self.bundle),
             "working", "turn_started", "--turn-id", "turn-1"],
            check=True, capture_output=True, text=True)
        result = json.loads(done.stdout)
        self.assertEqual(result["turn_id"], "turn-1")
        self.assertEqual(result["sequence"], 1)

    def test_parallel_reports_get_unique_sequences(self):
        pulse.initialize(self.bundle, "codex")
        threads = [threading.Thread(target=pulse.report,
                                    args=(self.bundle, "working", "progress"))
                   for _ in range(20)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        events = [json.loads(line) for line in (self.bundle / "events.jsonl").read_text().splitlines()]
        self.assertEqual([event["sequence"] for event in events], list(range(21)))
        self.assertEqual(pulse.read_status(self.bundle)["sequence"], 20)

    def test_input_invalidates_ready_and_exit_is_terminal(self):
        pulse.initialize(self.bundle, "codex")
        ready = pulse.report(self.bundle, "ready", "ready")
        unknown = pulse.report(self.bundle, "unknown", "input_sent")
        self.assertEqual(unknown["sequence"], ready["sequence"] + 1)
        self.assertEqual(unknown["event"], "input_sent")
        exited = pulse.report(self.bundle, "exited", "process_exit")
        self.assertEqual(pulse.report(self.bundle, "ready", "late_ready"), exited)

    def test_stale_transition_and_launch_mismatch_are_ignored(self):
        started = pulse.initialize(self.bundle, "codex")
        approval = pulse.report(self.bundle, "approval", "approval_requested")
        self.assertEqual(pulse.report(self.bundle, "ready", "late_ready"), approval)
        self.assertEqual(pulse.report(self.bundle, "working", "old_launch",
                                      launch_id="other-launch"), approval)
        self.assertEqual(pulse.read_status(self.bundle)["launch_id"], started["launch_id"])

    def test_duplicate_event_is_idempotent_and_initialize_starts_new_launch(self):
        first = pulse.initialize(self.bundle, "codex")
        event = pulse.report(self.bundle, "working", "turn_started", turn_id="t1")
        duplicate = pulse.report(self.bundle, "working", "turn_started", turn_id="t1")
        self.assertEqual(duplicate, event)
        self.assertEqual(len((self.bundle / "events.jsonl").read_text().splitlines()), 2)
        resumed = pulse.initialize(self.bundle, "codex")
        self.assertNotEqual(resumed["launch_id"], first["launch_id"])
        self.assertEqual(resumed["sequence"], 0)

    def test_correlation_fields_persist_and_absence_is_valid(self):
        pulse.initialize(self.bundle, "codex")
        snap = pulse.report(self.bundle, "working", "turn_started",
                            turn_id="t1", session_id="s1")
        later = pulse.report(self.bundle, "ready", "turn_finished")
        self.assertEqual(later["turn_id"], "t1")
        self.assertEqual(later["session_id"], "s1")
        self.assertNotIn("prompt", later)
        self.assertEqual(snap["launch_id"], later["launch_id"])

    def test_old_turn_stop_is_rejected_after_new_input_turn_starts(self):
        pulse.initialize(self.bundle, "codex")
        pulse.report(self.bundle, "working", "turn_started", turn_id="turn-1")
        pulse.report(self.bundle, "unknown", "input_sent")
        turn2 = pulse.report(self.bundle, "working", "turn_started", turn_id="turn-2")
        late_stop = pulse.report(self.bundle, "ready", "turn_stopped", turn_id="turn-1")
        self.assertEqual(late_stop, turn2)
        permission = pulse.report(self.bundle, "approval", "permission_requested", turn_id="turn-2")
        answer = pulse.report(self.bundle, "working", "permission_answered", turn_id="turn-2")
        self.assertEqual(answer["state"], "working")
        self.assertGreater(answer["sequence"], permission["sequence"])

    def test_session_start_binds_session_and_foreign_session_is_rejected(self):
        pulse.initialize(self.bundle, "codex")
        bound = pulse.report(self.bundle, "working", "SessionStart", session_id="session-1")
        self.assertEqual(bound["session_id"], "session-1")
        self.assertEqual(pulse.report(self.bundle, "ready", "foreign", session_id="session-2"), bound)

    def test_failed_replace_recovers_event_sequence_and_ignores_malformed_history(self):
        pulse.initialize(self.bundle, "codex")
        with mock.patch.object(pulse.os, "replace", side_effect=OSError("simulated replace failure")):
            with self.assertRaises(OSError):
                pulse.report(self.bundle, "working", "turn_started", turn_id="t1")
        with (self.bundle / "events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write('{"state":"ready","sequence":"bad"}\n')
        recovered = pulse.report(self.bundle, "ready", "turn_finished", turn_id="t1")
        self.assertEqual(recovered["sequence"], 2)
        self.assertEqual(pulse.read_status(self.bundle)["sequence"], 2)

    def test_permission_reply_keeps_turn_but_reassignment_rejects_old_stop(self):
        pulse.initialize(self.bundle, "codex")
        pulse.report(self.bundle, "approval", "request", turn_id="1")
        pulse.report(self.bundle, "unknown", "input_sent")
        done = pulse.report(self.bundle, "ready", "Stop", turn_id="1")
        self.assertEqual(done["state"], "ready")
        pending = pulse.report(self.bundle, "unknown", "input_sent")
        self.assertEqual(pulse.report(self.bundle, "ready", "Stop", turn_id="1"), pending)
        next_turn = pulse.report(self.bundle, "working", "submit", turn_id="2")
        self.assertEqual(next_turn["turn_id"], "2")

    def test_matching_approval_notifications_are_deduplicated(self):
        pulse.initialize(self.bundle, "codex")
        first = pulse.report(self.bundle, "approval", "permission_requested", turn_id="t1")
        duplicate = pulse.report(self.bundle, "approval", "permission_requested", turn_id="t1")
        self.assertEqual(duplicate, first)


if __name__ == "__main__":
    unittest.main()
