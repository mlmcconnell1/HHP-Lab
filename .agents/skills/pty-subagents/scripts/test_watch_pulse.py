import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import watch_pulse

SCRIPT_DIR = Path(__file__).resolve().parent
WATCH = SCRIPT_DIR / "watch-any.sh"
PULSE = SCRIPT_DIR / "pulse.py"


def cli_watch(scratch, *names, quiet="1", maxwait="1", interval="1"):
    env = dict(os.environ, QUIET=quiet, MAXWAIT=maxwait, INTERVAL=interval,
               PYTHONDONTWRITEBYTECODE="1")
    return subprocess.run(["bash", str(WATCH), "--scratch", str(scratch), *names],
                          text=True, capture_output=True, env=env, timeout=5)


def pulse_report(bundle, state, event="test"):
    subprocess.run([sys.executable, str(PULSE), "report", str(bundle), state, event],
                   check=True, capture_output=True, text=True,
                   env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))


class WatchPulseTests(unittest.TestCase):
    def test_status_summary_has_worker_provider_state_and_age(self):
        status = {"timestamp": time.time() - 4, "provider": "codex", "state": "working"}
        with tempfile.TemporaryDirectory() as tmp:
            bundle = Path(tmp) / "alpha"
            bundle.mkdir()
            (bundle / "status.json").touch()
            with patch.object(watch_pulse, "pulse_status", return_value=status):
                row = watch_pulse.summary(Path(tmp), ["alpha"])[0]
            self.assertEqual((row["worker"], row["provider"], row["state"]), ("alpha", "codex", "working"))
            self.assertGreaterEqual(row["age"], 3)

    def test_actionable_event_requires_fresh_sequence_and_state(self):
        now = time.time()
        event = {"worker": "a", "status": {"timestamp": now, "sequence": 2, "state": "ready", "event": "turn_done", "launch_id": "L"}}
        self.assertEqual(watch_pulse.pulse_event(event, now, 30)["sequence"], 2)
        event["status"]["timestamp"] = now - 10000
        self.assertEqual(watch_pulse.pulse_event(event, now, 30)["sequence"], 2)
        event["status"]["timestamp"] = now
        event["status"]["state"] = "working"
        self.assertIsNone(watch_pulse.pulse_event(event, now, 30))

    def test_only_contract_actionable_states_wake(self):
        now = time.time()
        for state in ("approval", "question", "ready", "exited"):
            row = {"worker": "w", "status": {"timestamp": now, "sequence": 1, "state": state}}
            self.assertIsNotNone(watch_pulse.pulse_event(row, now, 30), state)
        for state in ("working", "unknown", "done", "failed"):
            row = {"worker": "w", "status": {"timestamp": now, "sequence": 1, "state": state}}
            self.assertIsNone(watch_pulse.pulse_event(row, now, 30), state)

    def test_cursor_persistence_is_atomic_and_round_trips(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cursor.json"
            expected = {"events": {"worker": ["launch", 7]}, "quiet": {}}
            watch_pulse.save_cursors(path, expected)
            self.assertEqual(watch_pulse.load_cursors(path), expected)
            self.assertFalse(list(Path(tmp).glob("*.tmp.*")))

    def test_missing_or_malformed_pulse_is_unsupported(self):
        with patch.dict("sys.modules", {"pulse": None}):
            self.assertIsNone(watch_pulse.pulse_status(Path("missing")))
        row = {"worker": "a", "status": {"state": "ready"}}
        self.assertIsNone(watch_pulse.pulse_event(row, time.time(), 30))

    def test_filtered_summary_does_not_include_other_workers(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("one", "two"):
                bundle = Path(tmp) / name
                bundle.mkdir()
                (bundle / "status.json").touch()
            with patch.object(watch_pulse, "pulse_status", return_value=None):
                rows = watch_pulse.summary(Path(tmp), ["two"])
            self.assertEqual([row["worker"] for row in rows], ["two"])

    def test_cli_live_arrival_wakes_without_raw_log_and_rearm_does_not_quiet(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            bundle = scratch / "acp"
            subprocess.run([sys.executable, str(PULSE), "init", str(bundle), "acp"], check=True, capture_output=True)
            (bundle / "raw.log").touch()
            proc = subprocess.Popen(["bash", str(WATCH), "--scratch", str(scratch)],
                                    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    env=dict(os.environ, QUIET="1", MAXWAIT="3", INTERVAL="1", PYTHONDONTWRITEBYTECODE="1"))
            time.sleep(0.15)
            pulse_report(bundle, "ready", "turn_finished")
            out, err = proc.communicate(timeout=4)
            self.assertEqual(proc.returncode, 0, err)
            self.assertIn('"worker": "acp"', out)
            self.assertIn('"reason": "ready"', out)
            again = cli_watch(scratch, quiet="1", maxwait="1")
            self.assertIn("MAXWAIT reached", again.stdout)
            self.assertNotIn("QUIET:", again.stdout)

    def test_cli_simultaneous_events_are_reported_and_filtered(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            bundles = [scratch / name for name in ("one", "two")]
            for bundle in bundles:
                subprocess.run([sys.executable, str(PULSE), "init", str(bundle), "acp"], check=True, capture_output=True)
            for bundle in bundles:
                pulse_report(bundle, "approval", "permission")
            all_events = cli_watch(scratch, quiet="1", maxwait="1")
            self.assertIn('"worker": "one"', all_events.stdout)
            self.assertIn('"worker": "two"', all_events.stdout)
            pulse_report(bundles[1], "question", "clarification")
            selected = cli_watch(scratch, "two", quiet="1", maxwait="1")
            self.assertIn('"worker": "two"', selected.stdout)
            self.assertNotIn('"worker": "one"', selected.stdout)

    def test_cli_redraws_suppress_quiet_and_stalled_raw_worker_wakes(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            working = scratch / "working"
            subprocess.run([sys.executable, str(PULSE), "init", str(working), "codex"], check=True, capture_output=True)
            pulse_report(working, "working", "turn_started")
            raw = working / "raw.log"
            raw.touch()
            proc = subprocess.Popen(["bash", str(WATCH), "--scratch", str(scratch), "working"],
                                    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    env=dict(os.environ, QUIET="1", MAXWAIT="2", INTERVAL="1", PYTHONDONTWRITEBYTECODE="1"))
            time.sleep(0.2)
            with raw.open("a") as stream:
                stream.write("redraw\n")
            out, err = proc.communicate(timeout=4)
            self.assertEqual(proc.returncode, 0, err)
            self.assertIn("MAXWAIT reached", out)
            self.assertNotIn("QUIET:", out)

            stalled = scratch / "stalled"
            stalled.mkdir()
            (stalled / "raw.log").touch()
            result = cli_watch(scratch, "stalled", quiet="0", maxwait="2")
            self.assertIn("QUIET: stalled", result.stdout)

    def test_cli_ignores_arbitrary_directories_and_handles_malformed_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            (scratch / "arbitrary").mkdir()
            (scratch / ".watch-any-cursors.json").write_text("not json")
            result = cli_watch(scratch, quiet="0", maxwait="0")
            self.assertIn("MAXWAIT reached", result.stdout)
            self.assertNotIn("QUIET:", result.stdout)

    def test_nonfinite_status_fields_are_rejected_safely(self):
        row = {"worker": "nan", "status": {"timestamp": float("nan"), "sequence": 1, "state": "ready"}}
        self.assertIsNone(watch_pulse.pulse_event(row, time.time(), 1))


if __name__ == "__main__":
    unittest.main()
