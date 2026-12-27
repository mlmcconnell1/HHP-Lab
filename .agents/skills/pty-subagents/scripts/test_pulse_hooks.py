import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import pulse
import pulse_hooks


SCRIPT = Path(__file__).with_name("pulse_hooks.py")


class PulseHooksTests(unittest.TestCase):
    def setUp(self):
        self.bundle = Path(tempfile.mkdtemp(prefix="pulse hooks space "))
        pulse.initialize(self.bundle, "codex")

    def call(self, event, **fields):
        payload = {"hook_event_name": event, **fields}
        env = dict(os.environ, PULSE_BUNDLE=str(self.bundle), PULSE_PROVIDER="codex")
        result = subprocess.run([sys.executable, str(SCRIPT)], input=json.dumps(payload),
                                text=True, capture_output=True, env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return pulse.read_status(self.bundle)

    def test_codex_lifecycle_and_correlations(self):
        start = self.call("SessionStart", session_id="session-A")
        self.assertEqual(start["session_id"], "session-A")
        working = self.call("UserPromptSubmit", session_id="session-A", turn_id="turn-1")
        self.assertEqual((working["state"], working["turn_id"]), ("working", "turn-1"))
        approval = self.call("PermissionRequest", session_id="session-A", turn_id="turn-1")
        self.assertEqual(approval["state"], "approval")
        unrelated = self.call("UserPromptSubmit", session_id="session-B", turn_id="turn-2")
        self.assertEqual(unrelated, approval)
        ready = self.call("Stop", session_id="session-A", turn_id="turn-1")
        self.assertEqual(ready["state"], "approval")  # stale Stop cannot erase a request
        active = self.call("PermissionRequest", session_id="session-A", turn_id="turn-2")
        duplicate = self.call("Notification", session_id="session-A", notification_type="permission_prompt")
        self.assertEqual(duplicate, active)

    def test_hooks_reject_nested_agents_and_ignore_delayed_permission(self):
        self.call("SessionStart", session_id="session-main")
        start = pulse.read_status(self.bundle)
        nested = self.call("UserPromptSubmit", session_id="session-main", agent_id="subagent-1", turn_id="nested")
        self.assertEqual(nested, start)
        ready = self.call("Stop", session_id="session-main", turn_id="turn-1")
        delayed = self.call("Notification", session_id="session-main", notification_type="permission_prompt")
        self.assertEqual(delayed, ready)
        self.assertEqual(pulse_hooks._identifiers({"session_id": "session-main", "tool_use_id": "tool-1"}),
                         {"session_id": "session-main"})

    def test_claude_notification_filter_and_interrupt(self):
        self.call("SessionStart", session_id="claude-A")
        self.call("Stop", session_id="claude-A", turn_id="turn-1")
        idle = self.call("Notification", session_id="claude-A", notification_type="idle_prompt")
        self.assertEqual(idle["state"], "ready")
        pulse.initialize(self.bundle, "claude")
        self.call("SessionStart", session_id="claude-A")
        self.call("UserPromptSubmit", session_id="claude-A", turn_id="turn-2")
        permission = self.call("Notification", session_id="claude-A", notification_type="permission_prompt")
        self.assertEqual(permission["state"], "approval")
        question = self.call("Notification", session_id="claude-A", notification_type="elicitation_dialog")
        self.assertEqual(question["state"], "question")
        failed = self.call("StopFailure", session_id="claude-A", turn_id="turn-2")
        self.assertEqual(failed["state"], "unknown")

    def test_operator_config_emission_is_absolute_and_non_decisional(self):
        codex = pulse_hooks.codex_hooks_json(SCRIPT)
        self.assertIn(str(SCRIPT.resolve()), codex["hooks"]["Stop"][0]["hooks"][0]["command"])
        claude = pulse_hooks.claude_settings(SCRIPT)
        self.assertIn("PermissionRequest", claude["hooks"])
        self.assertNotIn("decision", json.dumps(claude))
        unsafe_script = SCRIPT.parent / "pulse $`hooks.py"
        codex_command = pulse_hooks.codex_hooks_json(unsafe_script)["hooks"]["Stop"][0]["hooks"][0]["command"]
        self.assertTrue(codex_command.endswith("'"))
        self.assertIn("pulse $`hooks.py'", codex_command)

    def test_synthetic_launch_resume_and_send_controls_with_spaces(self):
        root = Path(tempfile.mkdtemp(prefix="pty pulse launch space "))
        scratch = root / "scratch with spaces"
        workdir = root / "work dir"
        workdir.mkdir()
        agent = root / "fake agent"
        marker = root / "arguments.json"
        agent.write_text("#!/usr/bin/env python3\n"
                         "import json,os,sys,time\n"
                         f"open({str(marker)!r},'w').write(json.dumps([sys.argv[1:],os.environ.get('PULSE_BUNDLE'),os.environ.get('PULSE_PROVIDER')]))\n"
                         "time.sleep(2)\n", encoding="utf-8")
        agent.chmod(0o755)
        prompt = root / "prompt file.txt"
        prompt.write_text("synthetic prompt", encoding="utf-8")
        launcher = SCRIPT.with_name("launch-agent.sh")
        sender = SCRIPT.with_name("send.sh")
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        launch = subprocess.Popen([str(launcher), "--scratch", str(scratch), "--agent", str(agent),
                                   "first", str(workdir), str(prompt)], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        bundle = scratch / "first"
        for _ in range(100):
            if (bundle / "status.json").exists() and marker.exists():
                break
            import time
            time.sleep(.02)
        self.assertTrue(marker.exists())
        argv, passed_bundle, provider = json.loads(marker.read_text(encoding="utf-8"))
        self.assertEqual(argv, ["synthetic prompt"])
        self.assertEqual(passed_bundle, str(bundle.resolve()))
        self.assertEqual(provider, "unknown")
        sequence = pulse.read_status(bundle)["sequence"]
        invalid_enter = subprocess.run([str(sender), "--scratch", str(scratch), "first", "--enter", "extra"],
                                       env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.assertNotEqual(invalid_enter.returncode, 0)
        self.assertEqual(pulse.read_status(bundle)["sequence"], sequence)
        self.assertEqual(subprocess.run([str(sender), "--scratch", str(scratch), "first", "hello", "world"], env=env).returncode, 0)
        self.assertEqual(subprocess.run([str(sender), "--scratch", str(scratch), "first", "--enter"], env=env).returncode, 0)
        self.assertEqual(subprocess.run([str(sender), "--scratch", str(scratch), "first", "--esc"], env=env).returncode, 0)
        failed = subprocess.run([str(sender), "--scratch", str(scratch), "missing", "--enter"], env=env,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.assertNotEqual(failed.returncode, 0)
        launch_status = launch.wait(timeout=5)
        launch_error = launch.stderr.read() if launch.stderr else ""
        if launch.stderr:
            launch.stderr.close()
        self.assertEqual(launch_status, 0, launch_error)
        self.assertEqual(pulse.read_status(bundle)["state"], "exited")

        resumed_marker = root / "resume-arguments.json"
        agent.write_text("#!/usr/bin/env python3\n"
                         "import json,sys\n"
                         f"open({str(resumed_marker)!r},'w').write(json.dumps(sys.argv[1:]))\n", encoding="utf-8")
        agent.chmod(0o755)
        resumed = subprocess.run([str(launcher), "--scratch", str(scratch), "--agent", str(agent),
                                  "second", str(workdir), "resume:session with space"], env=env,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=5)
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(json.loads(resumed_marker.read_text(encoding="utf-8")),
                         ["resume", "session with space"])

    def test_synthetic_provider_launch_arguments(self):
        root = Path(tempfile.mkdtemp(prefix="pty provider hooks "))
        workdir = root / "work"
        workdir.mkdir()
        prompt = root / "prompt"
        prompt.write_text("start", encoding="utf-8")
        launcher = SCRIPT.with_name("launch-agent.sh")
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        for provider in ("codex", "codex-luna-high", "claude"):
            scratch = root / (provider + " scratch")
            marker = root / (provider + " argv.json")
            executable = root / provider
            executable.write_text("#!/usr/bin/env python3\nimport json,sys\n"
                                  f"open({str(marker)!r},'w').write(json.dumps(sys.argv[1:]))\n", encoding="utf-8")
            executable.chmod(0o755)
            result = subprocess.run([str(launcher), "--scratch", str(scratch), "--agent", str(executable),
                                     "worker", str(workdir), str(prompt)], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)
            args = json.loads(marker.read_text(encoding="utf-8"))
            if provider in {"codex", "codex-luna-high"}:
                self.assertEqual(args.count("-c"), 5)
                self.assertTrue(any("hooks.UserPromptSubmit=" in arg for arg in args))
            else:
                index = args.index("--settings")
                settings = json.loads(Path(args[index + 1]).read_text(encoding="utf-8"))
                self.assertIn("PermissionRequest", settings["hooks"])
                self.assertIn("Notification", settings["hooks"])

    def test_claude_resume_argument_and_signal_exit(self):
        root = Path(tempfile.mkdtemp(prefix="pty signal hooks "))
        workdir = root / "work"
        workdir.mkdir()
        executable = root / "claude"
        marker = root / "claude-args.json"
        executable.write_text("#!/usr/bin/env python3\nimport json,sys,time\n"
                              f"open({str(marker)!r},'w').write(json.dumps(sys.argv[1:]))\n"
                              "time.sleep(20)\n", encoding="utf-8")
        executable.chmod(0o755)
        scratch = root / "scratch"
        launcher = SCRIPT.with_name("launch-agent.sh")
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        launch = subprocess.Popen([str(launcher), "--scratch", str(scratch), "--agent", str(executable),
                                   "worker", str(workdir), "resume:session-42"], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        marker_path = scratch / "worker" / "status.json"
        for _ in range(100):
            if marker.exists():
                break
            import time
            time.sleep(.02)
        self.assertTrue(marker.exists())
        args = json.loads(marker.read_text(encoding="utf-8"))
        self.assertIn("--resume", args)
        self.assertEqual(args[-1], "session-42")
        launch.terminate()
        self.assertEqual(launch.wait(timeout=5), 143)
        status = pulse.read_status(marker_path.parent)
        self.assertEqual(status["state"], "exited")
        self.assertEqual(status["event"], "signal_exit_143")


if __name__ == "__main__":
    unittest.main()
