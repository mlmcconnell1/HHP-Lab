#!/usr/bin/env python3
"""Regression tests for rendering captured PTY screens."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


RENDER = Path(__file__).with_name("render.py")


class RenderTests(unittest.TestCase):
    def render(self, data: bytes) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as directory:
            raw_log = Path(directory) / "raw.log"
            raw_log.write_bytes(data)
            return subprocess.run(
                [sys.executable, str(RENDER), str(raw_log), "10", "2"],
                check=False,
                capture_output=True,
                text=True,
            )

    def test_wide_character_keeps_its_continuation_column(self) -> None:
        result = self.render(b"\x1b[1;2H" + "界".encode())

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, " 界\n")

    def test_orphaned_wide_character_stub_renders_as_blank(self) -> None:
        # Overwriting a wide glyph with a narrow one can leave pyte's empty
        # continuation cell behind. The screen renderer should tolerate it.
        result = self.render(b"\x1b[1;2H" + "界".encode() + b"\x1b[1;2Ha")

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, " a\n")


if __name__ == "__main__":
    unittest.main()
