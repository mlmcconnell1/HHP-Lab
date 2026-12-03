#!/usr/bin/env python3
"""Replay a raw PTY log and print its final rendered screen.

Usage: render.py RAW_LOG [COLS] [ROWS]

Install the optional dependency in a per-user virtual environment outside any
repository, then run this script with that environment's interpreter:

    python3 -m venv ~/.local/share/pty-subagents/venv
    ~/.local/share/pty-subagents/venv/bin/pip install pyte
    ~/.local/share/pty-subagents/venv/bin/python render.py RAW_LOG

Running ``render.py`` directly uses whatever ``python3`` is first on PATH,
which usually lacks pyte.
"""

from __future__ import annotations

import argparse
import sys


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw_log")
    parser.add_argument("cols", nargs="?", type=int, default=200)
    parser.add_argument("rows", nargs="?", type=int, default=50)
    args = parser.parse_args()
    if args.cols <= 0 or args.rows <= 0:
        parser.error("COLS and ROWS must be positive")

    try:
        import pyte
    except ImportError:
        print(
            f"render.py requires Python package 'pyte', which {sys.executable} "
            "cannot import. Create a per-user environment with "
            "'python3 -m venv ~/.local/share/pty-subagents/venv && "
            "~/.local/share/pty-subagents/venv/bin/pip install pyte', then run "
            "'~/.local/share/pty-subagents/venv/bin/python render.py RAW_LOG'.",
            file=sys.stderr,
        )
        return 2

    try:
        screen = pyte.Screen(args.cols, args.rows)
        stream = pyte.ByteStream(screen)
        with open(args.raw_log, "rb") as raw_log:
            while chunk := raw_log.read(64 * 1024):
                stream.feed(chunk)
    except OSError as exc:
        print(f"render.py: cannot read {args.raw_log!r}: {exc}", file=sys.stderr)
        return 1

    # pyte stores an empty cell after a wide glyph as its second-column stub.
    # Screen.display skips that stub only when the preceding cell is still
    # wide. A live TUI can overwrite the glyph but leave the old stub behind;
    # pyte 0.8.2 then indexes char[0] on the empty cell and raises IndexError.
    # Keep valid wide-glyph handling, while treating only orphaned stubs as
    # ordinary blank cells before asking pyte to render the screen.
    for y in range(screen.lines):
        row = screen.buffer[y]
        skip_wide_stub = False
        for x in range(screen.columns):
            if skip_wide_stub:
                skip_wide_stub = False
                continue
            char = row[x].data
            if not char:
                row[x] = row[x]._replace(data=" ")
                char = " "
            skip_wide_stub = pyte.screens.wcwidth(char[0]) == 2

    lines = [line.rstrip() for line in screen.display]
    while lines and not lines[-1]:
        lines.pop()
    print("\n".join(line for line in lines if line.strip()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
