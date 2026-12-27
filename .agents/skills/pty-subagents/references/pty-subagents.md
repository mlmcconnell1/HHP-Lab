# Driving interactive CLI agents as sub-agents

A from-scratch guide for an AI agent (Claude Code or similar) that needs to launch,
supervise, and integrate the work of other agent CLIs (codex, gemini, etc.) by
driving their own interfaces — appearing to them as a human operator at a terminal.
Everything here was developed and battle-tested driving OpenAI codex sessions
against a real Rust repository.

## 0. First: check whether you need any of this

Before building terminal puppetry, check the target CLI for a headless mode —
nearly every agent CLI has one, and it is always cheaper and more reliable:

- `claude -p "prompt"` (+ `--resume <id>`, `--output-format json`)
- `codex exec "prompt"` (+ `codex exec resume --last`, `--json`)
- `gemini -p "prompt"` (+ `--approval-mode`)

One process per turn, prompt via argv/stdin, result on stdout, resume flag for
multi-turn. If that fits your task, use it and skip this document.

Use the PTY technique below when you need the *interactive* agent: its TUI-only
features, its native approval prompts (so you can gatekeep each action the way a
human would), or a CLI with no headless mode.

## 1. Architecture

Per sub-agent, one background pipeline:

```
append-only file (in.stream)          <- you "type" by appending bytes
  | tail -f -c +0
  | script -qfc 'stty cols 200 rows 50; <agent-cmd>' /dev/null   <- the PTY
  | tee -a raw.log                    <- ground truth byte stream
  | ptycrunch >> clean.log            <- stripped/deduped digest
```

Plus, on demand (not streaming):

- `render.py raw.log` — replays the raw bytes through a `pyte` virtual terminal
  and prints the final rendered screen. This is the *only* reliable way to read
  a full-screen TUI's state; it is `tmux capture-pane` rebuilt without tmux.
- a **quiescence watcher** — a shell loop that exits when raw.log stops growing
  for N seconds. Run it as a harness background task so its exit *wakes you*.

The division of labor is the core idea:

- **Mechanical layer** (free): detects *change* — output flowing or quiet.
  It is allowed to be dumb and false-positive.
- **You** (expensive): interpret *meaning* only when woken — done vs. still
  working vs. asking a question vs. wedged — by rendering the screen once.

Token economics: the PTY is cheap external storage, your context is the scarce
resource, and the shell between them is a free filter. Read little, read late,
read rendered screens rather than streams. Never poll on a timer.

### Harness-provided PTYs do not replace the screen reader

Some agent harnesses expose a persistent PTY directly, with a session ID plus
operations for writing stdin and reading new output. This is useful for process
lifecycle and input control, but it does **not** necessarily render the terminal
screen. In particular, Codex harness PTY reads may return incremental raw terminal
bytes containing ANSI cursor movement, spinner updates, status-line repainting,
and repeated fragments. `--no-alt-screen` preserves scrollback but does not stop
those rewrites. The repaint traffic does not prevent reliable input, but reading
it frequently is noisy, can be heavily truncated, and wastes orchestrator context.

Treat a direct PTY as transport unless its API explicitly promises a composed
screen snapshot. For sustained supervision, still route the byte stream through
an append-only raw log and `ptycrunch`, use `render.py`/`pyte` to interpret the
current screen, and use raw-log growth for quiescence detection. If the harness
does not let you attach those components to an existing PTY, launch (or resume)
the agent through the pipeline described below rather than polling raw PTY output.

## 2. The components

The packaged helpers in `../scripts/` are the source of truth. `render.py`
needs `pyte`. Install it once in a per-user virtual environment outside any
repository, so it never lands in the supervised project's working tree or
dependencies:

```sh
python3 -m venv ~/.local/share/pty-subagents/venv
~/.local/share/pty-subagents/venv/bin/pip install pyte
```

Always run `render.py` with that environment's interpreter, for example
`~/.local/share/pty-subagents/venv/bin/python scripts/render.py raw.log`.
Invoking `scripts/render.py` directly uses the first `python3` on `PATH`, which
usually lacks `pyte`. The shell helpers require Bash, Perl, util-linux
`script`, `tail`, `tee`, `mkfifo`, `stty`, `find`, `sleep`, `date`, and `wc`;
`codex` (or an explicitly
configured agent command) is required only by `launch-agent.sh`. Missing
dependencies produce an actionable error naming the command or Python package.

Set `PTY_AGENTS_DIR` or pass `--scratch DIR` to choose any scratch directory;
each worker gets `DIR/<name>/in.stream`, `raw.log`, and `clean.log` (plus an
internal input FIFO). Paths may
contain spaces or apostrophes. The helpers refuse to reuse an existing worker
directory, so logs are never silently truncated.

The reusable interfaces are:

- `scripts/ptycrunch`: `pty-source | scripts/ptycrunch >> clean.log`.
  It consumes 4 KiB chunks, retains at most `PTYCRUNCH_MAX_PENDING` visible
  bytes (default 65536), and carries ANSI state across chunks. A newline-free
  stream is emitted as bounded records; this is the defined behavior for long
  output, not an unbounded line wait. `PTYCRUNCH_WINDOW` controls deduplication.
- `scripts/render.py RAW_LOG [COLS] [ROWS]`: replay the raw bytes through
  `pyte` and print the final screen. This is the reliable full-screen TUI
  reader. Run it with the `pyte` environment's interpreter (see above).
- `scripts/launch-agent.sh [--scratch DIR] [--agent BIN] NAME WORKDIR
  PROMPTFILE|resume:SESSION_ID`: launch one agent and create fresh per-worker
  files. Prompt-file content is passed as the initial agent argument; a
  `resume:` request runs the agent's resume command. The helper sets a 200x50
  PTY, uses shell-quoted fixed arguments, explicitly stops its input feeder,
  and returns the agent status.
- `scripts/send.sh [--scratch DIR] NAME [--enter|--esc|TEXT...]`: append
  keystrokes to a worker's input stream. Text receives a short configurable
  `SEND_DELAY` before Enter.
- `scripts/watch-any.sh [--scratch DIR] [--status] [NAME...]`: see
  [Pulse](#pulse) for worker events and the quiet-log fallback.

Run launch and watcher as harness background tasks (Claude Code:
`run_in_background`), one per agent/watcher. When the pipeline exits (agent
quit or crashed), the harness wakes you.

The `stty cols 200 rows 50` is **mandatory**: with no real terminal behind
`script`, the PTY comes up with a degenerate size (observed: one column wide,
every glyph wrapping to its own row — unreadable even through a renderer).

Enter is `\r` (carriage return), not `\n`. Sending text and Enter with a short
gap between them is deliberate — some TUIs debounce paste-like input.
The fallback watcher uses raw.log because deduplication can hide timer
repaints in clean.log. Select workers that still have work outstanding.

### Selecting a model and reasoning effort

**Mercury High** means model `mercury-3` with `reasoning_effort: "high"`.
Use the Cline setup below for that option.

#### Codex Luna High with the operator's ChatGPT login

Luna High uses Codex model ID `gpt-6-luna` and
`model_reasoning_effort="high"`. OpenAI Docs lists GPT-6 Luna for Codex CLI and
recommends High effort for Luna: [Models](https://learn.chatgpt.com/docs/models?surface=cli).
Codex CLI accepts the model with `--model` and the effort as a config override.
Use the same OS account and `CODEX_HOME` as the operator: Codex inherits the
existing ChatGPT login and user configuration, including sandbox and approval
settings. This workflow needs no API key, separate login, credential copying,
provider proxy, or Cline setup for Luna. A non-Codex supervisor needs only
ordinary shell access to the installed CLI and the helpers in this skill; no
Codex-native delegation interface is required.

`launch-agent.sh --agent` accepts an executable path (or command name on
`PATH`), not a command string with arguments. Put the exact model and effort in
an executable wrapper. Keep it in a per-user directory on `PATH`, such as
`~/.local/bin/codex-luna-high`, rather than in a repository or this skill
directory, so it is not committed or overwritten when agentenv syncs the skill.
The quoted `"$@"` forwards either the initial prompt or the
`resume SESSION_ID` arguments unchanged:

```sh
#!/bin/sh
exec codex --model gpt-6-luna -c 'model_reasoning_effort="high"' "$@"
```

```sh
chmod +x ~/.local/bin/codex-luna-high
scripts/launch-agent.sh --agent codex-luna-high \
  luna-worker /path/to/repo /path/to/prompt.txt
```

To resume a known session, pass its explicit ID with `resume:` and choose a
fresh worker name so the helper creates a new log bundle. Keep the same wrapper
so model and effort are set again on resume:

```sh
scripts/launch-agent.sh --agent codex-luna-high \
  luna-worker-resume /path/to/repo resume:SESSION_ID
```

Do not replace `SESSION_ID` with `--last` when multiple sessions may exist.
Confirm that `codex login status` reports ChatGPT login before launching. If
login is absent/expired or the account cannot use `gpt-6-luna`, treat the run as
failed, inspect the CLI's rendered error, and resolve access through the
operator's normal account flow. Never silently fall back to another model or
copy credentials into prompts, wrappers, environment variables, or logs.

Keep the account's approval and sandbox policy intact. The wrapper above adds
only model and effort overrides; do not add approval-bypass or sandbox-bypass
flags. Before launch, inspect the wrapper's full command and the operator's
Codex configuration. In the running TUI, use `/status` to check the effective
model, reasoning effort, sandbox, and approval policy; for an audit, confirm
the same values in that session's `thread_settings` metadata. Do not rely on
the agent's self-reported settings. Approval prompts depend on the active
policy, so gate only the operations it actually asks you to approve. In a
disposable fixture, you may explicitly configure a stricter policy to test a
specific approval boundary, then record those flags separately from the
normal account configuration.

#### Verified Luna High behavior

On 2026-11-11, Codex CLI 0.166.0 was verified with `codex login status` reporting
`Logged in using ChatGPT`. An initial shell-launched PTY session and a resume
using its explicit session ID and a fresh worker name both recorded
`model=gpt-6-luna` and `reasoning_effort=high` in Codex `thread_settings`
metadata; the TUI status line also showed `GPT-6-Luna high`. The disposable
fixture read a file and wrote the requested line inside its workspace. With
test-only `-s workspace-write -a on-request` flags, an outside-workspace `touch`
produced an approval prompt; the supervisor denied it and verified that the
file was absent. The resumed session restored a marker from the earlier
conversation. The normal account configuration was not changed.

An explicit invalid model ID returned “model is not supported when using
Codex with a ChatGPT account”; the CLI did not substitute a different model.
Missing or expired authentication was not simulated, to avoid changing or
replacing the operator's real login. Check `codex login status` and treat an
authentication error as a failed launch. Validation logs stayed in scratch
storage and are not part of the skill.

#### Other Codex models

Codex accepts `--model MODEL -c 'model_reasoning_effort="high"'` when the
chosen model supports high effort. Use a concrete model ID in the wrapper and
verify its availability; do not ship the placeholder `MODEL` as an executable
setting. `--agent` still requires the executable wrapper path shown above.

#### Mercury High through Cline and mercury-proxy

This Cline/ACP path is for Mercury High; it does not imply Codex ACP support.
Use Cline's OpenAI-compatible provider against `http://127.0.0.1:4000/v1`.
The client credential is the proxy's local token (`mercury-local` by default);
the real Inception key stays in keyagent and the proxy. Never retrieve that key
into the worker's prompt, command line, environment, or Cline settings.

Prerequisites: install Cline, load `inception` through keyagent's hidden prompt,
and start the configured release `mercury-proxy`. Discover the proxy executable
from the operator's setup; do not assume its checkout path. Check `cline --help`
and `cline auth --help` against the installed version. Current Cline supports
`--thinking high`; the request must actually carry `reasoning_effort: "high"`,
not merely ask the model to think harder in task prose. If the installed version
cannot send it, report that limitation instead of labeling a default-effort run
Mercury High.

Configure a separate Cline profile once, using only the local placeholder token:

```sh
cline --config "${MERCURY_CLINE_CONFIG:-$HOME/.cline-mercury}" auth \
  --provider openai-compatible --apikey mercury-local \
  --baseurl http://127.0.0.1:4000/v1 --modelid mercury-3
```

For PTY use, create an executable `/path/to/mercury-high` wrapper:

```sh
#!/bin/sh
set -eu
command -v cline >/dev/null 2>&1 || {
  echo 'Mercury High: install Cline CLI first.' >&2
  exit 1
}
curl --fail --silent --show-error --max-time 3 \
  http://127.0.0.1:4000/healthz >/dev/null || {
  echo 'Mercury High: proxy unavailable; check its startup error and keyagent.' >&2
  exit 1
}
if [ "${1-}" = resume ]; then
  [ "$#" -eq 2 ] || { echo 'Expected resume SESSION_ID' >&2; exit 2; }
  set -- --id "$2"
fi
exec cline --config "${MERCURY_CLINE_CONFIG:-$HOME/.cline-mercury}" \
  --provider openai-compatible --model mercury-3 --thinking high \
  --auto-approve false --tui "$@"
```

Adjust the URL and local token together with the proxy configuration if using
nondefault settings. The health probe requires `curl`. The wrapper preserves
interactive approvals and translates the launcher's resume convention:

```sh
chmod +x /path/to/mercury-high
scripts/launch-agent.sh --agent /path/to/mercury-high \
  mercury-high /path/to/repo /path/to/prompt.txt
# Use a fresh worker name to preserve the earlier terminal logs.
scripts/launch-agent.sh --agent /path/to/mercury-high \
  mercury-high-resumed /path/to/repo resume:SESSION_ID
```

Use Cline's one-shot mode for tasks that need no tool approvals. With
`--auto-approve false`, Cline 3.0.73 rejects headless tool calls requiring a TTY;
use the PTY wrapper for those tasks rather than silently enabling auto-approval.
Keep the same profile, provider, model, reasoning, and approval policy.
Validate a new Cline version with a small task before assigning implementation
work; a direct proxy API smoke test does not establish Cline tool-call behavior.
Allow enough output tokens for reasoning as well as the final answer.

Validated with Cline 3.0.73: the outgoing request carries `model: "mercury-3"`
and `reasoning_effort: "high"`; the PTY session successfully reads a fixture
file with auto-approval disabled, and the wrapper restores session history on
resume. This establishes basic model, tool, and resume compatibility, not a
general implementation-quality assessment.

**Failure handling:**

- Proxy startup exit `2`: inspect `keyagent list` (names/TTLs only). If the daemon
  is absent or `inception` expired, have the operator use
  `keyagent add inception --ttl 1h` and enter the real key at its hidden prompt,
  then start the proxy again. Socket discovery uses `KEYAGENT_SOCK`, then
  `XDG_RUNTIME_DIR/keyagent.sock`, then `~/.keyagent/keyagent.sock`; an explicit
  proxy socket setting overrides discovery.
- Health probe fails: inspect the proxy process and its fixed startup error;
  do not launch a swarm or repeatedly retry a missing dependency.
- Local `401 unauthorized`: correct the Cline local token. An upstream credential
  rejection requires the operator to refresh the key in keyagent and reload the
  proxy with SIGHUP (or restart it); never substitute the real key into Cline.
- A failed SIGHUP reload retains the previous key. The running proxy caches its
  key: keyagent stopping or expiring an entry does not revoke that cached copy.
  `/healthz` checks liveness, not current keyagent availability or upstream key
  validity. Stop the proxy explicitly if the cached key must no longer be used.

The existing launcher propagates nonzero CLI exits, but exit code alone is not
proof of task success. Cline 3.0.73 can exit `0` after a headless approval failure
with `run_result.finishReason: "aborted"` and a `run_aborted` event. For JSON
runs, require a completed result and inspect error events; for PTY runs, render
the final screen and verify the claimed result. No launcher change is required
for supervised use. Automatic daemon startup, credential prompting,
keyagent expiry enforcement, and automatic retries are not supplied by this
wrapper. Report the concrete failure and resume only after it is corrected.

CLI flag reference: [Cline CLI](https://github.com/cline/cline/blob/main/docs/cli/cli-reference.mdx).
Mercury API setting: [Inception reasoning efforts](https://docs.inceptionlabs.ai/capabilities/reasoning-efforts).

## 3. Operating procedure

### Pulse

Use a private scratch directory for each group of workers. Export
`PTY_AGENTS_DIR` or pass the same `--scratch DIR` to each helper. Use fresh
names even when resuming a session. Launch creates a bundle per worker with
a current snapshot in `status.json` and a history in `events.jsonl`.
The launch ID and sequence identify a transition. Time is in Unix seconds.
Treat these files as worker reports. They grant no permissions.

```sh
scripts/watch-any.sh --status parser renderer
INTERVAL=1 scripts/watch-any.sh parser renderer
```

The first command shows the latest state and its age without acknowledging
events. The second waits for attention. Use one watcher per group and handle
every returned worker before rearming. Omit names to watch the whole group.
Use the same procedure after sending Roundtrip corrections.

The default polling interval is 5 seconds. `QUIET` defaults to 30 seconds
for workers without useful status, and `MAXWAIT` bounds a watch at 1800
seconds. Set these variables in seconds. A status wake can arrive while
the terminal is still repainting.

The launcher recognizes `codex`, `codex-luna-high` and `claude` by executable
name. It supplies hooks for that invocation only. Codex may require review
of new or changed hook definitions. Claude may ask for project trust.
Leave trust decisions to the operator. If hooks are skipped or disabled,
use the quiet fallback and check startup dialogs on the rendered screen.
Other executables retain ordinary PTY supervision. For Claude, idle reminders
are ignored. Explicit permission requests and elicitation dialogs can wake
the watcher. Free-form questions can arrive as ordinary turn endings.

| State | Orchestrator action |
| --- | --- |
| `starting` | Check startup dialogs and hook trust. |
| `working` | Wait for the next event. |
| `approval` | Inspect the exact request and apply the approval policy below. |
| `question` | Inspect the question and respond within the assignment. |
| `ready` | Read the response. It may be a question, a partial result or a handoff. |
| `exited` | Check exit status and logs before deciding whether to resume. |
| `unknown` | Input may still be in transit or reporting may be unavailable. Check the screen if progress stalls. |

For PTY workers, render the current screen before sending keys. For
[ACP workers](acp-subagents.md), consult the control stream and match
permission IDs and command IDs. After a missed event, use `--status` and
inspect the bundle history. A quiet log or timeout calls for inspection.
Neither establishes that a turn finished.

### Supervision

**Launch.** Start the pipeline task; after ~10s render the screen. Expect and
handle startup dialogs by judgment (update prompts, folder-trust prompts —
answer them via send.sh like a human would). Then arm the watcher and *stop* —
do nothing until woken. Every wake: render the screen once, classify, act:

- **Approval prompt** → see gatekeeping below.
- **Still working** (false wake) → re-arm the watcher, done.
- **Asking a question / wedged / erroring** → answer or redirect via send.sh.
- **Finished** → verify its claims independently (see integration).

**Gatekeeping approvals.** The sub-agent's permission prompts are your control
point — the reason to drive the TUI at all. In the shared-main workflow,
workers must not stage or commit: hold Git mutation requests and report them to
the orchestrator. A separate worktree may allow worker staging/commits only
after explicit discussion and agreement between the human user and
orchestrator(s) on that permission and its scope; inspect the footprint
(`git status --short`) and keep pushes/publishing with the orchestrator.

**Crash recovery.** Agent CLIs persist session state continuously (codex:
`~/.codex/sessions/<date>/rollout-*.jsonl`). If a session dies, resume it:
`codex resume <session-id>` in the same workdir restores full context; then
send "please continue — the interruption was accidental" and tell it to re-run
any verification whose background processes died with the crash. Map session
IDs to workdirs by grepping the rollout files for the workdir path — with
multiple concurrent sessions, `resume --last` is ambiguous; always use IDs.

**Parallelism.** Fan out only what the dependency graph actually allows. The
default is a shared working tree on `main`: the orchestrator assigns exclusive
file/package ownership, coordinates cross-owner edits and interface changes,
and keeps workers from touching shared trackers. Workers make edits, run
focused checks, and hand off without staging or committing. Pause concurrent
writes for a stable final combined-verification window before the orchestrator
reviews and commits.

Separate worktrees are an exception, never an automatic parallelism mechanism.
Use one only after explicit discussion and agreement between the human user and
orchestrator(s) on its scope, worker permissions, and integration
responsibility. If agreed, the
orchestrator owns creating/integrating it and the worker follows the agreed
cleanup and deletion restrictions. With several orchestrators, designate one
owner of shared Git operations.

**Integration (the orchestrator's job, never delegated).**
1. Review each worker's handoff and inspect the shared-tree diff, checking that
   ownership boundaries and requested scope were respected.
2. Resolve overlapping edits semantically with the workers before the final
   verification window; preserve compatible changes and make interfaces
   coherent.
3. Pause worker writes and run the full verification suite on the combined
   result. Worker self-reports are useful evidence but do not replace this
   check.
4. Treat any final resolution as code: conformance tests may assert exact
   phrases or interfaces. If integration tests fail, inspect the combined
   edits and interface assumptions before attributing the failure elsewhere.
5. For [Roundtrip](#roundtrip), follow the bounded procedure below. Otherwise,
   send a precise failure back to the owning worker when its session is alive,
   then repeat the stable verification window after the fix.
6. The orchestrator owns shared-main staging, commits, ticket updates, and
   pushes. A worker may stage/commit in a separate worktree only under the
   explicit discussion-and-agreement exception above; the orchestrator still
   owns integration, shared tracker updates, pushes, and cleanup under the
   agreed deletion restrictions.

### Roundtrip

When the user requests **Roundtrip**, the orchestrator owns both reviews and
allows one round of worker corrections across the assignment. Keep worker
sessions available through the first review. Respect the original scope and
permissions, including any read-only limits.

1. **Review.** Pause writes after handoff. Inspect the actual changes against
   the request, check interactions between workers, and run relevant checks.
   If the combined result passes full verification with no findings, finish.
2. **Reassign once.** Group confirmed findings by owner. Send each affected
   worker the evidence, expected behavior, and checks to run. Resume only
   those workers within their assigned files. Reserve cross-owner fixes and
   findings without an available owner for the orchestrator.
3. **Review again.** Pause writes after the correction pass. Inspect the
   revised diff, verify each finding independently, and check the combined
   result for regressions.
4. **Finish personally.** Keep workers paused. Fix all remaining in-scope
   issues yourself, including new failures found during verification. Rerun
   the full suite after the last edit. Report worker corrections, your own
   fixes, verification results, and any blockers. Do not start another
   worker correction round.

## 4. Pitfalls (each of these cost us a debugging cycle)

- **Degenerate PTY size.** Without `stty cols/rows` before the agent starts,
  the TUI renders into a 1-column terminal. Unreadable; set it always.
- **Spinner-only output.** "Thinking" agents may emit output only in the OSC
  window title (a spinner). Stripped streams go quiet; raw bytes keep flowing.
  Hence: watch raw.log.
- **Frozen pipeline ≠ idle agent.** If raw.log stops at a suspiciously round
  size (pipe-buffer boundary), your tee/filter died (SIGPIPE cascade) while
  the agent runs on, blind. Check the pipeline processes (`ps -o stat,wchan`),
  then recycle the agent via session-resume with a fresh pipeline. ptycrunch's
  incremental bounded records prevent a newline-free run from accumulating
  indefinitely in the filter.
- **pkill self-match.** `pkill -f 'some pattern'` kills your *own* shell if
  the pattern appears in your own command line (it does — you just typed it).
  Use a character class to break self-match: `pkill -f 'scrip[t] -qfc'`.
- **Shell environment landmines.** Your background shells may run the user's
  shell init. We hit: an aliased `tmux` that didn't exist non-interactively,
  and an ssh-agent block that spawned agents and yanked sockets from every
  parallel launcher. Prefer absolute binary paths; treat login-shell side
  effects as hostile.
- **External kill sweeps.** The harness can kill all your background tasks at
  once for reasons outside your control (we traced one to an expired ssh key
  cascading into a connection drop; another to an exhausted spend limit).
  Design for it: pipelines are disposable, session state is durable, and
  recovery is always resume + "please continue" + re-verify.
- **Watcher lifecycle.** Arm watchers via the harness's background-task
  mechanism so their exit wakes you — a plain shell `&` completes silently
  and you sleep forever. Re-arm after every wake you don't act on; kill and
  re-scope watchers when the fleet changes (idle agents false-fire).
- **Sandbox quirks.** Snap/containerized CLIs may silently drop output
  (`--version` printing nothing) or be unable to write where you expect;
  errors may only appear in their own log files, not stderr.

## 5. What this technique is and isn't

Through the PTY the sub-agent genuinely cannot distinguish you from a human
operator: same keystrokes, same approval dialogs, same screen. What you gain
over headless modes is judgment-gated approvals, mid-flight redirection, and
compatibility with anything that runs in a terminal. What you pay is the
machinery above and the obligation to actually supervise: render screens at
wakes, gate approvals on evidence, and verify everything independently at
integration. The sub-agents' claims are inputs to your verification, never
substitutes for it.
