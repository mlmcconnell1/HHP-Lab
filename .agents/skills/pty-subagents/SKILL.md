---
name: pty-subagents
description: Launch, supervise, recover, and integrate interactive CLI coding agents through PTYs. Use Roundtrip for one worker correction pass followed by orchestrator review and fixes.
---

# Driving pty-subagents

## Choosing built-in or PTY workers

Honor the user's choice of mechanism and worker limit. When the choice is
open, look at which decisions workers must share and how many independent
results you can review. Check the built-in worker slots available in this
session. Three is a common limit and can vary by environment.

- **Prefer built-in workers for tightly coupled architecture.** For example,
  a schema change may affect planning, execution and replay. Keep one owner
  for the contract, use direct messages to resolve design questions, and
  give reviewers the same acceptance criteria. Built-in status and handoffs
  make frequent coordination easier.
- **Prefer PTYs for wider independent work.** When more than three workers
  can make progress independently and built-in slots are full, PTYs can
  cover separate studies, audits or test suites in one wave. Each additional
  terminal adds prompt monitoring, resource use and a handoff to verify.
  Limit concurrency by test capacity and available review time.
- **Combine the two for mixed work.** Settle the shared interface and one
  representative example with a small team first. Then distribute independent
  cases across PTYs with explicit file ownership and separate output paths.
  Route new interface questions back to the owner. Pause affected cases
  until the decision is shared.

For either mechanism, record the starting tree and assign read-only work
where possible. Luna High workers have occasionally deleted files despite
instructions under both mechanisms. Require in-place edits, check for
unexpected deletions and out-of-scope changes during work and at handoff,
and stop the affected worker if either appears. Preserve recoverable work
and follow repository rules for recovery.

With **Roundtrip**, budget time to check each worker's actual inputs,
execution path and results against the acceptance criteria. A passing test
can exercise the wrong workflow or use a superseded baseline.

## Supervising PTY workers

Use [Pulse](references/pty-subagents.md#pulse) automatically when supervising
workers. Run `scripts/watch-any.sh --status` for a snapshot and omit
`--status` to wait for attention. Inspect the actual prompt before answering
and verify the work after each turn. Keep the quiet-log fallback for workers
without reliable events.

Say **Roundtrip** on an active PTY assignment or include it in a new request
such as “Use PTY workers to fix the parser. Roundtrip.” The orchestrator
reviews the work, sends findings back once, reviews the revisions, then
personally fixes and verifies what remains. Follow the
[Roundtrip procedure](references/pty-subagents.md#roundtrip) when requested.

For the complete architecture, operating procedure, approval policy, recovery
guidance, and pitfalls, read
[references/pty-subagents.md](references/pty-subagents.md).

For supervised ACP agents with a native stdio protocol, read
[references/acp-subagents.md](references/acp-subagents.md). The ACP helper is
experimental and complements the PTY workflow; it does not replace terminal
supervision for agents whose ACP tool flow is not yet verified.

For **Luna High** (Codex with `gpt-6-luna` and high reasoning through the
operator's existing ChatGPT login), another Codex model, or **Mercury High**
(Mercury 3 with high reasoning through the local credential proxy), see
[Selecting a model and reasoning effort](references/pty-subagents.md#selecting-a-model-and-reasoning-effort).

The PTY workflow uses ordinary shell tools and the packaged helpers. A
non-Codex supervisor can run it under the same OS account as the operator;
Codex CLI then inherits that account's existing login and user configuration.
No Codex-native delegation interface is required.

Reusable helpers are under `scripts/`. Resolve their paths relative to this
skill directory; do not assume the skill was installed at a fixed absolute path.

Before launching the workflow, check its runtime prerequisites. In particular,
the screen renderer requires Python and `pyte`; agentenv copies skill files but
does not install runtime dependencies. Install `pyte` in a per-user virtual
environment such as `~/.local/share/pty-subagents/venv` and run
`scripts/render.py` with that environment's `bin/python`. Keep model wrappers
such as `codex-luna-high` in a per-user directory on `PATH`, such as
`~/.local/bin`. Never put either in the supervised repository. The helper
scripts report actionable errors when a prerequisite is missing.
