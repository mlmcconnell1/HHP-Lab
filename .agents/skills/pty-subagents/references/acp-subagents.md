# Supervising ACP agents

Use `scripts/acp-agent.py` when an agent exposes the Agent Client Protocol (ACP)
over stdio and you need structured updates and explicit tool permission gates.
The helper owns one child process, negotiates ACP v1, creates or loads a
session, forwards updates, and allows one prompt at a time. It never approves
permissions implicitly. Its control and event streams are NDJSON; agent stderr
is inherited separately.

The helper is experimental. Cline 3.0.73 with Mercury High has passed live
checks for session creation, explicit model selection, approved reads and edits,
rejected edits, cancellation while awaiting permission, and session reload.
Use
the PTY workflow in [pty-subagents.md](pty-subagents.md) when you need the
interactive terminal and approval behavior.

## Start and control

For orchestrated workers, start the helper with a fresh name in the same
scratch directory as the PTY workers. For example, with `PTY_AGENTS_DIR`
exported, run `python3 scripts/acp-agent.py --name mercury`. Use
`scripts/watch-any.sh mercury` in a separate process. The named helper
reports [Pulse](pty-subagents.md#pulse) events without a terminal log.
Omitting the name keeps the standalone NDJSON interface without a bundle.

Continue draining stdout while waiting. The initial ACP `ready` event
allows the first prompt. A Pulse `ready` wake during a turn tells you to
check the corresponding command's result or error. For approvals, respond
to each outstanding request over stdin using its own ID.

Send one `start` command first. `argv` is an argument array and is executed
without a shell. `cwd` must be an existing absolute directory. `sessionId`
loads a prior session only when the agent advertises `loadSession`. `modelId` is
optional; the helper sends `session/set_model` and refuses to announce `ready`
if that request fails. This method is an agent extension, so use it only with
agents known to implement it.

```json
{"cmd":"start","argv":["cline","--config","/path/to/isolated-cline-profile","--thinking","high","--auto-approve","false","--acp"],"cwd":"/path/to/worktree","modelId":"mercury-3"}
```

After the `ready` event, send a prompt with a caller-chosen command ID:

```json
{"cmd":"prompt","commandId":1,"text":"Inspect the README and report its purpose."}
```

The control input accepts these commands:

| Command | Fields | Effect |
| --- | --- | --- |
| `start` | `argv`, `cwd`, optional `sessionId`, optional `modelId` | Launch, initialize, and set up a session. |
| `prompt` | integer `commandId`, string `text` | Begin one turn. A second active prompt receives `state_error`. |
| `permission` | request `id`, `response` | Answer a pending permission request. |
| `cancel` | none | Send `session/cancel` and resolve current pending permission requests as cancelled. |
| `shutdown` | none | Close the owned agent process and end the helper. |

A selected permission must name one offered `optionId`. For example, after
inspecting the request, select an offered allow or reject option:

```json
{"cmd":"permission","id":0,"response":{"outcome":"selected","optionId":"allow_once"}}
{"cmd":"permission","id":1,"response":{"outcome":"selected","optionId":"reject_once"}}
```

These option names are Cline examples; use the IDs actually offered by the
agent. To cancel a permission request, send `response: {"outcome":"cancelled"}`.
Never send an approval based only on the tool's
title; inspect its full request and apply the operator's normal approval rules.

## Events

Events are flushed NDJSON objects on stdout:

| Event | Fields | Meaning |
| --- | --- | --- |
| `ready` | `sessionId`, `agentInfo`, optional `modelId` | ACP initialization and session setup succeeded. |
| `update` | `sessionId`, `update` | An ACP `session/update` notification. |
| `permission` | `id`, `sessionId`, `toolCall`, `options` | The agent is waiting for an explicit decision. |
| `result` | `commandId`, `sessionId`, `stopReason` | The prompt RPC completed with the agent's stop reason; inspect the work independently before treating the task as done. |
| `error` | `commandId`, `fatal`, `code`, `message` | A command or protocol failure. Fatal errors end the child session. |
| `exit` | `reason`, `status`, `signal` | The helper finished or the agent ended unexpectedly. |

Treat only `result` as a completed prompt. A fatal error, timeout, malformed
message, RPC error, or child exit is not success. A turn timeout ends the
owned child so a late response cannot be mistaken for a later turn. Configure
positive finite waits with `ACP_INIT_TIMEOUT` (default 30 seconds),
`ACP_TURN_TIMEOUT` (600 seconds), `ACP_SHUTDOWN_TIMEOUT` (10 seconds),
`ACP_KILL_TIMEOUT` (5 seconds), and `ACP_WRITE_TIMEOUT` (5 seconds). Invalid
timeout settings fall back to their defaults. Agent and control lines are
limited to 4 MiB. The helper uses POSIX pipe polling; Linux is the tested host.

Fatal transport/setup failures exit nonzero. The `exit.status` field describes
the child process, which can exit zero even when its protocol failed; it is not
the helper's exit code. EOF on controller stdin and SIGINT/SIGTERM trigger owned
child cleanup. Cleanup does not remove files or promise to stop detached
processes launched by the agent.

## Mercury High through Cline

Keep the actual Inception key in keyagent and mercury-proxy. Cline receives
only the local placeholder token. For the existing isolated Cline profile,
set the provider to `openai-compatible`, its base URL to
`http://127.0.0.1:4000/v1`, and its model to `mercury-3`. The configured
process environment for the proxy-backed Cline profile includes:

```sh
export CLINE_PROVIDER=openai-compatible
export CLINE_MODEL=mercury-3
export CLINE_API_KEY=mercury-local
```

Launch Cline ACP with its isolated profile and explicit approval policy. Pass
`modelId: "mercury-3"` in `start`: Cline 3.0.73's `session/new` can otherwise
select its default `gpt-4o` even when the CLI model flag is present. Cline's
`session/set_model` extension has been observed to select Mercury successfully.
The `--thinking high` flag requests high reasoning effort. A local relay
verified actual outgoing `model: "mercury-3"` and `reasoning_effort: "high"`
during the live checks. The helper's `ready.modelId` reports the requested model
after the agent acknowledges selection; it does not inspect API requests.

Run the helper and have the supervising controller write the start command
above and subsequent controls to its stdin, then continuously read its stdout
events. The controller must drain stdout while the helper runs; event delivery
uses the helper's stdout pipe and a stalled reader can block event reporting.

```sh
python3 scripts/acp-agent.py --name mercury
```

For a later process, use the same profile and `cwd`, adding the saved
`sessionId` to `start`. Replay updates may arrive before `ready`. Wait for
`ready` before sending a new prompt. Never silently create a new conversation
when an explicitly requested load fails.

When using the helper, keep it attached to a supervising controller that reads
events continuously, routes updates, and decides each permission under the
user's authorization and repository rules. Do not set a blanket auto-approval
policy. ACP is a protocol, not a sandbox: the child retains its OS permissions,
and the helper advertises no filesystem or terminal capabilities. Raw events
and stderr can contain file contents, commands, and sensitive data; keep logs
local and do not commit them or real credentials.

Live acceptance was exercised on 2026-10-22 with Cline 3.0.73: the approved
fixture had the expected bytes, the rejected fixture remained unchanged,
cancellation returned `cancelled`, and a fresh helper reloaded the session and
recalled the earlier marker without tools. Recheck these behaviors after CLI
upgrades. Run the deterministic tests without API access using:

```sh
python3 -B -m unittest discover -s scripts -p test_acp_agent.py
```

ACP v1 initialization
and method details are documented at [Agent Client Protocol](https://agentclientprotocol.com/protocol/v1/initialization).
