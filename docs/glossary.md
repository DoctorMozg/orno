# Glossary

Vocabulary you will see in the docs, in the codebase, and in event logs. Terms are grouped by what they describe.

## Core concepts

**Pipeline.** One JavaScript file (an ES module) that exports `plan` and `run`, and optionally `env` and `secrets`. The unit of input to `orno run`. See [Pipeline JS](reference/pipeline-js.md).

**`plan()`.** The synchronous export that returns the spec. `orno validate` and `orno plan` call it. `orno run` calls it first, then `run()`.

**`run()`.** The async export that drives the work with `ctx.agent.<name>(...)` and `ctx.cmd.<name>(...)`. Its JSON return value becomes `run_finished.output`.

**Spec.** The object `plan()` returns: `budget`, and optionally `agents`, `mcp_servers`, `commands` and `git`. Checked against a JSON Schema (`orno schema`) and then semantically, with every problem reported at once.

**Call / node.** One `ctx.agent`, `ctx.cmd`, `ctx.worktree.create` or `ctx.merge` invocation. Each call is a node with the id `<name>#<n>`, where `n` counts calls of that name from 1 in the order the script made them. Worktree and merge calls are `worktree#<n>` and `merge#<n>`. Ids are the same on every run of the same script and inputs.

**Run.** One execution of a pipeline. Identified by a `run_id` of the form `run_<ULID>`, generated at run start. A resumed or replayed run reuses the recorded id.

**Event.** One entry on the user-facing event log. Each event is wrapped in an envelope (`schema_version`, `seq`, `timestamp`, `event`) and serialized as NDJSON on stdout.

**Recording.** An NDJSON file written by `orno run --record`: one line per finished call (its node id, request hash, result, spend, failure and events), plus a header with the script hash, run id and clock. Consumed by `orno replay` and `orno run --resume`.

**Resume.** `orno run --resume <recording>`: answer calls from the recording while each call's id and request hash match, then run live from the first miss and for every call after it.

**Request hash.** A hash of a call's payload and its agent or command entry from `plan()`. A changed prompt, model, system prompt or argv gives a different hash, so a recording no longer answers that call.

## The five strictness dimensions

**Bounded iteration.** `policy.max_iterations` caps the number of times the agent loop can turn before the call fails with `iteration_limit_exceeded`.

**Bounded tool surface.** `allowed_tools` is the closed set of tool names the model may call. A name outside it ends the call.

**Bounded effects.** `policy.allow_mutations`, `policy.allow_network`, `policy.allow_context_writes`, and `policy.allowed_domains` / `blocked_domains` gate what tools can actually do. Violations produce typed events. The model sees the denial as a tool result. `policy.sandbox` adds OS-level confinement for `Bash`.

**Bounded resources.** `policy.max_total_tokens`, `policy.max_tool_calls`, `policy.max_subagent_depth`, and the optional `policy.max_cost_usd`. The run `budget` bounds the whole run. Wall clock is `timeout_secs`, on the budget and on each call.

**Bounded non-determinism.** Every agent and command call can be recorded and replayed. The script itself is deterministic: fixed `Date`, seeded `Math.random`, no I/O of its own.

## Budget and limits

**Run budget.** The `budget` object in the spec: `max_agent_calls` and `timeout_secs` (required), and `max_cmd_calls`, `max_total_tokens` and `max_cost_usd` (optional). `git.max_worktrees` bounds worktree creation the same way. A breach ends the run and cancels calls in flight.

**Wall clock.** The run's `timeout_secs`, also the deadline for `run()`. A script stuck in `while (true) {}` is interrupted at the deadline.

**`cancelled`.** The failure kind of a call that was still in flight when the run ended (budget breach, uncaught throw, `run()` returning, interrupt), or of a call the host cancelled on its own. An SDK host cancels one agent call with a per-call cancel (Python task cancellation, an npm `signal`), and the failure's reason is then `cancelled by the embedder`. In a direct `orno-core` embed, a `CancelHandle` does the same and the call returns `AgentError::Cancelled`.

## Agent loop

**Agent.** A named entry under `agents` in the spec: model, provider, system prompt, allowed tools, policy. Called by the script as `ctx.agent.<name>` and delegated to by other agents through `subagent.<name>` in `allowed_tools`.

**Iteration / loop turn.** One round of: send context to the model, receive a response, execute zero or more tool calls, append results to context.

**Subagent.** A child agent invoked from a parent via the `subagent.<name>` tool. Runs a fresh loop with its own policy. Cannot be more permissive than its parent.

**Compose-down rule.** A child's `allow_*` flags, roots and subagent depth cannot exceed its parent's. Checked by `orno validate`.

**Subagent depth.** `policy.max_subagent_depth` is the number of delegation levels still allowed below an agent: a subagent call is allowed while it is at least 1, and each child must declare at most its parent's value minus 1.

**`max_parse_retries`.** How many malformed tool-call argument payloads the loop feeds back to the model as tool results. The next one terminates the call. The default is 0.

**`output_schema`.** A JSON Schema on an agent for its final answer. The agent finishes through a synthetic `Respond` tool and the validated value comes back as `result.json`.

**`AgentResult`.** What `await ctx.agent.<name>(...)` resolves with: `text`, `json`, `state`, `usage`, `finish_reason` and `transcript`, the messages the call added. Pass `transcript` as `history` on the next call to continue the conversation.

**`CmdResult`.** What `await ctx.cmd.<name>(...)` resolves with: `ok`, `exit_code`, `signal`, `timed_out`, `stdout` and `stderr`. A failing command still resolves, so read `ok` to see whether it succeeded.

**`OrnoError`.** What a failed agent call rejects with. `e.kind` and the fields of the matching node failure are copied onto it. The class is not exported, so test `e.kind` to tell failures apart.

**Fence.** `fence(text)` from the `orno` module wraps text between `<untrusted-NONCE>` lines so a model reads it as data. `{ input }` on an agent call is fenced automatically.

## Tools

**Builtin tool.** A handler shipped with orno: `Bash`, `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SetState`.

**MCP tool.** A tool advertised by a Model Context Protocol server declared under `mcp_servers`. Referenced as `mcp.<server>.<tool>` in `allowed_tools` (or the wildcard `mcp.<server>.*`).

**Subagent tool.** The synthetic tool exposed for delegating to a child agent. Reference form: `subagent.<agent-name>`. Argument shape: `{ prompt: string }`.

**Effect class.** Declared category of side-effects a tool can produce. Builtins are classified statically (`Read` is local read-only, `Bash` is mutations plus network, etc.). MCP tools take the effect their server declares in `effect`, mutations plus network by default. orno relies on that declaration because it cannot introspect a remote server's per-tool semantics.

**`SetState`.** Builtin tool that writes single-level keys on the call's own state. Gated by `policy.allow_context_writes`. The script reads them as `result.state`.

**Command.** A fixed program declared under `commands` as an `argv` array, called with `ctx.cmd.<name>(args)`. It never goes through a shell and starts with a cleared environment. Agent policy does not apply to it.

**Roots.** `policy.roots`: the directories the file tools (`Read`, `Write`, `Edit`, `Grep`, `Glob`) are jailed to.

**Sandbox.** `sandbox: { ro?, rw?, network }` on a command or an agent policy: runs the child under bubblewrap (Linux only). See [Security](security.md#bubblewrap-sandbox).

**`unconfined_shell`.** Policy flag that accepts `Bash` next to `roots` or `allowed_domains`, which a shell escapes. Not needed when a real sandbox covers it.

## Git

**`git` block.** The opt-in `git: { repo, max_worktrees, merge_into }` in the spec. Without it the script has no `ctx.worktree` and no `ctx.merge`. See [git](reference/pipeline-js.md#git).

**Worktree.** A checkout of `git.repo` on its own branch `orno/<run id>/<name>`, made by `ctx.worktree.create` under the repository's git directory. A call bound to one with `workspace` works there and not in your checkout. Removed after a successful run unless it holds uncommitted changes or unmerged commits. See [Worktrees](reference/pipeline-js.md#worktrees).

**`workspace`.** The option on `ctx.agent.*` and `ctx.cmd.*` calls that binds the call to a worktree: for an agent it replaces `roots[0]`, for a command it sets the working directory.

**Merge queue.** `ctx.merge`: merges worktree branches into one named branch, one at a time, in a staging worktree. A conflicting or failing branch is a result, and the queue goes on. See [Merge queue](reference/pipeline-js.md#merge-queue).

**Staging worktree.** The worktree `ctx.merge` merges in, so your checkout is never touched. Made at the first merge into a branch and reused for the rest of the run.

**Verify.** The declared command `ctx.merge` runs in the staging worktree after each merge. A failure undoes that merge. It does not count against `max_cmd_calls`.

**`kept_worktrees`.** The `run_finished` field listing the worktree paths a run left on disk.

## Environment, secrets and the VM

**`env`.** `export const env = [...]`: the environment names a script may read through `ctx.env`. Values come from the process environment, `--env-file`, then `-e KEY=VAL`. Visible in events and recordings.

**`secrets`.** `export const secrets = [...]`: the credential names a script may reference. Values come from the process environment, then `--secrets-file`. Always redacted to `***`.

**Secret handle.** The frozen value `secret("NAME")` returns, `{ "$secret": "NAME" }`. JS never sees the value. Accepted in credential fields only (agent and MCP `headers`, MCP `env` and `auth`, command `env`).

**`orno` module.** The one importable module: `file`, `file.json`, `secret` and `fence`. Everything else must be a relative import inside the pipeline's directory.

**QuickJS VM.** The sandboxed JavaScript engine that runs the pipeline. No `fetch`, timers, filesystem or `process`. 64 MiB heap, 1 MiB stack, and a 5 s deadline for module load and for `plan()`.

## MCP

**MCP.** Model Context Protocol, the protocol for connecting agents to tool servers. orno acts as the MCP client.

**Stdio transport.** `transport: "stdio"`: orno spawns the server as a subprocess and speaks MCP over its stdin/stdout. Configured with `command` (an argv array) and `env`.

**Streamable-HTTP transport.** `transport: "http"`: orno talks MCP to a URL. Configured with `url`, optional `auth` (`kind: "bearer" | "basic" | "none"`) and optional `headers`.

**Tool advertisement.** At server start, orno calls `tools/list` and resolves any `mcp.<server>.*` wildcards in agent `allowed_tools` to the concrete set the server exposes.

## Events and runtime

**Event envelope.** `{ schema_version, seq, timestamp, event }`. The wire-format wrapper around every event. `seq` is a monotonically increasing integer, and `timestamp` is RFC 3339 UTC.

**`run_started` / `run_finished`.** Bracket script execution and managed teardown. MCP startup can precede `run_started`. Managed runs drain MCP sessions before `run_finished`, which carries the outcome and measured usage. Replay can emit legacy shutdown events after `run_finished`.

**`node_started` / `node_finished` / `node_timed_out`.** Per-call lifecycle events. `node_finished` carries `failure` populated exactly when `ok: false`.

**`NodeFailure`.** The typed reason a call failed: `executor_error`, `iteration_limit_exceeded`, `budget_exceeded`, `tool_denied`, `output_schema_violation`, `timed_out`, `node_payload_failure`, `cancelled`, `no_executor_registered`. See [Events](reference/events.md#nodefailure).

**`RunFailure`.** The typed reason a whole run failed, on `run_finished.error`: `exception`, `budget_exceeded`, `invalid_output`, `memory_limit`, `internal` or `replay_miss`.

**Redactor.** A per-run component that replaces secret values with `***` before emission. Redaction is by value: anything classified as a secret is masked, whichever source supplied it.

**Replay miss.** Replay reaches a call the recording does not hold, or holds with a different request. A hard error (`replay_miss`), never a fallback to the live API.

## CLI

**`orno run`.** Execute a pipeline. NDJSON events to stdout, tracing to stderr.

**`orno validate`.** Load the file, call `plan()` and validate the spec. Prints a one-line summary.

**`orno plan`.** Print the validated spec as JSON, with defaults filled in and secrets as handles. No LLM, no network, no `run()`.

**`orno replay`.** Re-run a recording written by `orno run --record`, answering every call from the file.

**`orno schema`.** Print the JSON Schema of the spec to stdout. Used to regenerate `schemas/pipeline.schema.json`.

**`orno types`.** Print the TypeScript declarations (`orno.d.ts`) for pipeline scripts.

**`orno completions`.** Emit shell completions for bash, zsh, fish, elvish, or powershell.
