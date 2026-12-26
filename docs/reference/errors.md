# Error reference

orno's error surface is a fixed set of `thiserror` enums in `orno-core::error`. Every enum is `#[non_exhaustive]`, so new variants can appear without a breaking change. Match with a wildcard arm.

Most failures never reach a caller as these types. A call's failure is flattened to a typed [`NodeFailure`](events.md#nodefailure) on the event stream and to an [`OrnoError`](pipeline-js.md#ornoerror) in the script. A run's failure is a [`RunFailure`](events.md#runfailure) on `run_finished`. The CLI prints anything that stops a run before it starts as `error: <context>: <cause>` on stderr and exits `1`.

## `PipelineError`

| Variant            | Fields         | Cause                                                                                                                                       |
| ------------------ | -------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `Validation`       | `String`       | The spec failed the schema or a semantic check. Several problems print as `N errors:` with one bullet each. See [plan()](pipeline-js.md#plan). |
| `UnresolvedSecret` | `name: String` | A secret handle reached a use site before secrets were resolved. A bug in the embedder, not in a pipeline.                                  |

`orno validate`, `plan`, `run` and `replay` share the same validation, so a `PipelineError` surfaces before the first call starts.

## `ScriptError`

Failures of the JS VM. What the script itself throws is `Exception`. The rest are limits and rules the host enforces.

| Variant          | Fields                   | Cause                                                                                              |
| ---------------- | ------------------------ | -------------------------------------------------------------------------------------------------- |
| `NotAScript`     | `path`                   | The pipeline path does not end in `.js` or `.mjs`, for example an old YAML pipeline.               |
| `Io`             | `path`, `#[source]`      | The pipeline file cannot be read.                                                                  |
| `ModuleRejected` | `importer`, `specifier`, `reason` | An import outside `orno` and relative `.js` / `.mjs` files inside the pipeline directory. |
| `Exception`      | `message`, `stack`       | An uncaught JS exception or syntax error, in the module, `plan()` or `run()`. A `run()` throw becomes `RunFailure::Exception`. |
| `Timeout`        | `phase`, `limit`         | Module load or `plan()` exceeded 5 s. In `run()` it surfaces as `RunFailure::BudgetExceeded` (`wall_clock`). |
| `MemoryLimit`    | `limit_bytes`            | The 64 MiB heap limit. In `run()`: `RunFailure::MemoryLimit`.                                      |
| `Cancelled`      |                          | The VM was told to stop (interrupt, run teardown).                                                 |
| `MissingExport`  | `name`                   | No `plan` export, or no `run` export when running.                                                 |
| `InvalidExport`  | `name`, `reason`         | `env` or `secrets` is not an array of distinct valid names, or a name is in both.                  |
| `PlanResult`     | `reason`                 | `plan()` returned a promise, `undefined`, or something that is not JSON.                           |
| `RunResult`      | `reason`                 | `run()` resolved to a value that is not JSON. Surfaces as `RunFailure::InvalidOutput`.             |
| `Engine`         | `String`                 | The JS engine failed for a reason that is not a script exception.                                  |
| `VmUnavailable`  |                          | The VM thread is gone.                                                                             |

## `TapeError`

Failures reading or writing a [recording](pipeline-js.md#recording-replay-and-resume).

| Variant         | Fields                       | Cause                                                                                              |
| --------------- | ---------------------------- | -------------------------------------------------------------------------------------------------- |
| `Io`            | `path`, `#[source]`          | The file cannot be created (`--record` target exists), read, or written. A torn last line from a killed run is dropped, not an error. |
| `Header`        | `path`, `expected`, `reason` | The first line is not a header of the format version this build reads, `2`. `reason` says which rule failed: the first line is missing, torn or not a header, the header names a different version (`it is version 1; record the run again with this build`), the header is malformed, a `cli` recording names no script or an SDK recording names one, or the `workflow` name is not valid. |
| `DuplicateCall` | `path`, `node_id`            | Two entries claim one call id.                                                                     |
| `Identity`      | `path`, `reason`             | The recording's host or workflow does not allow playback under this plan: the workflows differ, only one side names a workflow, or neither does and the hosts differ. `reason` is fixed text and never holds a workflow name, path or value. Raised by replay and resume. |
| `Timeline`      | `path`, `fault`              | Strict replay cannot place the recorded publications in one order. `fault` is a `TimelineFault`: `Unpositioned` (`a shutdown event has no position`), `OutsideDrain` (`a positioned event is outside the shutdown phase`), `Duplicate { position }` (`position N is used twice`) or `Gap { position }` (`position N is missing`). Resume does not check positions. |

## `NodeError`

Failures of the call dispatch path. They surface as `NodeFailure::ExecutorError` unless an agent termination has a typed kind: `AgentError::IterationLimitExceeded` becomes `iteration_limit_exceeded`, `BudgetExceeded` becomes `budget_exceeded`, `OutputSchemaViolation` becomes `output_schema_violation`, and both `UnknownToolCalled` and `Tool` wrapping `ToolError::Denied` become `tool_denied` (with `reason_code` `not_listed` for the first). `UnregisteredTool` stays `executor_error`.

| Variant          | Fields                                                 | Cause                                                                                     |
| ---------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| `Execution`      | `id: String`, `#[source] Box<dyn Error + Send + Sync>` | The executor returned `Err`: spawn failure, agent-loop error, transport error.            |

## `WorktreeError`

Failures from `ctx.worktree.create`, a `workspace` option, and the git commands under `ctx.merge`. A script sees it as an `OrnoError` of kind `executor_error`.

| Variant         | Fields                       | Cause                                                                                              |
| --------------- | ---------------------------- | -------------------------------------------------------------------------------------------------- |
| `InvalidName`   | `name`, `reason`             | The worktree name is empty, starts with `-` or `.`, or holds a character outside letters, digits, `.`, `_` and `-`. |
| `InvalidBase`   | `base`                       | `base` starts with `-`, which git would read as an option.                                         |
| `AlreadyExists` | `name`, `path`               | This run already made a worktree of that name.                                                     |
| `Git`           | `args`, `status`, `stderr`   | A `git` invocation exited non-zero, for example a `base` that resolves to no commit.               |
| `NotAWorkspace` | `name`, `reason`             | A `workspace` or merge branch is not at the path this run made it at, or is gone.                  |
| `Io`            | `context`, `#[source]`       | `git` could not be started, or the filesystem refused.                                             |

## `MergeError`

`ctx.merge` raises one of these when it cannot finish. A branch that conflicts or fails verification is a result, not an error. A script sees it as an `OrnoError` of kind `executor_error`.

| Variant           | Fields             | Cause                                                                                         |
| ----------------- | ------------------ | --------------------------------------------------------------------------------------------- |
| `InvalidInto`     | `into`, `reason`   | `into` is empty, starts with `-`, or is not a branch name git accepts.                        |
| `IntoNotAllowed`  | `into`             | `into` matches no `git.merge_into` glob.                                                      |
| `BranchCheckedOut`| `into`, `path`     | `into` is checked out in a worktree other than the merge's own staging worktree.              |
| `NoBranches`      |                    | The queue is empty.                                                                           |
| `DuplicateBranch` | `name`             | A worktree is queued twice.                                                                   |
| `InvalidBase`     | `name`, `base_sha` | The recorded base is not a commit of the first branch's history.                              |
| `NoIdentity`      | `detail`           | Git has no `user.name` or `user.email` to commit with.                                        |
| `Git`             | `WorktreeError`    | A git command under the merge failed.                                                         |

## `AgentError`

The agent loop raises these. Each variant maps to one of the [five strictness dimensions](../glossary.md#the-five-strictness-dimensions) or to a tool or LLM failure surfaced through the loop.

| Variant                  | Fields                                              | Cause                                                                                                                                                                  |
| ------------------------ | --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `InvalidPolicy`          | `String` (tuple variant)                            | The policy was rejected before the first LLM call (e.g. `max_iterations: 0`, or Read/Write/Edit/Grep/Glob listed with empty `roots`, `output_schema` with `max_tool_calls: 0`).                                            |
| `IterationLimitExceeded` | `max: u32`                                          | The loop reached `policy.max_iterations` without a `stop` finish reason. Bounded-iteration breach.                                                                     |
| `UnknownToolCalled`      | `name: String`                                      | The model called a tool not in `allowed_tools`. Bounded-tool-surface breach. Terminates immediately, no retry. Reported as `tool_denied` with `reason_code: not_listed`. |
| `UnregisteredTool`       | `name: String`                                      | An `allowed_tools` entry has no registered handler. A configuration error raised before the first LLM call; reported as `executor_error`. |
| `BudgetExceeded`         | `kind: BudgetKind`                                  | `Tokens` (`max_total_tokens`), `Cost` (`max_cost_usd`) or `ToolCalls` (`max_tool_calls`) breached. All three budgets cover the whole subagent tree. Bounded-resources breach.                        |
| `OutputSchemaViolation`  | `errors: Vec<String>`                               | The agent has an `output_schema` and the third failed attempt to deliver a matching `Respond` call (invalid arguments, or a plain-text finish) ended the run. `errors` are the last attempt's violations. |
| `ParseFailed`            | `tool: String`, `error: String`                     | A tool's arguments failed to parse and the run's `max_parse_retries` allowance (default 0) was spent. |
| `Tool`                   | `name: String`, `#[source] ToolError`               | A tool handler returned a terminal `ToolError`. Recoverable errors never reach this variant. They are fed back to the model.                                           |
| `Llm`                    | `#[from] LlmError` (tuple variant)                  | The transport returned `LlmError`. Terminates the node.                                                                                                                |
| `HookAborted`            | `hook: String`, `reason: String`                    | An embedder's `LoopHooks` method returned `HookAbort`. `hook` is `before_llm_call`, `before_dispatch` or `after_result`, and it counts when the hook ran in a subagent at any depth. Reported as `executor_error`, not a typed failure. |

In Python and npm, a winning hook abort normally rejects the awaited agent call
with `OrnoError` kind `executor_error`. The worker may redact or shorten
``hook `<kind>` aborted the agent run: <reason>``, or report `privacy_blocked`
if settlement privacy rules block the reply. If the SDK registers hooks
and the worker lacks the `hooks` capability, the run fails before it starts
with an [SDK `protocol` error](#sdk-protocol).

## `SandboxError`

Raised when a configured sandbox cannot be applied. The first three stop a run before it starts. The CLI prints them as `the run needs a sandbox it cannot set up: ...`.

| Variant               | Meaning                                                                                       |
| --------------------- | --------------------------------------------------------------------------------------------- |
| `UnsupportedPlatform` | A sandbox is configured on a non-Linux platform.                                              |
| `BwrapNotFound`       | No `bwrap` executable on `PATH`. Install bubblewrap.                                          |
| `InvalidPath`         | A sandbox path (`path`, from `field`: `ro`, `rw` or `roots`) is empty, has a NUL byte or `..`, is the file system root, is relative where an absolute path is required, or cannot be resolved to an existing path. |
| `RwOutsideRoots`      | An `rw` path resolves (through symlinks) outside the agent's `roots`.                         |
| `WorkdirNotMounted`   | The command's working directory is in no `ro` / `rw` path.                                    |
| `Workdir`             | The working directory could not be resolved on the host.                                      |
| `NotPrepared`         | A sandboxed call reached an executor built without `bwrap`. It fails rather than run open.    |
| `FeatureDisabled`     | A sandbox is configured in a build compiled without the `sandbox` cargo feature. It can stop a run before it starts or fail a call. |

## `LlmError`

Raised at the `LlmTransport` seam and mirrored to `LlmFailure` on the event wire (`Event::LlmRequestFailed`).

| Variant         | Fields                                                          | Cause                                                                                                                                     |
| --------------- | --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `Rejected`      | `String` (tuple variant)                                        | The transport refused the request before it left the process. Wire form: `LlmFailure::Other`.                                             |
| `AuthFailed`    | `provider: String`                                              | HTTP 401/403. Wire form: `LlmFailure::AuthFailed`. A missing API key is a `ConfigError` instead.                                          |
| `RateLimited`   | `provider: String`                                              | HTTP 429, except a spend limit (see `ApiError`). Retried (see [LLM retries](#llm-retries)); it surfaces once the attempts are spent or the next wait would reach the deadline. Wire form: `LlmFailure::RateLimited`. |
| `ModelNotFound` | `provider: String`, `model: String`                             | HTTP 404 whose body mentions the model. Any other 404 is an `ApiError`. Wire form: `LlmFailure::ModelNotFound`.                           |
| `ApiError`      | `provider: String`, `status: u16`, `body: String`               | Any other HTTP failure. 408, 409, 425 and 500-599 are retried first (see [LLM retries](#llm-retries)). A 429 whose body reports `error_code: enforced_spend_limit_reached` is an `ApiError` with status 429, never retried, so the script can read the body. The in-memory body is capped at 512 bytes. Wire form: `LlmFailure::ApiError { status, body_excerpt }`. |
| `Transport`     | `#[source] Box<dyn Error + Send + Sync>` (tuple variant)        | Network, timeout or other transport problem. Connect and network-timeout failures are retried (see [LLM retries](#llm-retries)). A non-streamed attempt is cut off after 5 minutes. A streamed attempt is cut off when connect plus its first event take over 5 minutes, or when no event arrives for 5 minutes; a stream that keeps sending events has no total cap beyond the call or run timeout or a cancel. A timed-out attempt is not retried. Wire form: `LlmFailure::Transport`, with the error text capped like `body_excerpt`. |
| `ConfigError`   | `String` (tuple variant)                                        | Misconfiguration caught before any network call: unknown provider, or a missing API key (the message names the env var to set). Wire form: `LlmFailure::ConfigError`. |
| `ParseError`    | `String` (tuple variant)                                        | The provider returned a payload the adapter could not parse. Wire form: `LlmFailure::ParseError`.                                         |

### LLM retries

The transport retries a failed LLM call when the response status is 408, 409, 425, 429 or 500-599 (Anthropic's 529 included), or when the connection failed or the HTTP client reported a timeout. A timed-out attempt is not retried: a non-streamed attempt is cut off after five minutes, and a stream when connect plus its first event take over five minutes or when no event arrives for five minutes. A stream that keeps sending events has no total cap beyond the call or run timeout or a cancel. Two responses are never retried: one with the header `x-should-retry: false`, and a 429 whose body reports `error_code: enforced_spend_limit_reached`, inside the `error` object or beside it. That spend-limit 429 surfaces as `api_error` with status 429, not `rate_limited`, because waiting does not lift it. Any other status fails on the first attempt.

The `retry` policy sets the limits, at plan level and per agent; an agent's own `retry` wins over the plan's:

- `retry.max_attempts` counts every attempt, the first included (1 to 10, default 3).
- `retry.base_delay_ms` (default 500) is the wait before the first retry. Each later wait doubles, with jitter that draws it from [d/2, d].
- `retry.max_delay_ms` (default 8000) caps every wait.

A `retry-after` header, in seconds or as an HTTP date, replaces the backoff for that wait and is still capped by `max_delay_ms`. A wait that would end at or past the deadline, the call's `timeout_secs` or the run's `budget.timeout_secs`, whichever comes first, is not taken: the call fails at once with the last provider error. A subagent's waits are bounded by the run's deadline only. A streamed call is retried only before its first text delta reaches the caller; after that, a retry would repeat text.

## `ToolError`

A failing `ToolHandler::invoke` call returns one of these. `ToolError::is_recoverable()` decides what the agent loop does next: recoverable errors are fed back to the model as an `error: <message>` tool result and the loop continues. Every other variant terminates the node as `AgentError::Tool`.

| Variant         | Fields                                                              | Recoverable | Cause                                                                                                                                              |
| --------------- | ------------------------------------------------------------------- | ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Recoverable`   | `name: String`, `kind: RecoverableKind`, `message: String`          | yes         | The tool ran and failed in a way the model can act on. `kind` is listed below.                                                                     |
| `NotImplemented`| `name: String`, `feature: String`                                   | yes         | The tool declared a feature its handler does not implement yet. Reported to the model as `error: tool ... not yet implemented: ...`.               |
| `Invocation`    | `name: String`, `#[source] Box<dyn Error + Send + Sync>`            | no          | The underlying I/O or API call failed in a way the model cannot fix (spawn failure, WebFetch URL, redirect or address denial, Bash `cwd` outside the root, MCP transport error). |
| `InvalidArgs`   | `name: String`, `message: String`                                   | no          | The argument JSON did not match the tool's schema. The first `max_parse_retries` of these in an agent run are fed back to the model, and the next one terminates with `AgentError::ParseFailed`. With the default of 0 it becomes `ParseFailed` at once. |
| `StateTooLarge` | `name: String`, `bytes: usize`, `cap: usize`                        | no          | A `SetState` write would push the call's `state` past `--stderr-tail-bytes`. The write is rejected and the previous state is kept.     |
| `Denied`        | `code: ToolDenialCode`, `reason: String`                            | no          | A runtime safety check inside the handler refused the call: a path escaping `roots`, a symlink, empty `roots` for Read/Write/Edit/Grep/Glob, Bash `cwd` without `roots`, a sandbox that cannot start, a `WebFetch` URL or redirect target, a rendered subagent root outside the parent's roots. `code` becomes the event's [`reason_code`](events.md#tool_denied). Distinct from the effect-class gate, which feeds a `denied: ...` result back to the model and never terminates. |
| `HookAborted`   | `hook: String`, `reason: String`                                    | no          | Raised only by the subagent tool when a subagent's hook stopped its run. The parent loop re-raises it as `AgentError::HookAborted`. |

### `RecoverableKind`

Serialized as snake_case. A recording stores it, so a replayed recoverable failure keeps its kind.

| Kind            | Raised by                                                                                       |
| --------------- | ----------------------------------------------------------------------------------------------- |
| `not_found`     | A path the model named does not exist (`Read`, `Edit`).                                         |
| `invalid_data`  | A path exists but cannot be used as asked.                                          |
| `timeout`       | `Bash` hit its `timeout_secs` (the message includes partial output), `WebFetch` timed out, or an MCP call ran past its limit (`McpError::CallTimedOut`). |
| `no_match`      | `Edit`'s `old_string` matched zero or several places.                                           |
| `tool_reported` | An MCP tool returned `isError: true`.                                                           |

## `McpError`

The MCP client returns these for transport and lifecycle failures. A server's `isError: true` reply is an `McpToolCallResult` with `ok: false`. The handler returns `RecoverableKind::ToolReported` so the agent can continue.

| Variant                | Fields                                                              | Cause                                                                                                                  |
| ---------------------- | ------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `SpawnFailed`          | `server: String`, `#[source] Box<dyn Error + Send + Sync>`          | The MCP server subprocess failed to start (stdio transport).                                                           |
| `HandshakeFailed`      | `server: String`, `#[source] Box<dyn Error + Send + Sync>`          | The `initialize` + `tools/list` handshake failed (for HTTP: bad URL, headers or auth. For stdio: process exited mid-handshake). |
| `CallFailed`           | `server: String`, `tool: String`, `#[source] Box<dyn Error + Send + Sync>` | A `tools/call` request failed at the transport level, such as a connection drop. The agent loop treats it as terminal (`ToolError::Invocation`). |
| `CallTimedOut`         | `server: String`, `tool: String`, `after_secs: u64`                 | No reply within the call's limit: the server's `call_timeout_secs`, else `mcp_defaults.call_timeout_secs`, else 30, cut to what is left of `budget.timeout_secs`. `after_secs` is the limit applied, rounded up to whole seconds. `after_secs: 0` means the run deadline had already passed, so the call was never sent. Otherwise the server is sent a cancel. The agent loop surfaces it to the model as `RecoverableKind::Timeout`, warning that the call may have partly run, or with `after_secs: 0` that the run's time budget ran out. |

## SDK `worker_timeout`

The Python and npm SDKs raise an `OrnoError` with kind `worker_timeout` when the `orno sdk-run` worker stops answering. Its `details` (`WorkerTimeoutDetails` in both SDKs) say which timer fired:

| Field          | Phase            | Meaning                                                                                                   |
| -------------- | ---------------- | --------------------------------------------------------------------------------------------------------- |
| `kind`         | both             | Always `worker_timeout`.                                                                                  |
| `phase`        | both             | `handshake`: the worker did not send its `ready` frame. `run`: the run did not finish after `start`.     |
| `elapsed_secs` | both             | Seconds from the worker's spawn to the timeout, including the handshake.                                 |
| `timeout_secs` | both             | The timer that fired: 30 for the handshake; for the run, `budget_secs + margin_secs`, or the SDK's `timeout_secs` / `timeoutSecs` when given. |
| `budget_secs`  | `run` only       | The plan's `budget.timeout_secs`. Present even when `timeout_secs` overrides the deadline.                |
| `margin_secs`  | `run` only       | The 60 seconds the SDK adds to the budget to cover MCP server startup and drain.                          |

The run timer starts when the SDK sends `start`, so the message states the total deadline counted from spawn: the handshake time plus the run `timeout_secs`. The SDK then stops the worker as on any shutdown: stdin EOF, `SIGTERM` (POSIX), then a kill.

## SDK `protocol`

The Python and npm SDKs raise an `OrnoError` with kind `protocol` and `details` `{ "kind": "protocol" }` when the worker breaks the SDK protocol: the run ends without a `run_finished` event, or `run_finished` carries no valid `usage` on a run that did not fail (a failed run keeps its own failure kind). See `_session.py` in `python/src/orno` and `session.ts` in `npm/orno/src`.

The SDK also reports kind `protocol` when the worker's `ready` frame omits a
capability required for the requested feature. For example, npm can report the
following error when you pass a per-call signal:

```
Orno worker 2.3.0 does not support per-call cancel; upgrade orno to match the SDK
```

The worker's `ready` frame lists its `capabilities`, and the SDK treats a missing list as empty. A live npm per-call `signal` requires `cancel`. Streamed text deltas require `deltas`. Registering any loop hook requires `hooks`, and the SDK checks it before sending `start`. Read the missing capability and the worker version in the error's `details`.

| Field            | Meaning                                                    |
| ---------------- | ---------------------------------------------------------- |
| `kind`           | Always `protocol`.                                         |
| `capability`     | The capability the worker lacks, such as `cancel`.         |
| `worker_version` | The worker's version from its `ready` frame.               |

For an already-aborted signal, the npm SDK rejects the call locally with kind `cancelled` before the capability check.

With a worker that lacks `cancel`, the Python SDK still propagates `asyncio.CancelledError` from the agent await. It logs one warning per run on `orno._run` with the worker version and raises no capability error. The worker call keeps running until it finishes or the run ends, whichever comes first. Python drops any late reply.

## SDK `refused`

The Python and npm SDKs raise an `OrnoError` when the SDK or the `orno sdk-run` worker refuses a run before it starts. The error's `kind` is one of the `RefusalKind` values below, and its `details` (`RefusalErrorDetails` in both SDKs) is `{ "kind": "<refusal_kind>" }`.

| `kind`             | Stage                | Cause                                                                                                                                                                           |
| ------------------ | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `invalid_options`  | Pre-spawn, Stage 1, or Stage 2 | Invalid or conflicting SDK or tape options: combining `replay` with `record` or `resume`, passing the same file for `record` and `resume` (including symlink collisions), an empty/whitespace/NUL tape path, an invalid or missing `--host` with tape flags, an out-of-range numeric run limit, or a malformed `start` frame. |
| `tape_io`          | Stage 1 or Stage 2   | The recording file cannot be read (`replay` or `resume`), the `record` target already exists, or the recording file cannot be created.                                          |
| `tape_format`      | Stage 1              | The recording file is malformed, uses an unsupported format version (this build reads format `2`), contains a duplicate call entry, or fails strict replay timeline position checks. |
| `tape_identity`    | Stage 1 or Stage 2   | The recording's host, `workflow`, middleware `policy_digest`, or (on strict replay) `env` does not match the current plan or start request.                                     |
| `tape_privacy`     | Stage 2              | Declared `env` values or the plan's `workflow` name would be altered or blocked by secret redaction or active privacy rules when opening a `record` or `resume` run.           |
| `plan_invalid`     | Stage 2              | The plan returned by `plan()` failed schema, secret, or semantic validation, or could not be serialized for request hashing.                                                    |
| `preflight_failed` | Stage 2              | Runtime preflight failed before the run started (for example, missing provider credentials, an invalid endpoint, sandbox setup failure, or a missing git work tree). When `record` is active, the worker writes a refused-header recording so replaying it reproduces the same refusal. |

Pre-start refusals stop the run without emitting `run_started` or `run_finished`:

- **Pre-spawn and Stage 1 (before `ready`)**: local option validation (`invalid_options`) and Stage 1 worker refusals (missing or invalid input recording, existing `record` target, symlink collision) fail before `plan()` or the run callback executes.
- **Stage 2 (after `start`, before `started`)**: plan validation, identity/policy/privacy admission, recorded pre-start refusals, and runtime preflight failures fail after `plan()` returns and before the run callback executes.

## See also

- [Events](events.md): `NodeFailure`, `RunFailure` and `LlmFailure` mirror this surface on the wire.
- [Pipeline JS › OrnoError](pipeline-js.md#ornoerror): what a script sees.
- [Exit codes](exit-codes.md).
- [Five strictness dimensions](../glossary.md#the-five-strictness-dimensions): the contract behind most `AgentError` variants.
