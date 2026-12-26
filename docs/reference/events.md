# Event reference

`orno run` and `orno replay` emit NDJSON events on **stdout**, one envelope per line. The stream is the public, versioned wire format. Internal `tracing` JSON goes to **stderr** under a separate, unversioned schema, so don't feed the two to one consumer.

This page documents the envelope, every `Event` variant, and the typed failure payloads.

## Envelope

```json
{
  "schema_version": 10,
  "seq": 1,
  "timestamp": "2026-04-21T15:30:00.123456789Z",
  "event": { "type": "...", ... }
}
```

| Field            | Type    | Description                                                                                      |
| ---------------- | ------- | ------------------------------------------------------------------------------------------------ |
| `schema_version` | integer | The version of this envelope's event shape; see the table below. |
| `seq`            | integer | Strictly increasing emission order, starting at `1`. The ordering key.                           |
| `timestamp`      | string  | RFC 3339 UTC instant. Joinable with stderr `tracing` lines on wall clock.                        |
| `event`          | object  | Internally tagged: `event.type` discriminates.                                                   |

`Event` is `#[non_exhaustive]`: consumers must tolerate unknown `type` values. New variants land without a version bump.

Each envelope carries the version of its own event's shape, so one run mixes versions:

| `schema_version` | Envelopes |
| ---------------- | --------- |
| `10` | `run_started`, `run_finished`, `llm_request_started`, `llm_response_received`, `tool_call_recorded` |
| `9`  | `tool_denied`, and `node_finished` whose failure is `tool_denied` |
| `8`  | `node_finished` whose failure is `privacy_blocked` or `context_overflow` |
| `7`  | Every other envelope |

Version history: 5 added `run_finished.output` / `error`, the `cancelled` failure and the `<name>#<n>` node ids with kinds `agent` and `cmd`. 6 removed `node_skipped`, `run_finished.skipped_nodes` and the `template_render_failed` failure with the YAML pipeline format. 7 added `worktree_created`, `merge_step`, `run_finished.kept_worktrees`, the `worktrees` budget kind and the node kinds `worktree` and `merge`. 8 added the `privacy_blocked` and `context_overflow` failures. 9 added `reason_code` and `terminal` to `tool_denied`, `reason_code` to the `tool_denied` failure, and moved calls to a tool missing from `allowed_tools` from `executor_error` to `tool_denied`. 10 renamed the `usage` counts `prompt_tokens` and `completion_tokens` to `input_tokens` and `output_tokens`, and added `run_started.orno_version`, `run_finished.usage`, `llm_request_started.effort` and `tool_call_recorded.reason_code`.

### Schema and SDK types

[`schemas/events.schema.json`](../../schemas/events.schema.json) is the JSON Schema of an envelope, generated from the Rust types; `orno schema --events` prints the same document. Fields that are always written are `required`, and a nullable field is written as `null`. A field the event may leave out is not required. The SDK event types are generated from this file, one per variant: `RunFinishedEvent` and the others in the Python and npm packages, plus a `KnownEvent` union. An envelope's `event` stays open, so events from a newer engine still type-check. Narrow one with `is_event(event, "run_finished")` in Python or `isEvent(event, "run_finished")` in TypeScript.

SDK text deltas travel in separate `delta` frames outside the event schema and the `on_event` and `onEvent` streams.

## Nodes

Each `ctx.agent.<name>(...)` or `ctx.cmd.<name>(...)` call is a node with the id `<name>#<n>`, where `n` counts calls of that name from 1 in the order the script made them. A `ctx.worktree.create` call is `worktree#<n>` and a `ctx.merge` call `merge#<n>`. Ids are the same on every run of the same script and inputs. Nodes start in call order, and with `Promise.all` their later events interleave. If a command exits non-zero, it finishes `ok: false` with a `node_payload_failure`, although the script still receives its result. Calls the script never makes, and calls rejected before dispatch for an unknown name or bad argument, emit nothing.

Calls with [display metadata](pipeline-js.md#call-metadata) include optional `phase` and `label` strings on both `node_started` and `node_finished`. The node ID remains the event correlation key. When a recording omits both fields, replay progress shows the node ID in the unphased group.

## Lifecycle events

### `run_started`

The first event of a run. A failure before the run starts (file unreadable, `plan()` error, validation, secrets, sandbox setup, an existing `--record` target) emits no events: stdout stays empty and the error goes to stderr.

```json
{ "type": "run_started", "run_id": "run_01J5K9...", "orno_version": "3.0.0" }
```

`run_id` is `run_` plus a 26-character Crockford ULID. A resumed run reuses the recorded id. `orno_version` is the version of the engine that emitted the event, always present; `orno replay` reports its own version, not the recording's.

### `run_finished`

Emitted once the run ends, for every outcome after the run started: success, `run()` throwing, a budget breach, an MCP handshake failure, SIGINT or SIGTERM. Managed runs drain MCP servers, finish worktree cleanup and synchronize any recording before publishing it. MCP shutdown events follow it only when replay preserves the order of a legacy recording.

```json
{
  "type": "run_finished",
  "run_id": "run_01J5K9...",
  "ok": false,
  "failed_nodes": ["lens#2"],
  "error": { "kind": "exception", "message": "boom", "stack_tail": "    at run (pipeline.js:12:9)" },
  "usage": { "input_tokens": 820, "output_tokens": 240, "total_tokens": 1060, "cost_usd": 0.0071 }
}
```

| Field          | Type            | Description                                                                                                  |
| -------------- | --------------- | ------------------------------------------------------------------------------------------------------------ |
| `run_id`       | string          | Same as `run_started`.                                                                                       |
| `ok`           | boolean         | `true` when `run()` returned a JSON value (or nothing) within budget. Failed calls the script caught do not make it `false`. |
| `failed_nodes` | array of string | Calls that finished `ok: false`, in the order they finished, including ones the script caught. Can be non-empty with `ok: true`. A graceful interrupt appends `"<interrupted>"`. |
| `output`       | any, optional   | What `run()` returned, redacted. Absent for `undefined`, `null` and failed runs.                             |
| `error`        | RunFailure, optional | Why the run failed. Absent on success and on an interrupt.                                                                       |
| `kept_worktrees` | array of string, optional | Absolute paths of the worktrees the run created and left on disk: all of them when the run failed or was interrupted, and on success those holding uncommitted changes or unmerged commits, or whose removal failed. Absent when empty, and never reproduced by `orno replay`. See [Worktrees](pipeline-js.md#cleanup). |
| `usage`        | RunUsage        | Token and cost totals of every agent call in the run, subagents included. Always present, on failed runs too. |

`usage` has these fields:

| Field                | Type              | Description |
| -------------------- | ----------------- | ----------- |
| `input_tokens`       | integer           | Prompt tokens across every agent call. |
| `output_tokens`      | integer           | Completion tokens across every agent call. |
| `total_tokens`       | integer           | Tokens charged to the run's token budget. With a `cache_read_usd_per_mtok` price, a cache read counts at the ratio of that price to the input price, so this can be less than `input_tokens + output_tokens`. |
| `cache_read_tokens`  | integer, optional | Part of `input_tokens` served from a provider cache. Absent when zero, or when `pii` is set for the run or any agent. |
| `cache_write_tokens` | integer, optional | Part of `input_tokens` written to a provider cache. Absent like `cache_read_tokens`. |
| `cost_usd`           | number, optional  | Spend in USD. Absent when nothing priced was spent. |

A call that crossed a budget is counted, since it was paid for. `orno replay` reproduces the recorded totals. A graceful SIGINT or SIGTERM reports measured usage, including usage charged by interrupted calls. An MCP startup failure has zero usage.

On graceful SIGINT or SIGTERM, `failed_nodes` lists failed nodes in publication order and ends with one `"<interrupted>"` entry. The event omits `output` and `error`. See [exit codes](exit-codes.md#orno-run).

#### RunFailure

Internally tagged on `kind`, `#[non_exhaustive]`. Free text is redacted and bounded.

| `kind`            | Fields                  | Cause                                                                                              |
| ----------------- | ----------------------- | -------------------------------------------------------------------------------------------------- |
| `exception`       | `message`, `stack_tail` | `run()` threw or rejected and nothing caught it. `stack_tail` is the last 8 lines of the JS stack. |
| `budget_exceeded` | `budget_kind`           | A run-level limit broke. In-flight calls were cancelled. A script that outlives `timeout_secs` is `wall_clock`. |
| `invalid_output`  | `reason`                | `run()` returned something that is not JSON (a `BigInt`, a cycle).                                 |
| `memory_limit`    | `limit_bytes`           | The script exceeded the 64 MiB VM heap.                                                            |
| `internal`        | `message`               | The VM or host failed for a reason that is not the script's, such as a missing `run` export.       |
| `replay_miss`     | `node_id`, `reason`     | `orno replay` reached a call its recording does not hold, or holds with a different request. The call never starts. |
| `mcp_server_failed` | `server`, `reason`    | An MCP server failed to spawn or handshake, so `run()` never started. `reason` matches the `mcp_server_crashed` event. |

### `node_started`

Emitted just before a call runs. For a replayed call, just before its recorded events.

```json
{ "type": "node_started", "run_id": "run_...", "node_id": "review#1", "node_kind": "agent" }
```

Built-in calls have kind `"agent"`, `"cmd"`, `"worktree"` or `"merge"`. A custom Rust call named `score` with sequence `1` has kind `"custom/score"` and node ID `"custom/score#1"`. If privacy rules refuse the custom name, the kind is `"custom"` and the node ID is `"privacy-refusal:<call-id>"`.

### `node_finished`

```json
{
  "type": "node_finished",
  "run_id": "run_...",
  "node_id": "review#1",
  "node_kind": "agent",
  "ok": true,
  "failure": null
}
```

| Field       | Type        | Description                                                                          |
| ----------- | ----------- | ------------------------------------------------------------------------------------ |
| `node_kind` | string      | The same built-in or custom kind as the matching `node_started` event.                |
| `ok`        | boolean     | `false` for any failure, including a command that exits non-zero. A merge with a `conflict` or `verify_failed` branch is still `ok: true`. |
| `failure`   | NodeFailure | Populated only when `ok: false`, and `null` otherwise. See [NodeFailure](#nodefailure).  |

Every `node_started` gets a `node_finished`. An active custom Rust call that reaches the run deadline finishes with `timed_out`. Other calls aborted at run end finish with `cancelled`.

### `node_timed_out`

Emitted when a call reaches its timeout. Custom Rust calls report the applied limit, which is the earlier of their declared timeout and the remaining run time when they started.

```json
{
  "type": "node_timed_out",
  "run_id": "run_...",
  "node_id": "slow#1",
  "limit_secs": 30,
  "elapsed_ms": 30042
}
```

Paired with a subsequent `node_finished { ok: false, failure: { kind: "timed_out", limit_secs } }`. For a command the failure also carries `stderr_tail`, the redacted tail of what it wrote to stderr before it was killed (`""` when nothing).

### `node_output_truncated`

Emitted when a command call's `stdout` or `stderr` exceeded `--max-node-output-bytes` (default 8 MiB). The captured prefix is what `CmdResult.stdout` / `stderr` hold. The child keeps running so it does not block on a full pipe buffer, and the overflow is drained to `/dev/null`. One envelope per truncated stream.

```json
{
  "type": "node_output_truncated",
  "run_id": "run_...",
  "node_id": "build#1",
  "node_kind": "cmd",
  "stream": "stdout",
  "total_bytes": 12582912,
  "cap_bytes": 8388608
}
```

| Field            | Type    | Description                                                                                |
| ---------------- | ------- | ------------------------------------------------------------------------------------------ |
| `node_id`        | string  | The command call whose stream overflowed.                                                  |
| `node_kind`      | string  | Always `"cmd"`. |
| `stream`         | string  | `"stdout"` or `"stderr"`.                                                                  |
| `total_bytes`    | integer | Total bytes the child wrote on the stream before exiting. Always `>= cap_bytes`.           |
| `cap_bytes`      | integer | The cap that fired. Echoes the run's `--max-node-output-bytes`.               |

Added in `schema_version: 3`. The `total_bytes` field was named `captured_bytes` before `schema_version: 4`.

## Agent-loop events

### `agent_iteration_started`

Emitted at the start of each agent loop turn, before the LLM transport is called.

```json
{
  "type": "agent_iteration_started",
  "run_id": "run_...",
  "node_id": "review#1",
  "node_kind": "agent",
  "iteration": 0
}
```

`iteration` is 0-based, so a single-shot agent emits exactly `iteration: 0`.

### `llm_request_started`

Emitted immediately before the transport is called. Carries provider and model identifiers, plus head-truncated, redacted excerpts of the rendered prompt.

```json
{
  "type": "llm_request_started",
  "run_id": "run_...",
  "node_id": "review#1",
  "provider": "openrouter",
  "model": "anthropic/claude-sonnet-4.5",
  "prompt_excerpt": "Review the diff for...",
  "system_excerpt": "You are a senior reviewer...",
  "effort": { "requested": "XHIGH", "resolved": "high" }
}
```

`system_excerpt` is `null` (not `""`) when the agent declared no system prompt.

`effort` is present only when the agent sets [`effort`](pipeline-js.md#effort). `requested` is the configured level. `resolved` is the level the transport selected for this model (`none`, `minimal`, `low`, `medium`, `high`, `xhigh` or `max`), which differs from `requested` when the model lacks that level. It is orno's level name, not necessarily a provider keyword: Ollama receives it as a level or an on/off switch, and Anthropic budget-thinking models as a token budget. `resolved: null` means the endpoint default: orno knows no effort settings for the model, or an Anthropic budget-thinking model's completion cap is too small for thinking.

Excerpts are bounded by the engine's excerpt cap and pass through the per-run redactor, so secret values never reach the wire.

### `llm_response_received`

Emitted immediately after a successful transport call.

```json
{
  "type": "llm_response_received",
  "run_id": "run_...",
  "node_id": "review#1",
  "finish_reason": "stop",
  "usage": { "input_tokens": 412, "output_tokens": 178, "total_tokens": 590 },
  "cost_usd": 0.0039,
  "content_excerpt": "The diff looks correct..."
}
```

`finish_reason` is the provider-normalized value (`stop`, `length`, `tool_calls`, etc.) or `null` when the provider did not return one. `usage` is `null` when the provider did not return token counts. When the provider reports them, `usage` also carries `cache_read_tokens`, `cache_write_tokens` and `cache_write_1h_tokens` (the part of the writes made with the one-hour TTL), each a part of `input_tokens`. Under `pii` the three cache fields are omitted, since they reveal whether prompts share a prefix.

Each count is a `u32`: genai reports per-response usage as `i32`, and orno clamps negative values to 0 when it converts a response (`convert_usage` in `crates/orno-core/src/llm/genai/convert/usage.rs`). Run totals accumulate as `u64` with saturating adds (`crates/orno-core/src/control/budget.rs`), so a large count cannot wrap and re-enable a spent budget.

`cost_usd` is the call's cost from the agent's [`price`](pipeline-js.md#agents). Cache reads are priced at `cache_read_usd_per_mtok`, five-minute cache writes at `cache_write_usd_per_mtok` and one-hour writes at `cache_write_1h_usd_per_mtok`; each falls back to the input price when unset. Writes reported without a TTL split are priced at the agent's `prompt_cache` TTL, five minutes by default. The key is absent when the agent has no price or `usage` is `null`.

Before version 10 the counts were named `prompt_tokens` and `completion_tokens`. Recordings made with those names still replay, and replayed events are written with the new names.

With [`cache_telemetry`](middleware.md#controls) enabled, a supported response can add `reported_usage` to the envelope. Its fields are `input_tokens`, `output_tokens`, `cache_read_tokens`, and `cache_write_tokens`. An explicit zero is a provider observation. A null is unavailable. The observation is separate from `usage` and `cost_usd`.

### `llm_request_failed`

Emitted when the transport returned `Err`. Always paired with the preceding `llm_request_started`.

```json
{
  "type": "llm_request_failed",
  "run_id": "run_...",
  "node_id": "review#1",
  "provider": "openrouter",
  "model": "anthropic/claude-sonnet-4.5",
  "failure": { "kind": "rate_limited" }
}
```

`failure` is internally tagged on `kind`. See [LlmFailure](#llmfailure).

### `tool_call_recorded`

Emitted after each successful or denied tool call within an agent iteration.

```json
{
  "type": "tool_call_recorded",
  "run_id": "run_...",
  "node_id": "review#1",
  "tool_name": "Read",
  "call_id": "toolu_01ABC...",
  "input_excerpt": "{\"path\":\"src/main.rs\"}",
  "output_excerpt": "fn main() {..."
}
```

On a non-terminal denial, `output_excerpt` is the text the model got: ``denied: tool `<tool_name>` blocked by <reason>``, with `tool_name` and `reason` as in the paired [`tool_denied`](#tool_denied) event, and `reason_code` carries that event's [code](#tool_denied). `reason_code` is absent when the tool ran, and on a refused subagent call past `max_subagent_depth`, which has no code. Excerpts are redacted and head-truncated.

### `tool_denied`

Emitted exactly once for every refused tool call: by the policy gate (effect flags, domain rules), by a handler's own check (path jail, sandbox, `WebFetch` URL check), or because the tool isn't in `allowed_tools`.

```json
{
  "type": "tool_denied",
  "run_id": "run_...",
  "node_id": "review#1",
  "tool_name": "Bash",
  "reason": "allow_mutations=false",
  "reason_code": "effect_disallowed",
  "terminal": false
}
```

| Field         | Type    | Description                                                                                                 |
| ------------- | ------- | ----------------------------------------------------------------------------------------------------------- |
| `node_id`     | string  | The agent call that made the tool call.                                                                     |
| `tool_name`   | string  | The declared name (`subagent.child`, not the wire form `subagent_child`; `cmd.<name>` for a command tool). For an unlisted tool, the name the model sent. |
| `reason`      | string  | Human detail. Redacted; not a stable API.                                                                   |
| `reason_code` | string  | The stable cause, one of the codes below.                                                                    |
| `terminal`    | boolean | `true` when the refusal ended the agent loop with a [`tool_denied` failure](#nodefailure).                  |

`reason_code` values, with example `reason` strings (`<scheme>`, `<host>`, `<ip>` and `<path>` are filled in from the request):

| `reason_code` | Terminal | Cause | Example `reason` |
| --- | --- | --- | --- |
| `not_listed` | yes | The model called a tool missing from `allowed_tools` | `tool is not listed in allowed_tools` |
| `effect_disallowed` | no | The tool's effect needs a flag that is off | `allow_mutations=false`, `allow_network=false`, `allow_context_writes=false` |
| `scheme_not_permitted` | no, yes from `WebFetch` | URL scheme other than http/https | `` scheme `<scheme>` not permitted; only http and https are allowed `` |
| `blocked_address` | no, yes from `WebFetch` | Literal IP, or a host resolving to one, that is not public; `WebFetch` also reports connect-time DNS refusals (redirect hops, rebinding) this way | `` IP `<ip>` is not a routable public address ``, `` host `<host>` resolved to blocked IP `<ip>` `` |
| `domain_blocked` | no, yes from `WebFetch` | Host matches `blocked_domains` | `` blocked_domains contains `<host>` `` |
| `domain_not_allowed` | no, yes from `WebFetch` | Host missing from a non-empty `allowed_domains` | `` allowed_domains does not contain `<host>` `` |
| `dns_failed` | no | DNS lookup failed for a host that is not allowlisted | `` DNS resolution failed for host `<host>`: <error> `` |
| `outside_roots` | yes | A path escapes `roots`, or contains `..` | `` path `<path>` is outside the allowed root `<root>` `` |
| `read_only_root` | yes | `Write` or `Edit` targets a path whose most specific root is `ro`, an `ro` root cannot be located, or `Bash` has no `sandbox` while the agent has an `ro` root. A `cmd.<name>` tool is denied the same way: no `sandbox` next to an `ro` root, or an `rw` path that equals, contains or lies inside one | `` path `<path>` is inside the read-only root `<root>`; writes need an `rw` root ``, `` the read-only root `<root>` cannot be located, so no write can be checked against it ``, `` Bash needs a `sandbox` to keep the read-only root `<root>` read-only `` |
| `invalid_path` | yes | Empty path, no file name, not a regular file, or a root with a `..` component | `` path `<path>` is not a regular file ``, `` root `<root>` contains `..`; roots must name their directory directly `` |
| `symlink` | yes | A file handler refused to follow a symlink | `` refusing to follow a symlink at `<path>` `` |
| `no_roots` | yes | The tool needs `roots` and the agent has none | `` Bash `cwd` requires a non-empty `roots` list; … `` |
| `sandbox_unavailable` | yes | Sandboxed `Bash` couldn't start | `sandboxed Bash cannot start: …` |
| `subagent_root_escape` | yes | Checked against the parent's roots and those of every rooted ancestor: a subagent root isn't inside them, an `rw` child root sits in no `rw` root or overlaps an `ro` root, a child that lists `Bash` beside an `ro` root has no `roots`, no `sandbox` or sets `unconfined_shell`, a child `sandbox` `rw` path resolves outside the child's `rw` roots or onto an `ro` root, or a path cannot be resolved | `` subagent `<name>` root `<path>` is not inside any parent root that allows its mode, or overlaps a parent `ro` root ``, `` subagent `<name>` lists `Bash` but declares no `roots`, so its shell could write into the parent's read-only root `<root>` `` |

`effect_disallowed` is the one code whose `reason` is stable: it is exactly the flag, as in the table. For `WebFetch`, the policy gate checks the URL first (non-terminal); the handler checks redirect targets and ends the loop. Network reasons pass through the redactor and PII middleware first, and become `network policy` when redaction leaves nothing. A tool name that the PII middleware matches is refused as `privacy_blocked` with no `tool_denied` event.

A non-terminal denial is fed back to the model and paired with a `tool_call_recorded` whose `output_excerpt` wraps `reason` as ``denied: tool `<tool_name>` blocked by <reason>``. Match on `reason_code`, not on either string. A terminal one is followed by `node_finished` with the `tool_denied` failure.

### `history_compacted`

Emitted when an agent's conversation history went over `max_message_history_bytes` and the loop removed its oldest turns.

```json
{
  "type": "history_compacted",
  "run_id": "run_...",
  "node_id": "review#1",
  "strategy": "summarize",
  "evicted_messages": 6,
  "bytes_before": 152340,
  "bytes_after": 81210,
  "cap_bytes": 150000
}
```

| Field              | Type    | Meaning                                                                                       |
| ------------------ | ------- | --------------------------------------------------------------------------------------------- |
| `strategy`         | string  | The agent's `on_history_overflow`: `"truncate"` or `"summarize"`.                             |
| `evicted_messages` | integer | Messages removed from the history. With `"summarize"` they were folded into one summary message. |
| `bytes_before`     | integer | Estimated history size before compaction.                                                     |
| `bytes_after`      | integer | Estimated history size after compaction, the summary included.                                |
| `cap_bytes`        | integer | The `max_message_history_bytes` that fired.                                                   |

Sizes are the loop's byte estimate of message content, not provider tokens. With `"summarize"`, the summary call's own `llm_request_started` and `llm_response_received` come just before this envelope, and its usage counts against `max_total_tokens`. A failed summary call emits `llm_request_failed` and fails the node with no `history_compacted`.

## Subagent events

### `subagent_started`

Emitted before entering a child agent loop.

```json
{
  "type": "subagent_started",
  "run_id": "run_...",
  "parent_node_id": "review#1",
  "child_agent": "security_lens",
  "depth": 1
}
```

`depth` is the child's depth (parent's depth + 1).

### `subagent_completed`

Emitted when a subagent dispatch returns successfully.

```json
{
  "type": "subagent_completed",
  "run_id": "run_...",
  "parent_node_id": "review#1",
  "child_agent": "security_lens",
  "depth": 1,
  "iterations": 4,
  "total_tokens": 1842
}
```

### `subagent_failed`

Emitted when a subagent dispatch returns `AgentError`. The `error` field is the rendered `Display` chain of the underlying error.

```json
{
  "type": "subagent_failed",
  "run_id": "run_...",
  "parent_node_id": "review#1",
  "child_agent": "security_lens",
  "depth": 1,
  "error": "agent exceeded budget: Tokens"
}
```

The parent loop still feeds the failure back to its LLM as a denial-style `ToolResult` string. This event records the structured observability trail.

### `subagent_depth_exceeded`

Emitted when an agent whose `max_subagent_depth` is 0 attempts a subagent dispatch. `max_subagent_depth` counts the remaining levels of delegation: a call is allowed while it is at least 1, and each child must declare at most its parent's value minus 1. The child is **never entered**.

```json
{
  "type": "subagent_depth_exceeded",
  "run_id": "run_...",
  "parent_node_id": "review#1",
  "attempted_child_agent": "deep_lens",
  "depth_attempted": 2,
  "max_depth": 0
}
```

Non-terminal. The parent's loop continues with a denial.

## MCP events

### `mcp_server_starting`

Emitted before spawning an MCP server (stdio) or opening its connection (http).

```json
{
  "type": "mcp_server_starting",
  "run_id": "run_...",
  "server": "github",
  "transport": "stdio"
}
```

`transport` is `"stdio"` or `"http"`.

### `mcp_server_handshaked`

Emitted after `initialize` + `tools/list` complete.

```json
{
  "type": "mcp_server_handshaked",
  "run_id": "run_...",
  "server": "github",
  "tool_count": 14
}
```

`tool_count` is the number of tools the server advertised. Wildcard `mcp.<server>.*` entries in agent `allowed_tools` resolve against this list at handshake.

### `mcp_tool_call_sent`

Emitted immediately before a `tools/call` is issued.

```json
{
  "type": "mcp_tool_call_sent",
  "run_id": "run_...",
  "node_id": "triage",
  "server": "github",
  "tool": "search_issues",
  "call_id": "toolu_01XYZ...",
  "input_excerpt": "{\"q\":\"is:open label:bug\"}"
}
```

### `mcp_tool_call_completed`

Emitted immediately after a `tools/call` returns.

```json
{
  "type": "mcp_tool_call_completed",
  "run_id": "run_...",
  "node_id": "triage",
  "server": "github",
  "tool": "search_issues",
  "call_id": "toolu_01XYZ...",
  "ok": true,
  "output_excerpt": "[{\"number\":482,...}]"
}
```

`ok: false` discriminates server-reported tool errors from successful calls, and `output_excerpt` carries the error message in that case.

### `mcp_server_shutting_down`

Emitted before initiating clean shutdown at run end.

```json
{ "type": "mcp_server_shutting_down", "run_id": "run_...", "server": "github" }
```

### `mcp_server_exited`

Emitted after a clean shutdown completes.

```json
{ "type": "mcp_server_exited", "run_id": "run_...", "server": "github" }
```

### `mcp_server_crashed`

Emitted when a server exited mid-run unexpectedly. The owning agent terminates with a tool-call failure.

```json
{
  "type": "mcp_server_crashed",
  "run_id": "run_...",
  "server": "github",
  "reason": "process exited with code 137"
}
```

## Git events

Both are emitted by a call that needs a [`git` block](pipeline-js.md#git), between its `node_started` and `node_finished`.

### `worktree_created`

Emitted by `ctx.worktree.create` once git has made the worktree.

```json
{
  "type": "worktree_created",
  "run_id": "run_...",
  "node_id": "worktree#1",
  "name": "parser",
  "path": "/repo/.git/orno-worktrees/run_.../parser",
  "branch": "orno/run_.../parser",
  "base": "HEAD",
  "base_sha": "971c06f2c5c57dce7f6c7efeeca673fac4f052a3"
}
```

| Field      | Type   | Description                                                                 |
| ---------- | ------ | --------------------------------------------------------------------------- |
| `name`     | string | The name the script passed.                                                 |
| `path`     | string | Absolute path of the worktree.                                              |
| `branch`   | string | `orno/<run id>/<name>`.                                                     |
| `base`     | string | The revision the script passed, `HEAD` by default.                          |
| `base_sha` | string | The commit `base` resolved to, so a later move of `base` changes nothing.  |

A create that fails emits no `worktree_created`: its `node_finished` carries the failure.

### `merge_step`

Emitted by `ctx.merge` once per queued branch, as that branch settles.

```json
{
  "type": "merge_step",
  "run_id": "run_...",
  "node_id": "merge#1",
  "into": "orno/integrate",
  "branch": "parser",
  "status": "verify_failed",
  "stderr_tail": "test result: FAILED. 41 passed; 1 failed"
}
```

| Field         | Type            | Description                                                                                      |
| ------------- | --------------- | ------------------------------------------------------------------------------------------------ |
| `into`        | string          | The branch being advanced.                                                                       |
| `branch`      | string          | The worktree's name, not its git branch.                                                         |
| `status`      | string          | `merged`, `conflict` or `verify_failed`. See [Merge queue](pipeline-js.md#result).               |
| `sha`         | string, optional | The head of `into` after a `merged` branch.                                                     |
| `stderr_tail` | string, optional | Git's output for a `conflict`, the verify command's stderr for `verify_failed`. Redacted and bounded, and `""` when the command wrote nothing. |

A branch that was never reached because the call failed first has no `merge_step`. The verify command has no events of its own: this one is its record.

## NodeFailure

Carried on `node_finished.failure` exactly when `ok: false`, and copied onto the script's [`OrnoError`](pipeline-js.md#ornoerror). Internally tagged on `kind`, `#[non_exhaustive]`.

| `kind`                     | Fields                                                     | Cause                                                                                                                                      |
| -------------------------- | ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `no_executor_registered`   | `node_kind`                                                | No executor is registered for the call's kind. An embedder misconfiguration.                                                                |
| `executor_error`           | `error`                                                    | The executor returned `Err`: spawn failure, LLM transport error, MCP failure, invalid policy, an `allowed_tools` entry with no handler, a refused `ctx.worktree.create` or `ctx.merge`, any agent error without a typed kind. Redacted, bounded. |
| `node_payload_failure`     | `exit_code?`, `signal?`, `stderr_tail?`                    | A command exited non-zero or was killed. A normal exit sets `exit_code` and `signal` is null. A Unix signal sets `signal` and leaves `exit_code` null. |
| `iteration_limit_exceeded` | `max_iterations`                                           | The agent used every iteration without a `stop` finish.                                                                                     |
| `budget_exceeded`          | `budget_kind`                                              | A limit broke. From an agent: `tokens`, `tool_calls`, `cost`. Run-level kinds also appear here when a call crosses the run cap.            |
| `tool_denied`              | `tool_name`, `reason`, `reason_code`                       | A terminal refusal ended the loop: a tool missing from `allowed_tools` (`not_listed`), a path outside `roots`, a write into an `ro` root (`read_only_root`), a symlink, missing roots, a sandbox that couldn't start, a `WebFetch` redirect target. `tool_name` is the declared name. Preceded by a `tool_denied` event with `terminal: true`. See the [codes](#tool_denied). |
| `output_schema_violation`  | `errors`                                                   | The agent never delivered a `Respond` call matching `output_schema` within the correction budget. Last attempt's violations.               |
| `timed_out`                | `limit_secs`, `stderr_tail?` (commands)                    | The call's `timeout_secs` elapsed. Preceded by a `node_timed_out` event.                                                                    |
| `privacy_blocked`          |                                                            | Local privacy policy refused the payload or an effectful transformation.                                                                    |
| `context_overflow`         | `reason`                                                   | Protected model input could not fit its configured window.                                                                                   |
| `cancelled`                | `reason`                                                   | The call was in flight when the run ended (budget breach, uncaught throw, `run()` returning, interrupt) and was aborted.                    |

In the SDKs, a callback's pending call raises `asyncio.CancelledError` in [Python](../../python/README.md) and rejects with an `AbortError` in [Node.js](../../npm/orno/README.md) when the run ends.

The field is `node_kind` on `no_executor_registered` and `budget_kind` on `budget_exceeded` because `kind` is the serde tag.

`budget_kind` values: `tokens`, `tool_calls`, `cost`, `agent_calls`, `cmd_calls`, `wall_clock`, `worktrees`.

## LlmFailure

Carried on `llm_request_failed.failure`. Internally tagged on `kind`, `#[non_exhaustive]`. Mirrors [`LlmError`](errors.md#llmerror).

| `kind`            | Fields                            | Cause                                                                                  |
| ----------------- | --------------------------------- | -------------------------------------------------------------------------------------- |
| `auth_failed`     | none                              | HTTP 401/403. The provider is on the parent envelope.                                  |
| `rate_limited`    | none                              | HTTP 429 that survived the transport's retries. A 429 whose body reports a spend limit is `api_error` instead. |
| `model_not_found` | none                              | HTTP 404 whose body mentions the model.                                                |
| `api_error`       | `status`, `body_excerpt`          | Any other HTTP failure. `body_excerpt` is head-truncated.                              |
| `transport`       | `error`                           | Network, timeout or other client problem.                                              |
| `config_error`    | `message`                         | Misconfiguration caught before any request: unknown provider, missing API key.         |
| `parse_error`     | `message`                         | The provider returned a payload the adapter could not parse.                           |
| `other`           | `message`                         | Catch-all that keeps the rendered error chain.                                         |

## Excerpt and redaction rules

Every excerpt field is processed in this order before emission:

1. **Redaction.** Secret values (declared secrets, the provider API keys of the agents in use, literal agent header values) are replaced with `***`, along with their base64, hex, percent-encoded and JSON-escaped forms.
2. **Truncation.** Bodies are bounded at `--stderr-tail-bytes` (default 2 KB, 64 KB with `--verbose`). A truncated value carries one `…` marker on a UTF-8 boundary, and the marker counts against the cap.

The cap applies to prompt and system excerpts on `llm_request_started`, content on `llm_response_received`, excerpts on `tool_call_recorded` and `mcp_tool_call_sent` / `completed`, `body_excerpt` on `api_error`, and stderr tails.

Stderr tails keep the **end** of the text (the cause sits there). HTTP bodies and prompt or response excerpts keep the **start**.

## See also

- [CLI › `orno run`](cli.md#orno-run): capturing the stream, and [`--record`](pipeline-js.md#recording-replay-and-resume) for replayable runs.
- [Errors](errors.md): the typed enums that `NodeFailure` and `LlmFailure` mirror.
- [Exit codes](exit-codes.md): how `run_finished.ok` maps to the process exit.
- [Tools](tools.md): what fires `tool_call_recorded`, `tool_denied` and the MCP events.
