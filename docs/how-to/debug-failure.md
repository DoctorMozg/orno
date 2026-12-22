# How to debug a failed run

A run failed and you need to know why. Read the exit code, find the failed call in the event stream, match its failure kind, then replay or resume the recording instead of paying for the model again.

## Step 1: Capture both streams and a recording

Keep stdout and stderr apart, and record the run:

```bash
orno run pipeline.js --secrets-file .env.secrets \
  --record run.ndjson > events.ndjson 2> trace.log
echo $?
```

- `events.ndjson` is the [event stream](../reference/events.md): one JSON envelope per line.
- `trace.log` is `tracing` JSON, plus the script's `console.*` output and a final `error: ...` line on failure.
- `run.ndjson` is the recording. `--record` fails if the file exists, so use a fresh name per attempt. See [Record and replay](../tutorials/record-replay.md).

A run that already finished without capture can be re-run, but a model may fail differently the second time. A recording is the only exact copy.

## Step 2: Read the exit code and the last line

| Exit | Meaning                                                                                                   |
| ---- | --------------------------------------------------------------------------------------------------------- |
| `0`  | `run()` returned within budget. Calls it caught can still have failed: check `failed_nodes`.              |
| `1`  | `run()` threw, a run budget broke, or the run never started (load, `plan()`, validation, secrets, sandbox, MCP handshake). |
| `130`, `143` | SIGINT, SIGTERM.                                                                                  |

If stdout is empty, the run never started. Skip to [step 7](#step-7-failures-before-the-run-starts). Otherwise find the `run_finished` line. Managed runs drain MCP servers before emitting it. A replay of a legacy recording can emit shutdown events afterward.

```bash
jq -c 'select(.event.type == "run_finished")' events.ndjson
```

```json
{
  "event": {
    "type": "run_finished",
    "run_id": "run_01M90G18NA2GZ1GN6YBZH5WK8G",
    "ok": false,
    "failed_nodes": ["tests#1"],
    "error": {
      "kind": "exception",
      "message": "tests failed (exit 3)",
      "stack_tail": "    at run (pipeline.js:12:52)"
    }
  }
}
```

`error` is the run-level cause. Its `kind` is one of:

- **`exception`**: `run()` threw, or a rejection (often an `OrnoError`) went uncaught. `stack_tail` points at the line in your script.
- **`budget_exceeded`**: a run limit broke. `budget_kind` says which. See [tighten the budget](tighten-budget.md).
- **`invalid_output`**: `run()` returned something that is not JSON.
- **`memory_limit`**: the script passed the 64 MiB heap.
- **`internal`**: a host failure, such as a missing `run` export.
- **`replay_miss`**: only from `orno replay`.

`error` is absent after an interrupt, and when an MCP server failed its handshake. Check `mcp_server_*` events in that case.

## Step 3: Find the failed call

Every call is a node named `<name>#<n>`: `triage#1` is the first call of `triage`, in the order the script made them. `failed_nodes` lists them in the order they finished. The same ids appear on every run of the same script, so you can compare runs.

```bash
jq -c 'select(.event.type == "node_finished" and .event.ok == false) | .event' events.ndjson
```

```json
{
  "type": "node_finished",
  "run_id": "run_01M90G18NA2GZ1GN6YBZH5WK8G",
  "node_id": "tests#1",
  "node_kind": "cmd",
  "ok": false,
  "failure": {
    "kind": "node_payload_failure",
    "exit_code": 3,
    "signal": null,
    "stderr_tail": "FAIL: 2 tests\n"
  }
}
```

Two traps:

- A command that exits non-zero resolves in the script with `ok: false`. The call is recorded as failed even if the script handles it, so `failed_nodes` can be non-empty on a run with `ok: true`.
- When calls run under `Promise.all`, events interleave. Filter on `node_id` to follow one call.

```bash
jq -c 'select(.event.node_id == "review#2") | .event' events.ndjson
```

## Step 4: Match the failure kind

`failure.kind` is the same value as `e.kind` on the `OrnoError` the script catches.

| `kind`                     | What it means                                                         | First thing to check                                                                  |
| -------------------------- | --------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `executor_error`           | The call failed before it produced an answer: spawn error, LLM transport or auth error, MCP failure, invalid policy, a terminal tool error. | The `error` text. For an LLM error, look for `llm_request_failed` below. |
| `node_payload_failure`     | A command exited non-zero or was killed.                              | `exit_code`, `signal`, `stderr_tail`.                                                 |
| `iteration_limit_exceeded` | The agent used every iteration without finishing.                     | [Agent never converges](#agent-never-converges).                                      |
| `budget_exceeded`          | A token, tool-call or cost limit broke.                               | `budget_kind`. See [tighten the budget](tighten-budget.md).                           |
| `tool_denied`              | A tool hit a terminal denial, such as a path outside `roots` or a tool missing from `allowed_tools`. | `tool_name`, `reason_code` and `reason`.                               |
| `output_schema_violation`  | The agent never produced an answer matching `output_schema`.          | `errors` lists the last attempt's violations. Loosen the schema or sharpen the prompt. |
| `timed_out`                | The call's `timeout_secs` elapsed.                                    | `limit_secs`. For a command, `stderr_tail` shows its last words.                      |
| `cancelled`                | The call was in flight when the run ended, or the host cancelled it individually. | Check `failure.reason` first. `cancelled by the embedder` indicates per-call cancellation. For teardown, check `run_finished.ok`, `run_finished.error` and the process exit code in [step 2](#step-2-read-the-exit-code-and-the-last-line). Check any other failed nodes if present. |

Effect and domain denials are not call failures. The model gets a `denied: ...` result and the loop goes on. Find them with `tool_denied` events.

For LLM transport failures, each failed request gets an `llm_request_failed` event:

```bash
jq -c 'select(.event.type == "llm_request_failed") | .event' events.ndjson
```

Its `failure.kind` is `auth_failed`, `rate_limited`, `model_not_found`, `api_error` (with `status` and `body_excerpt`), `transport`, `config_error`, `parse_error` or `other`. A missing API key is a `config_error` that names the variable to set. See [events](../reference/events.md#llmfailure).

## Step 5: Read what the agent did

Per-turn events show the loop:

```bash
jq -c 'select(.event.type | IN("agent_iteration_started", "llm_response_received")) | .event' events.ndjson
jq -c 'select(.event.type == "tool_call_recorded") | .event' events.ndjson
```

`tool_call_recorded` carries `input_excerpt` and `output_excerpt`. A recoverable tool failure shows up as an output starting `error:`, and a policy denial as `denied:` with a matching `tool_denied` event. Excerpts are redacted and cut at `--stderr-tail-bytes` (2 KB by default), and `-v` raises that to 64 KB.

To see your own script's state, log from `run()`. `console.log`, `info`, `warn`, `error` and `debug` go to the stderr stream with a `js.level` field, never to stdout:

```js
console.log("triage result", JSON.stringify(triage.state));
```

```bash
jq -cR 'fromjson? | select(.fields.message | tostring | contains("triage result"))' trace.log
```

## Step 6: Replay or resume from the recording

Replay answers every call from the file. It costs nothing and touches no model, process or MCP server:

```bash
orno replay run.ndjson > replay-events.ndjson
```

The event stream and output equal the recording's apart from timestamps. Use it to re-read events with different `jq` filters, or to check a change in how your script handles a result. It cannot show a different model answer, and the script must be the recorded one (it is checked by hash, and `--script` points at it if it moved).

To fix a bug in the script and keep the paid calls that were fine, resume:

```bash
orno run pipeline.js --resume run.ndjson --record run2.ndjson
```

Calls whose id and request hash match are answered from the file. The first call that differs, or is new, runs live, and so does every call after it, because it may depend on what the live call changed. So editing a prompt in the third call reruns the third call and everything following, while the first two stay free. A recorded call that failed is replayed as failed. To retry it, change something in its request, such as the prompt or the model.

Resume keeps the recorded run id and clock, and the replayed calls still count against the run budget.

## Step 7: Failures before the run starts

With nothing on stdout, the message is the last line on stderr. Run `validate`, which needs no secrets and no `bwrap`, and reports every problem at once:

```bash
orno validate pipeline.js -e TICKET=1
```

```
error: validating the spec from `pipeline.js`: pipeline validation failed: 4 errors:
  - budget.max_agent_calls must be greater than zero
  - agent `a` allowed_tools: `Reed` is not a known builtin, subagent reference, or mcp tool
  - agent `a` allowed_tools: `Bash` requires mutations but allow_mutations is false
  - agent `a` allowed_tools: `Bash` requires network but allow_network is false
```

Common causes:

- **Unknown key**: a typo such as `blocked_domain`. Every object in the spec rejects unknown keys, and the error carries the field path (`agents.a.policy`).
- **`pipeline file does not export `plan``**, or a file that is not `.js` or `.mjs` (a YAML pipeline is refused).
- **A rejected import**: only `"orno"` and relative `.js`/`.mjs` files inside the pipeline's directory load.
- **A declared `env` name with no value**: pass `-e NAME=value` or an `--env-file`.
- **A tool without its effect**: `Write` and `Edit` need `allow_mutations`, `WebFetch` needs `allow_network`, `Bash` needs both, `SetState` needs `allow_context_writes`. An `mcp.*` tool needs the gates its server's `effect` names (both by default) and a `cmd.*` tool the gates its declared `effect` names.
- **`Bash` next to `roots` or `allowed_domains`**: drop one, add a `sandbox`, or set `unconfined_shell: true`.
- **A subagent more permissive than its parent**.

`validate` cannot see problems that only exist at run time: an unknown `provider`, file tools with empty `roots` (the call fails with `executor_error`), a missing `run` export, a missing secret value, `bwrap` not installed, an existing `--record` file, an MCP server that will not start. Those print `error: ...` on `orno run`.

## Step 8: Dig into the trace log

When the event stream isn't enough, read warnings and errors from stderr:

```bash
jq -cR 'fromjson? | select(.level == "ERROR" or .level == "WARN")' trace.log
```

The `fromjson?` skips the plain-text `error: ...` line at the end. The trace schema is not versioned. Use it for detail the typed failures don't carry, such as the `tools/list` result at an MCP handshake under `-v`.

## Common failure patterns

### It worked yesterday

- **`rate_limited`**: the call already retried and spent its attempts (see [LLM retries](../reference/errors.md#llm-retries)). Wait, or use another key. A 429 that reports a spend limit shows as `api_error` with status 429, not `rate_limited`.
- **`auth_failed`** on a key that used to work: usually out of credits or revoked.
- **`model_not_found`**: the provider retired the model.
- **A command or `WebFetch` failing**: the outside world changed. Resume reruns it live.
- **An MCP tool vanished**: the server changed its surface. `allowed_tools` entries naming it no longer match.

### Agent never converges

`iteration_limit_exceeded` means the model never reached a final answer. Read `tool_call_recorded` for the same call repeated with the same arguments, a tool the model keeps asking for that isn't in `allowed_tools`, or a prompt that asks for something no tool can do. Fix the prompt or tool surface before raising `max_iterations`.

### A catch block hides the real error

`try { ... } catch { ... }` in `run()` swallows a failure, but the call is still in `failed_nodes`. When a run misbehaves quietly, compare `failed_nodes` against what your script reported. Rethrow what you don't handle:

```js
try {
  review = await ctx.agent.reviewer(prompt, { input });
} catch (e) {
  if (e.kind !== "iteration_limit_exceeded") throw e;
  review = null;
}
```

## See also

- [Events](../reference/events.md): every event and failure payload.
- [Pipeline JS › OrnoError](../reference/pipeline-js.md#ornoerror) and [recording](../reference/pipeline-js.md#recording-replay-and-resume).
- [Errors](../reference/errors.md), [exit codes](../reference/exit-codes.md).
- [Tutorials › Record and replay](../tutorials/record-replay.md).
