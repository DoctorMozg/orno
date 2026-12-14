# How to upgrade from 2.3 to 3.0

Move CI pipelines, SDK code and Rust embeds from orno 2.3.0 to 3.0.0. The [changelog](../../CHANGELOG.md) lists every change.

## Pin the new version

A 2.x action ref with no `version` input, and the shell installer with no `ORNO_VERSION`, install the release GitHub marks Latest. 3.x releases are not marked Latest, so both stay on 2.x.

```yaml
# before
- uses: DoctorMozg/orno@v2
# after: with no `version` input, the action installs the release its ref carries
- uses: DoctorMozg/orno@v3.0.0
  with:
    pipeline: pipeline.js
```

If the step sets `version: v2.x.y`, change or remove it. For the shell installer:

```bash
curl --proto '=https' --tlsv1.2 -fsSL https://raw.githubusercontent.com/DoctorMozg/orno/v3.0.0/install.sh | ORNO_VERSION=v3.0.0 bash
```

Elsewhere, pin `cargo install orno --version 3.0.0`, `pip install orno==3.0.0` or `npm install @doctormozg/orno@3.0.0`. If an SDK runs an `orno` from `PATH` or `ORNO_BINARY`, upgrade that binary too.

## Update pipelines

### Replace `on_parse_error`

2.x required it in every agent policy. 3.0 rejects it with `pipeline plan validation failed`.

```js
policy: { /* ... */ on_parse_error: "retry_once" } // before
policy: { /* ... */ max_parse_retries: 1 }         // after
```

For `"fail"`, delete the line: `max_parse_retries` defaults to 0. Check the result with `orno validate pipeline.js`.

### Restore the retry count, if you relied on it

An LLM request now gets 3 attempts in total, where 2.x made up to 4. To keep 4, set all three fields at plan level or on an agent ([retry](../reference/pipeline-js.md#retry)):

```js
retry: { max_attempts: 4, base_delay_ms: 500, max_delay_ms: 8000 },
```

### Check sandboxed `Bash` roots

A writable root that neither contains nor sits inside a `sandbox` path is now mounted writable for `Bash`. 2.x did not mount it.

```js
// before: /srv/shared was not mounted
roots: [".", "/srv/shared"],
sandbox: { ro: ["."], network: false },
// after: keeps /srv/shared read-only (3.0 mounts it)
roots: [".", { path: "/srv/shared", mode: "ro" }],
sandbox: { ro: ["."], network: false },
```

`roots[0]` cannot be `ro`. See [Root modes](../reference/tools.md#root-modes).

### Check other changes

- **`Grep` and `Glob`** no longer apply ignore files above the searched directory. If you relied on a parent `.gitignore`, copy its rules into a `.gitignore` or `.ignore` inside that directory.
- **MCP timeouts** no longer fail the agent call. The model gets a recoverable error and the loop continues, although the [tool call](../reference/tools.md#mcpservertool) may have partly run.
- **`AgentEffort`** is now `Effort`, in JSDoc and Python code. Regenerate editor types with `orno types > orno.d.ts`.

## Recordings

2.x recordings do not replay agent calls on 3.0, because agent request hashes changed. Replay them with the 2.x binary and the original pipeline file, or record again with 3.0. 2.x tools cannot read 3.0 recordings.

> **Warning:** do not `--resume` a 2.x recording with 3.0. The first agent call misses, and it and every later call run live: model spend, commands and merges included.

## Update event consumers

- In `usage`, `prompt_tokens` is now `input_tokens` and `completion_tokens` is now `output_tokens`.
- `run_started`, `run_finished`, `llm_request_started`, `llm_response_received` and `tool_call_recorded` carry `schema_version: 10`.
- `run_started.orno_version` and `run_finished.usage` are new required fields.
- `usage` can carry `cache_read_tokens`, `cache_write_tokens` and `cache_write_1h_tokens`. They are omitted under `pii`.

Update strict validators from [`schemas/events.schema.json`](../../schemas/events.schema.json). See the [event reference](../reference/events.md).

## Update SDK code

**Pass secret values.** 2.x read the named secrets from the worker's environment. 3.0 takes a name-to-value map and rejects a list.

```python
await orno.run(plan, callback, secrets=["GATEWAY_TOKEN"])  # before
await orno.run(plan, callback, secrets={"GATEWAY_TOKEN": os.environ["GATEWAY_TOKEN"]})  # after
```

```ts
await run(plan, callback, { secrets: ["GATEWAY_TOKEN"] }); // before
await run(plan, callback, { secrets: { GATEWAY_TOKEN: process.env.GATEWAY_TOKEN! } }); // after
```

**Event callback errors no longer abort the run.** They are logged as warnings. To abort as 2.x did, pass `on_event_error="raise"` (Python) or `onEventError: "raise"` (npm). An `async` event callback is now rejected with `TypeError`.

## Update Rust embeds

Use Rust 1.98.1 or newer and `orno-core = "3"`. If you set `default-features = false`, add back the features you use: `script`, `mcp`, `mcp-auth` (OAuth for http MCP servers) and `sandbox`. See [Pick cargo features](embed-orno-core.md#pick-cargo-features).

`Agent::run` returns `AgentRun { transcript, result }`:

```rust
let output = agent.run(run_id, node_id, req).await?;        // before
let output = agent.run(run_id, node_id, req).await.result?; // after
```

Struct literals and exhaustive field patterns need these changes:

| Type | Change |
| ---- | ------ |
| `AgentRequest` | Add `history`, `ancestor_roots`, `retry`, `deadline`, `cancel`, `stream`, `workspace`. Empty vectors, `RetryPolicy::default()` and `None` give a plain call. |
| `AgentNodeRequest` | Add `history`, `deadline`, `workspace`, `controls` (`CallControls::default()`). |
| `AgentPolicy` | `roots` holds `Root`: use `Root::rw(path)`. `on_parse_error` and `OnParseError` are gone. More fields are new, so consider [building it from JSON](embed-orno-core.md#write-the-policy-as-json). |
| `ToolInvocation.roots` | Now `&[Root]`: read `.path()` and `.mode()`. |
| `OrnoChatMessage` | `User` and `ToolResult` gain `images`. `Assistant` and `ToolCalls` gain `raw`. |
| `LlmRequest` | Add `retry`, `deadline`. |
| `LlmResponse` | Add `raw_blocks`, or finish the literal with `..Default::default()`. |
| `Usage` | `prompt_tokens` and `completion_tokens` are now `input_tokens` and `output_tokens`. `cache_write_1h_tokens` is new. |

`AgentError` gains `HookAborted` and `Cancelled`. Without the `sandbox` feature, `builtin_handlers` denies sandboxed `Bash` even when you pass a `Bwrap`.
