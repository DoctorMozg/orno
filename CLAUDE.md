# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## About orno

Orno v3.0.0 is a CI-native runner for strict agent loops. A pipeline's JavaScript module exports `plan(ctx)`, which declares capabilities and limits, and `run(ctx)`, which drives agent, command and optional Git calls. The TypeScript and Python SDKs can drive the same Rust runner from host code. The Rust workspace implements the agent loop, provider and tool dispatch, MCP sessions, the QuickJS runtime, and recording and replay.

Scripts can schedule concurrent agent calls. Inside an agent loop, tool calls run in declaration order, and an allowed subagent runs as a tool call in the parent loop.

## Common commands

```bash
# Build and check
cargo build --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check     # verify
cargo fmt --all             # fix

# Test
cargo test --workspace --all-targets                # everything
cargo test -p orno                              # single crate
cargo test -p orno --features test-transport --test integration cli::  # single test suite
cargo test -p orno --features test-transport run_emits_lifecycle_events   # single test by name

# Run locally
cargo run -p orno -- run examples/hello/pipeline.js
cargo run -p orno -- plan examples/hello/pipeline.js
cargo run -p orno -- validate examples/hello/pipeline.js
cargo run -p orno -- replay run.ndjson
cargo run -p orno -- draft "Summarize recent commits" --provider openrouter --model openai/gpt-5 --output draft.js
cargo run -p orno -- schema > schemas/pipeline.schema.json
cargo run -p orno -- schema --events > schemas/events.schema.json
cargo run -p orno -- types
cargo run -p orno -- completions bash

# Supply-chain and quality gates
cargo deny check                                    # supply-chain policy
typos                                               # typo scan
cargo machete                                       # unused-dep scan
cargo nextest run --workspace --all-targets         # faster test runner (optional)
```

[CI](.github/workflows/ci.yml) defines 17 jobs (`fmt`, `clippy`, `no-default-features`, `docs`, `deny`, `machete`, `typos`, `shellcheck`, `test`, `test-mcp-real`, `test-npm`, `test-python`, `coverage`, `windows-runtime`, `build-matrix`, `install-smoke`, and `dogfood`). It tag-pins `actions/checkout`, `actions/setup-node` and `actions/setup-python` to `v7` and pins third-party actions to full commit SHAs. The Rust toolchain is pinned to 1.98.1 in [rust-toolchain.toml](rust-toolchain.toml).

## Verification after every change batch

After any batch of edits — before reporting the task as done — run the full CI-equivalent gate locally, in this order:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
cargo deny check
cargo machete
typos
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps
```

All seven must pass. A green `cargo test` alone is not sufficient: `cargo deny` catches new advisories on transitive deps (including `rmcp` → `paste`), `typos` catches wording drift in doc comments and docs, `machete` catches dead deps, `cargo doc` catches broken intra-doc links, and `fmt`/`clippy` catch style and lint regressions that will fail CI. Never claim a change is complete based on a subset — CI runs all of them and will red-flag anything skipped locally.

If a gate fails on something unrelated to the current change (e.g. a newly-reported advisory on a transitive dep), fix it or add a targeted ignore with a rationale in `deny.toml`. Never bypass with `--no-verify`, `allow(...)` blanket suppressions, or by deleting the failing test — the gate is there to catch real drift and suppressing it silently accrues debt.

## Workspace shape

Two crates:

- `crates/orno-core/` — library. Pipeline spec and schema, JS runtime (`script`), run driver and recordings (`execution::script_run`), agent loop, executor trait, LLM transport trait, tool handlers, MCP client, event log. The binary's `clap` dependency does NOT live here; `tokio` is used with an explicit, minimal feature list.
- `crates/orno-cli/` — binary (`orno`). Subcommand dispatch, output formatting, clap derive. Depends on `orno-core` only.

Do not split further without a concrete consumer or a build-parallelism justification.

## Architectural seams

- **Providers.** `LlmTransport` (`llm/mod.rs`) handles every model call and keeps `genai` types private. `ProviderDescriptor` (`llm/providers.rs`) describes provider capabilities and credential discovery. Embedders can supply a custom descriptor and its transport with `RunBuilder::with_provider` and `with_transport`.
- **Host calls and workspaces.** `NodeExecutor` (`node/mod.rs`) handles agent, shell, worktree and merge calls. Git uses argv through `util::git`, with hooks disabled. Workspace creation and merges use IDs `worktree#<n>` and `merge#<n>`. They publish `worktree_created` and one `merge_step` per branch, respectively. `WorkspaceProvider` (`node/workspace.rs`) lets an embedder resolve and finalize its own workspace handles on plans without managed Git.
- **Agents and tools.** `Agent` defines the loop contract, and `LoopAgent` enforces runtime policy. `ToolHandler` defines a tool's descriptor, effects and invocation. `RunBuilder::with_tool` registers the handler and makes its descriptor available to validation. Builtins and `cmd.<name>`, `callback.<name>`, subagent and MCP tools use this seam. `SandboxBackend` prepares sandboxed subprocess launches for commands and `Bash`. The CLI uses bubblewrap on Linux.
- **Middleware and hooks.** Plan and agent middleware settings resolve to an effective policy. Rust embedders can add a `MiddlewareStage` with `LoopAgent::with_middleware_stage` to inspect or edit protected requests and responses within the stage contract. `LoopHooks` are awaited callbacks that can abort the loop. Rust request and response hooks receive protected views. The SDK v1 bridge exposes three hooks (`before_llm_call`, `before_dispatch`, and `after_result`).
- **Events.** `EventSink` receives lifecycle events, and `EventEnvelope { schema_version, seq, timestamp, event }` is the versioned wire format. The streaming sink writes NDJSON, and `InMemorySink` supports tests and snapshots. Use `seq` for strict ordering and the RFC 3339 timestamp for wall-clock correlation.
- **MCP.** `McpClient` keeps `rmcp` behind a trait. `McpSessionPool` starts referenced servers, discovers their tools, expands wildcard allowlists and drains the sessions on shutdown. Startup failure or cancellation drains any sessions already opened.

`RunBuilder::preflight` resolves secrets, validates the plan and checks runtime prerequisites. `RunPreparation::start` initializes executors and any MCP sessions and returns a `PreparedRun`. `PreparedRun::run` drives a script VM, and `run_with` drives an external host using the same lifecycle. Both drain MCP, finalize worktrees and the recording, and publish the terminal event for a started run. Use `shutdown` when a prepared host cannot start its script.

### Event envelopes and failures

| Schema version | Events |
| --- | --- |
| 10 | `run_started`, `run_finished`, `llm_request_started`, `llm_response_received`, `tool_call_recorded` |
| 9 | `tool_denied`, plus `node_finished` with a `tool_denied` failure |
| 8 | `node_finished` with a `privacy_blocked` or `context_overflow` failure |
| 7 | All remaining events and `node_finished` outcomes |

- `NodeFailure` kinds are `no_executor_registered`, `executor_error`, `node_payload_failure`, `iteration_limit_exceeded`, `budget_exceeded`, `tool_denied`, `output_schema_violation`, `privacy_blocked`, `context_overflow`, `timed_out` and `cancelled`. A rejected call exposes its kind and details through `OrnoError`. Tool denials include a typed `reason_code`. A command killed by a Unix signal reports `signal` with no `exit_code`.
- `LlmFailure` on `llm_request_failed` distinguishes `auth_failed`, `rate_limited`, `model_not_found`, `api_error`, `transport`, `config_error`, `parse_error` and `other`.
- `RunFailure` kinds are `exception`, `budget_exceeded`, `invalid_output`, `memory_limit`, `internal`, `replay_miss` and `mcp_server_failed`. `run_finished` reports `failed_nodes` in terminal publication order, any returned output and any retained worktree paths. Its `RunUsage` totals include subagents and failed runs. It reports input, output and total tokens, optional cache read and write counts when reported and PII middleware is off throughout the run, and `cost_usd` when recorded spend is positive.

## The five strictness dimensions

Every agent call enforces these at runtime. They are user-facing guarantees, not internal knobs:

1. **Bounded iteration** — `max_iterations` mandatory; overrun → `IterationLimitExceeded` → terminate.
2. **Bounded tool surface** — only tools permitted by the agent's allowlist are callable. Unknown tool → `UnknownToolCalled` → terminate.
3. **Bounded effects** — `allow_mutations` + `allow_network` booleans plus `allowed_domains` / `blocked_domains`. Each tool has a declared effect class; `SetState` uses `ContextSelf`, which needs `allow_context_writes` and only records keys on the agent's own state, returned to the script as `AgentResult.state`.
4. **Bounded resources** — `max_total_tokens`, `max_tool_calls`, `max_tool_output_bytes`. Breach of the first two → `BudgetExceeded { kind }` → terminate. Per-call tool output that exceeds `max_tool_output_bytes` (default 256 KiB) is head-truncated with an ellipsis marker before it lands in the conversation history — the loop does not terminate, but the next LLM turn sees a bounded payload. Wall-clock is handled separately by the per-call `timeout_secs` option, a command's own `timeout_secs`, and the run budget's `timeout_secs`; a per-call timeout emits `NodeTimedOut` and applies to agents and commands alike. The run-level `budget` also caps `max_agent_calls`, `max_cmd_calls`, total tokens and cost across the whole run. Token budget enforcement depends on the provider returning a `usage` block; when usage is omitted the loop emits a `tracing::warn` per response — the cap is intrinsically degraded for that response since there are no tokens to charge against the budget. Commands have a separate per-stream cap, `RunnerConfig.max_node_output_bytes` (default 8 MiB, exposed as `--max-node-output-bytes`), enforced by the `ShellExecutor` itself: stdout and stderr are streamed concurrently in 16 KiB chunks, the captured prefix is retained, the child keeps running so it does not block on a full pipe buffer, and an `Event::NodeOutputTruncated { stream, total_bytes, cap_bytes }` is emitted per overflowed stream. Truncation walks back to the nearest UTF-8 lead byte so the captured slice stays valid UTF-8 even when the child wrote a multi-byte character across the boundary.
5. **Bounded non-determinism** — every LLM request and tool call recorded; replay reproduces bit-for-bit.

Parallel tool calls are executed **serially** in declaration order. Parallelism is a script-level concern (`Promise.all` over `ctx` calls), not an agent-internal one.

## Pipeline wire format

A pipeline is one `.js` / `.mjs` file run by the `script` module on `rquickjs`. It exports `plan(ctx)` (returns a `PipelineSpec`), `run(ctx)` (async, drives the calls), and optionally `env` and `secrets`, the names it reads from the environment. The `orno` module offers `file`, `file.json`, `secret` and `fence`. `orno types` prints the checked-in editor declarations from `crates/orno-cli/src/orno.d.ts`.

`orno_core::pipeline::PipelineSpec` is the validated shape of what `plan()` returns:

- `budget` — run-level limits: `max_agent_calls`, `timeout_secs` and the optional `max_cmd_calls`, `max_total_tokens`, `max_cost_usd`.
- `agents: Map<String, AgentConfig>` — named agent configurations.
- `commands: Map<String, CommandSpec>` — fixed command argv. `ctx.cmd.<name>(args)` appends arguments directly. A command may also expose a `cmd.<name>` agent tool.
- `callback_tools` — declares `callback.<name>` tools served by the TypeScript or Python SDK host. The SDK requires matching handlers.
- `mcp_servers: Map<String, McpServerConfig>` — server configurations for the run. `mcp_defaults` supplies the fallback MCP tool call timeout for servers that omit one.
- `middleware` — plan defaults with per-agent overrides, including plugin settings or `false` to disable a plugin.
- `retry` — plan defaults for retrying eligible LLM failures. An agent's own policy replaces the plan policy.
- `git: Option<GitSpec>` — `repo`, mandatory `max_worktrees` (a run budget kind, `worktrees`), and `merge_into` ref globs (`literal_separator`, so `orno/*` never matches the worktree branches `orno/<run_id>/<name>`). Its absence removes `ctx.worktree` and `ctx.merge`; its presence reserves `worktree` and `merge` as agent/command names.

Secrets are typed: `SecretString` (`pipeline/secret.rs`) is literal text or the `{"$secret": "NAME"}` handle `secret("NAME")` builds. Credential sites accept handles, including agent `headers`, MCP `env`, `headers` and credential fields in `auth`, command `env`, and `agents.<name>.policy.bash_env.set`; a handle anywhere else fails schema validation with a hint. `PipelineSpec::resolve_secrets` is the single place handles become values, and `literal_credentials()` feeds the `Redactor`.

`Event` uses `#[serde(tag = "type")]` and `NodeRequest` uses `#[serde(tag = "kind")]`. Both are `#[non_exhaustive]`.

### Schemas and generated types

Regenerate `schemas/pipeline.schema.json` with `orno schema` when the spec changes and `schemas/events.schema.json` with `orno schema --events` when an event or one of its types changes. Add a sample for every new event variant in `crates/orno-core/tests/integration/events_schema/schema.rs`. CLI tests compare both checked-in schemas with command output. The Rust type tests check declarations for pipeline properties, tool-denial codes and each `NodeFailure` variant.

The event type generator (`python3 scripts/generate_event_types.py`) reads the event schema and writes `python/src/orno/_events.py` and `npm/orno/src/events.ts`. The pipeline and failure generator (`python3 scripts/generate_pipeline_types.py`) reads the pipeline schema and the event schema's failure definitions and updates generated sections of `orno.d.ts` and `python/src/orno/_types.py`. CI runs both generators with `--check` to detect drift without rewriting the files. Keep runtime-only types in their hand-authored sections. The npm build projects `orno.d.ts` into the generated `pipeline-types.ts` it compiles with the SDK.

Execution model: `ScriptRunner` (`execution::script_run`) runs the script on a VM thread that only ever sees answers. Each host call is dispatched through `NodeRegistry::get(kind_str).execute(id, req)`, checked against the run budget, and recorded as events. `Promise.all` fans calls out up to `RunnerConfig.max_parallel_calls` (`--max-parallel`, default 4). `--record <file>` writes one NDJSON entry per finished call (`ScriptTape`), `orno replay` and `--resume` serve calls from it while each call's node id and request hash match, so replay needs no model, no network and no commands. Secrets never enter a recording.

### SDK hooks and streaming

The npm and Python SDKs require the worker's `hooks` capability when registering hooks. They use a matching `hook` and `hook_result` exchange for each invocation. Hooks run during live execution. Cancellation retires pending hooks for the call.

Treat hook inputs as sensitive. The trusted host's `before_dispatch` hook sees the model's original tool arguments and reasoning, which bypass PII filtering and secret redaction. With PII middleware enabled, response privacy checks cover turn text, tool names and IDs, and readable raw-block data. Opaque raw fields pass through. `after_result` sees the call and result prepared for history. The worker applies settlement privacy rules separately to SDK replies.

Deltas carry text. Provider raw blocks and reasoning travel in the returned transcript for both streamed and unstreamed calls, subject to privacy controls. The npm and Python real-worker streaming tests use `ORNO_STREAMING_BINARY` to select a worker built with `test-transport`. They skip without it, except in CI, which sets `ORNO_REQUIRE_STREAMING_WORKER` to make a missing worker a failure. They check that an allowing hook preserves text streaming and that both modes retain raw blocks and reasoning.

### CLI streams

- **stdout** carries `EventEnvelope` NDJSON during `run` and `replay`.
- **stderr** carries structured JSON tracing diagnostics. Opt-in `--progress` also writes plain-text progress and a phase summary to stderr. `crates/orno-cli/tests/integration/progress.rs` checks replay, resume, consistent stdout events and metadata redaction.

`init_tracing` in `crates/orno-cli/src/tracing_setup.rs` sets up the tracing stream. Events and tracing use RFC 3339 timestamps. SIGINT and SIGTERM end a started run with an unsuccessful `run_finished` envelope and exit 130 and 143 respectively.

## Dependency discipline

Set on day 1, must be preserved:

- `default-features = false` on `reqwest`, `tokio`, `tracing-subscriber`. Feature lists are enumerated explicitly in root `Cargo.toml` under `[workspace.dependencies]`. Do not add `tokio` with `features = ["full"]`.
- JS runtime: **`rquickjs`**, used only inside the `script` module; its types stay off the public surface.
- LLM stack: `genai`, accessed only through `LlmTransport`.
- MCP stack: `rmcp`, accessed only through `McpClient`.
- `unsafe_code = "forbid"` at the crate level in both crates.
- **MSRV policy.** `rust-version` in the root `Cargo.toml` must match `rust-toolchain.toml`'s `channel`. Bumping one requires bumping the other in the same commit. Current MSRV: 1.98.1.

Pedantic clippy is `warn` for the whole workspace via `[workspace.lints.clippy]` in the root `Cargo.toml`. Crates inherit with `[lints] workspace = true`. When a lint fires on intentional design, prefer crate-root `#![allow(...)]` with a one-line rationale in the source file. Avoid inline item-level `#[allow(...)]` — the workspace warns on `clippy::allow_attributes` to catch it. Use `#[expect(lint, reason = "...")]` for targeted inline suppression where the lint is certain to fire.

## Error conventions

One `thiserror` enum per subsystem (`CoreError`, `PipelineError`, `ScriptError`, `SandboxError`, `TapeError`, `WorktreeError`, `MergeError`, `NodeError`, `AgentError`, `ToolError`, `LlmError`, `McpError`) in `orno-core/src/error/`. `#[from]` only when the conversion is unambiguous and the variant carries no extra context; otherwise use an explicit struct variant with `#[source]`. `anyhow::Result` is used exclusively in the `orno` binary crate at dispatch boundaries.

Use `#[error(transparent)]` on pass-through variants that wrap a foreign error (`std::io::Error`, `serde_json::Error`) without adding orno context — it forwards `Display` and `source()` cleanly. Reserve named struct variants with `#[source]` for errors that carry orno context (a pipeline path, a node id, a stage name). Every error enum is `#[non_exhaustive]` so new variants do not break downstream matches.

## Rust idioms

- **`async-trait` on every seam.** `orno-core` passes its trait objects as `Arc<dyn Trait>` (`LlmTransport`, `NodeExecutor`, `EventSink`, `Agent`, `ToolHandler`, `McpClient`). Native `async fn` in traits (stable since 1.75) is not dyn-compatible, so `#[async_trait]` stays on every seam. Dropping it breaks trait-object dispatch with an opaque lifetime error — the macro is not optional here.
- **`#[non_exhaustive]` on every public enum.** Already on `Event`, `NodeRequest`, and each error enum. Adding a variant must stay non-breaking. Internal-only enums may skip it; enums reachable through serde or the public API must carry it.
- **Map-shaped variants only on tag-serialized enums.** Serde internal tagging (`tag = "type"`, `tag = "kind"`) needs each variant to serialize as a map. Named-field struct variants (`RunStarted { run_id }`) and newtype variants wrapping a struct (`Agent(AgentNode)`) both qualify; plain multi-field tuple variants do not. `Event` uses the first form, `NodeRequest` uses the second.
- **Borrow in parameters, own in fields.** `&str` / `&Path` in function signatures, `String` / `PathBuf` in storage. Tool-handler return types are the exception: they own their output strings because they cross async boundaries.
- **Keep transport-library types off the public surface.** `genai::*` and `rmcp::*` live behind `LlmTransport` and `McpClient`. If a helper needs them, make it `pub(crate)` and translate at the trait boundary. This is the load-bearing rule behind the transport seams — breaking it forces every downstream crate to track `genai`/`rmcp` versions.
- **Traits live in files separate from their non-trivial implementations.** A trait file holds the contract plus the request/response types at its boundary. Concrete impls with real logic go in sibling files (`llm/dummy.rs`, `events/in_memory_sink.rs`). Zero-logic placeholders — `NoopEnforcer`-style impls whose methods return `Ok(())` or are empty — may stay alongside the trait because reading them does not distract from the contract. Re-export the moved type from the parent `mod.rs` so consumer paths don't break.
- **`#[must_use]` on constructors returning `Result`** and on builder methods that consume state. Catches silently-dropped errors and half-built configs at compile time.

## Tracing and logging

Stream discipline is already fixed: stdout = NDJSON events, stderr = tracing JSON. `init_tracing` in `orno-cli/src/tracing_setup.rs` is the single setup site — do not call `tracing_subscriber::fmt()` from anywhere else.

- **Structured fields, not format strings.** `info!(node.id = %id, attempt = i, "retrying")` — never `info!("retrying node {id}")`. Fields preserve types for downstream log pipelines.
- **`%` for Display, `?` for Debug.** Prefer `%` on human-readable types (ids, paths, model names); `?` on structured values. Never `?` a struct with many fields — pick the fields you want.
- **Field names are `snake_case` with dot namespaces.** `pipeline.run_id`, `node.id`, `node.kind`, `tool.name`, `llm.model`, `llm.provider`, `http.status_code`. Matches OpenTelemetry semantic conventions so filters compose across tools.
- **`#[instrument]` on every seam-crossing async function.** Transport calls, node execute, tool invoke, sink write. Use `skip(self, …)` to keep large fields out of the span, `name = "…"` when the function name is too generic, and `fields(node.id = %id)` to hoist parameters.
- **Attach async work with `.instrument(span)`.** Never `let _g = span.enter()` across an `.await` — entering a span across yields corrupts the active-span stack.
- **No secrets in logs above `debug!`.** API keys, token-bearing headers, and MCP server env blocks are redacted before emission. Tool outputs may contain user data — never log them at `info!`.
- **Events ≠ tracing.** `EventSink::record` is the user-facing log (stdout, versioned envelope, schema guaranteed). `tracing` is internal observability (stderr, no schema). Do not emit user-facing state via `tracing`, and do not emit diagnostic noise via `EventSink`.

## Comments

- **WHY, never WHAT.** If a block needs a narrator, rename the function instead.
- **`pub` items in `orno-core` carry a doc comment, either item-level `///` or a module-level `//!` that covers them.** When a module has a single dominant symbol (e.g. `execution::script_run::ScriptRunner`), the `//!` header is enough; when a file exposes multiple distinct symbols, each gets its own `///`. Trait-method doc comments describe the contract (preconditions, postconditions, panics); implementation notes belong inside the method body.
- **No TODO comments in committed code.** Open an issue. A rare exception takes the form `// TODO(user, 2026-Q?): <concrete removal trigger>`.
- **No section-header comments.** If a file wants `// === parsing ===` dividers, it wants splitting instead.
- **No autobiographical comments.** `// added to fix bug #47`, `// this used to use X`, `// refactored from the old module` — all of these belong in commit messages, not source.

## Lint suppression convention

Workspace lints live in root `Cargo.toml`'s `[workspace.lints.rust]` and `[workspace.lints.clippy]` tables. Per-crate overrides use `#![allow(...)]` as inner attributes at the crate root (`lib.rs` / `main.rs`), with a rationale comment on the same line. File-scoped overrides use the same pattern at the top of the `.rs` file. Inline item-scoped overrides prefer `#[expect(lint, reason = "...")]` over `#[allow(...)]` — the workspace enables `clippy::allow_attributes` which flags bare `#[allow(...)]`.

`clippy.toml`'s `disallowed-macros` and `disallowed-methods` enforce stream discipline (stdout = NDJSON, stderr = tracing) and thread-safety (no `env::set_var`). Reasons are baked into the clippy config and surface in warnings automatically.

## Testing patterns

- **CLI integration tests use `assert_cmd` + `predicates`.** They live in `crates/orno-cli/tests/integration/` and invoke `orno` as a subprocess. `tests/integration/cli/run.rs` is the template — copy its pattern rather than starting a parallel one. Pipelines under test are small `.js` files written to a tempdir; `ORNO_TEST_LLM_TRANSPORT=dummy` (or `scripted` with `ORNO_TEST_SCRIPTED_TAPE`, a JSON array of canned responses) needs the `test-transport` feature.
- **Event-stream assertions use `insta` YAML snapshots.** Snapshots contain `run_<ULID>` ids and RFC 3339 timestamps; redact with `insta::with_settings! { filters => vec![(regex, replacement)] }` alongside the test. The run_id redaction regex is `run_[0-9A-HJKMNP-TV-Z]{26}`; the timestamp regex matches the RFC 3339 form. Keep redactions next to the test, not in a shared helper — it makes the snapshot self-describing.
- **Parametric tests use `rstest`.** Each strictness dimension (iteration limit, unknown tool, mutation denied, network denied, budget exceeded) lands as an `#[rstest]` + `#[case]` table. Async cases combine `#[rstest]` with `#[tokio::test]` and mark fixture args with `#[future]`.
- **Hand-rolled fakes, not `mockall`.** The seam count is small enough that a fake struct in a `mod tests` block is clearer than derived mocks. `mockall` adds proc-macro latency and obscures intent.
- **One test per terminal `AgentError` variant.** Every strictness dimension must have at least one test that asserts termination with the exact expected variant. The loop's contract is "bounded" — only a test that checks the bound actually proves it.
- **Unit tests sit next to the code, not inside it.** Tests for `x.rs` go in `x/tests.rs`, and tests for `x/mod.rs` in the same `x/tests.rs`. A separate topic gets its own `x/<topic>_tests.rs`. Declare each file by its module name, such as `#[cfg(test)] mod tests;`, and put any platform or feature gate on that declaration. Tests for an inline `mod unix` in `x.rs` go in `x/unix/tests.rs`, declared inside that module.
- **Structure tests.** `crates/orno-core/tests/integration/architecture/` enforces the acyclic module layering in both `orno-core` and `orno-cli`, the fixed 400-line production limit (single exemption `orno-core/src/events/event.rs` <= 444), the 800-line test file limit, the non-data type field/method guard, and no inline test modules. `tests/public_paths.rs` imports every public path, so add new public items there.
- **`cargo insta review`** is the accept-new-snapshots workflow. Never edit `.snap` files by hand; run the review command or delete and re-run.
- **Supplemental tooling.** `cargo-deny` (supply-chain, `deny.toml`), `typos` (`.typos.toml`), `cargo-machete` (unused deps), and dependabot (`.github/dependabot.yml`) back the CI workflow. Run locally before pushing if the change touches dependencies.

## Pipeline reference

- `docs/reference/pipeline-js.md` — user-facing reference for the JS API. Examples in `examples/` are `pipeline.js` files and are validated by `every_example_validates` in `tests/integration/cli/validate.rs`; `schemas/pipeline.schema.json` is the generated source of truth for the spec `plan()` returns.
