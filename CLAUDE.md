# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## About orno

Orno is a CI-native runner for **strict agentic loops** (Rust workspace) at v2.1.0. A pipeline is one JavaScript file: `plan()` returns the spec (agents, commands, MCP servers, run budget, optional `git` block) and `run(ctx)` drives the calls (`ctx.agent.<name>(...)`, `ctx.cmd.<name>(...)`, and with `git` declared `ctx.worktree.create(...)` and `ctx.merge(...)`). The agent loop, tool handlers (`BashHandler`, `ReadHandler`, `EditHandler`, `WriteHandler`, `WebFetchHandler`, `SetStateHandler`, `SubagentHandler`, `McpHandler`), LLM transport (via `genai`), MCP client (via `rmcp`), the JS runtime (via `rquickjs`), and record/replay are all implemented. Per-agent budget enforcement is **inlined** in `loop_agent/run.rs` (per-iteration token, tool-call, and subagent-depth checks) and the run-level budget (`max_agent_calls`, `max_cmd_calls`, tokens, cost, wall clock) in `execution/script_run` — there is no separate `BudgetEnforcer` seam. YAML pipelines were removed in 2.0.0.

"Multi-agent" in orno means recursive single-agent loops where a parent treats a child as a tool call (Claude Code-style), not peer-to-peer messaging between agents.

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
cargo test -p orno --test cli                   # single test binary
cargo test -p orno run_emits_lifecycle_events   # single test by name

# Run locally
cargo run -p orno -- run examples/hello/pipeline.js
cargo run -p orno -- validate examples/hello/pipeline.js
cargo run -p orno -- schema > schemas/pipeline.schema.json
cargo run -p orno -- types > orno.d.ts
cargo run -p orno -- completions bash

# Supply-chain and quality gates
cargo deny check                                    # supply-chain policy
typos                                               # typo scan
cargo machete                                       # unused-dep scan
cargo nextest run --workspace --all-targets         # faster test runner (optional)
```

CI (`.github/workflows/ci.yml`) runs 15 parallel jobs: `fmt`, `clippy`, `docs`, `deny`, `machete`, `typos`, `shellcheck`, `test`, `test-mcp-real`, `test-npm`, `test-python`, `coverage`, `build-matrix`, `install-smoke`, and `dogfood`. First-party actions are tag-pinned (`actions/checkout@v6`); third-party actions are pinned to full commit SHAs. Jobs that compile Rust use `Swatinem/rust-cache`; `deny`, `machete`, `typos`, and `shellcheck` do not. Toolchain pinned by `rust-toolchain.toml` (1.95). The `docs` job enforces `RUSTDOCFLAGS="-D warnings"`.

## Verification after every change batch

After any batch of edits — before reporting the task as done — run the full CI-equivalent gate locally, in this order:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
cargo deny check
cargo machete
typos
cargo doc --workspace --all-features --no-deps
```

All seven must pass. A green `cargo test` alone is not sufficient: `cargo deny` catches new advisories on transitive deps (including `rmcp` → `paste`), `typos` catches wording drift in doc comments and docs, `machete` catches dead deps, `cargo doc` catches broken intra-doc links, and `fmt`/`clippy` catch style and lint regressions that will fail CI. Never claim a change is complete based on a subset — CI runs all of them and will red-flag anything skipped locally.

If a gate fails on something unrelated to the current change (e.g. a newly-reported advisory on a transitive dep), fix it or add a targeted ignore with a rationale in `deny.toml`. Never bypass with `--no-verify`, `allow(...)` blanket suppressions, or by deleting the failing test — the gate is there to catch real drift and suppressing it silently accrues debt.

## Workspace shape

Two crates:

- `crates/orno-core/` — library. Pipeline spec and schema, JS runtime (`script`), run driver and recordings (`execution::script_run`), agent loop, executor trait, LLM transport trait, tool handlers, MCP client, event log. The binary's `clap` dependency does NOT live here; `tokio` is used with an explicit, minimal feature list.
- `crates/orno-cli/` — binary (`orno`). Subcommand dispatch, output formatting, clap derive. Depends on `orno-core` only.

Do not split further without a concrete consumer or a build-parallelism justification.

## Architectural seams

Seven traits constrain the architecture. Every executor path routes through one of these; nothing side-steps them. Additions are append-only.

1. **`LlmTransport`** (`orno-core/src/llm/mod.rs`) — every LLM call. Concrete impl wraps `genai`; record/replay lands as a decorator. Do NOT expose `genai` types on orno's public surface.
2. **`NodeExecutor`** (`orno-core/src/node/mod.rs`) — every host call of a script run, one per call kind (`agent`, `shell` for commands, `worktree`, `merge`). Git is driven through the `git` binary in `util::git`, argv only, with hooks disabled (`core.hooksPath=/dev/null`). Subprocess plugins would arrive as a `transport` axis on the existing kinds, not as a new kind.
3. **`EventSink`** (`orno-core/src/events/sink.rs`) — every lifecycle event. Implemented by `InMemorySink` (tests, snapshots) and `StreamingSink` (NDJSON on stdout); a new sink plugs in without scheduler changes.
4. **`EventEnvelope { schema_version, seq, timestamp, event }`** (`orno-core/src/events/mod.rs`) with `#[non_exhaustive]` on `Event` (`orno-core/src/events/event.rs`) — versioned wire format (`schema_version` set per envelope, currently up to 9: `tool_denied` events and `tool_denied` failures are 9, `privacy_blocked`/`context_overflow` failures 8, everything else 7). `timestamp` is RFC 3339 UTC; `seq` stays the strict-ordering key for replay. Each `ctx.agent` / `ctx.cmd` call is a node with the id `<name>#<n>`, counted per name in JS call order; `ctx.worktree.create` and `ctx.merge` calls are `worktree#<n>` and `merge#<n>`, and emit `Event::WorktreeCreated` and one `Event::MergeStep` per branch. `Event::NodeFinished` carries `failure: Option<NodeFailure>` populated exactly when `ok: false`; `NodeFailure` is `#[non_exhaustive]` and discriminates `NoExecutorRegistered`, `ExecutorError`, `NodePayloadFailure { exit_code, signal, stderr_tail }` (`signal` is set when a Unix process was killed by a signal, and `exit_code` is then `None`), `IterationLimitExceeded`, `BudgetExceeded`, `ToolDenied`, `OutputSchemaViolation`, `TimedOut { limit_secs, stderr_tail }` (`stderr_tail` set for commands) and `Cancelled` — nine kinds in all. A rejected call reaches the script as an `OrnoError` carrying the same kind and fields plus `node_id`; `ToolDenied` carries a typed `reason_code` (`ToolDenialCode`). `Event::LlmRequestFailed { failure: LlmFailure }` pairs every dangling `LlmRequestStarted` on a transport failure; `LlmFailure` is `#[non_exhaustive]` with typed variants (`AuthFailed`, `RateLimited`, `ModelNotFound`, `ApiError { status, body_excerpt }`, `Transport`, `ConfigError`, `ParseError`, `ReplayMiss`, `Other`). `Event::RunFinished` carries `failed_nodes: Vec<String>` in causal order, the `output` `run()` resolved to, and a typed `error: RunFailure` (`Exception`, `BudgetExceeded`, `InvalidOutput`, `MemoryLimit`, `Internal`, `ReplayMiss`) when the run failed, plus `kept_worktrees` (worktrees left on disk: all of them on a failed run, only those holding uncommitted or unmerged work on a good one; not reproduced by replay), so a tail-line read of the stream summarizes the outcome without folding.

5. **`Agent`** — agent-loop trait; `LoopAgent` implements the five strictness dimensions.
6. **`ToolHandler`** — one impl per builtin tool (`BashHandler`, `ReadHandler`, `EditHandler`, `WriteHandler`, `WebFetchHandler`, `SetStateHandler`) plus `SubagentHandler` and `McpHandler`.
7. **`McpClient`** — MCP protocol client. Wraps `rmcp`; swap without touching tool dispatch.

## The five strictness dimensions

Every agent call enforces these at runtime. They are user-facing guarantees, not internal knobs:

1. **Bounded iteration** — `max_iterations` mandatory; overrun → `IterationLimitExceeded` → terminate.
2. **Bounded tool surface** — only explicitly-listed builtins + MCP tools are callable. Unknown tool → `UnknownToolCalled` → terminate.
3. **Bounded effects** — `allow_mutations` + `allow_network` booleans plus `allowed_domains` / `blocked_domains`. Each tool has a declared effect class; `SetState` uses `ContextSelf`, which needs `allow_context_writes` and only records keys on the agent's own state, returned to the script as `AgentResult.state`.
4. **Bounded resources** — `max_total_tokens`, `max_tool_calls`, `max_tool_output_bytes`. Breach of the first two → `BudgetExceeded { kind }` → terminate. Per-call tool output that exceeds `max_tool_output_bytes` (default 256 KiB) is redacted, then cut to a head and tail excerpt before it lands in the conversation history — the loop does not terminate, but the next LLM turn sees a bounded payload. When the run has a spill directory (`LoopAgentConfig.spill`, set by the CLI) and the agent may call `Read` or `Grep`, the full redacted text is saved to `<tmp>/orno-<run_id>/<node>/<call_id>.txt`, the excerpt names that path, and the node's spill dir is appended as a read-only root for read-only jailed tools (`agent/loop_agent/spill.rs`). Bash tees stdout/stderr to their own spill files (64 MiB cap each). Wall-clock is handled separately by the per-call `timeout_secs` option, a command's own `timeout_secs`, and the run budget's `timeout_secs`; a per-call timeout emits `NodeTimedOut` and applies to agents and commands alike. The run-level `budget` also caps `max_agent_calls`, `max_cmd_calls`, total tokens and cost across the whole run. Token budget enforcement depends on the provider returning a `usage` block; when usage is omitted the loop emits a `tracing::warn` per response — the cap is intrinsically degraded for that response since there are no tokens to charge against the budget. Commands have a separate per-stream cap, `RunnerConfig.max_node_output_bytes` (default 8 MiB, exposed as `--max-node-output-bytes`), enforced by the `ShellExecutor` itself: stdout and stderr are streamed concurrently in 16 KiB chunks, the captured prefix is retained, the child keeps running so it does not block on a full pipe buffer, and an `Event::NodeOutputTruncated { stream, total_bytes, cap_bytes }` is emitted per overflowed stream. Truncation walks back to the nearest UTF-8 lead byte so the captured slice stays valid UTF-8 even when the child wrote a multi-byte character across the boundary.
5. **Bounded non-determinism** — every LLM request and tool call recorded; replay reproduces bit-for-bit.

Parallel tool calls are executed **serially** in declaration order. Parallelism is a script-level concern (`Promise.all` over `ctx` calls), not an agent-internal one.

## Pipeline wire format

A pipeline is one `.js` / `.mjs` file run by the `script` module on `rquickjs`. It exports `plan(ctx)` (returns a `PipelineSpec`), `run(ctx)` (async, drives the calls), and optionally `env` and `secrets`, the names it reads from the environment. The `orno` module offers `file`, `file.json`, `secret` and `fence`. The editor types live in `crates/orno-cli/src/orno.d.ts`, printed by `orno types`; the `every_spec_property_is_declared` test in `commands/types.rs` fails when the schema gains a property the file does not declare.

`orno_core::pipeline::PipelineSpec` is the validated shape of what `plan()` returns (v2.1.0):

- `budget` — run-level limits: `max_agent_calls`, `timeout_secs` and the optional `max_cmd_calls`, `max_total_tokens`, `max_cost_usd`.
- `agents: Map<String, AgentConfig>` — named agent configurations.
- `commands: Map<String, CommandSpec>` — fixed `argv` per command; `ctx.cmd.<name>(args)` appends arguments and never passes through a shell.
- `mcp_servers: Map<String, McpServerConfig>` — MCP servers spawned at run start, shut down at run end.
- `git: Option<GitSpec>` — `repo`, mandatory `max_worktrees` (a run budget kind, `worktrees`), and `merge_into` ref globs (`literal_separator`, so `orno/*` never matches the worktree branches `orno/<run_id>/<name>`). Its absence removes `ctx.worktree` and `ctx.merge`; its presence reserves `worktree` and `merge` as agent/command names.

Secrets are typed: `SecretString` (`pipeline/secret.rs`) is literal text or the `{"$secret": "NAME"}` handle `secret("NAME")` builds. Only credential fields (agent `headers`, MCP `env`, `headers` and `auth`, command `env`) accept a handle; a handle anywhere else fails schema validation with a hint. `PipelineSpec::resolve_secrets` is the single place handles become values, and `literal_credentials()` feeds the `Redactor`.

`Event` uses `#[serde(tag = "type")]` and `NodeRequest` uses `#[serde(tag = "kind")]`; both are `#[non_exhaustive]`. After changing the spec shape, regenerate `schemas/pipeline.schema.json` via `cargo run -p orno -- schema` and update `orno.d.ts`. After changing `Event` or a type it carries, regenerate `schemas/events.schema.json` via `cargo run -p orno -- schema --events`, then the SDK event types (`python/src/orno/_events.py`, `npm/orno/src/events.ts`) via `python3 scripts/generate_event_types.py`; `crates/orno-core/tests/events_schema.rs` needs a sample for any new variant.

Execution model: `ScriptRunner` (`execution::script_run`) runs the script on a VM thread that only ever sees answers. Each host call is dispatched through `NodeRegistry::get(kind_str).execute(id, req)`, checked against the run budget, and recorded as events. `Promise.all` fans calls out up to `RunnerConfig.max_parallel_calls` (`--max-parallel`, default 4). `--record <file>` writes one NDJSON entry per finished call (`ScriptTape`), `orno replay` and `--resume` serve calls from it while each call's node id and request hash match, so replay needs no model, no network and no commands. Secrets never enter a recording.

Stream separation in `orno run`:

- **stdout**: `EventEnvelope` NDJSON (consumed by downstream tools).
- **stderr**: `tracing` JSON logs (consumed by log pipelines).

Do not cross the streams. `init_tracing` in `orno-cli/src/main.rs` enforces the split. SIGINT and SIGTERM both end stdout with a `run_finished` envelope (`ok: false`) and exit 130 and 143 respectively. Both streams use the same RFC 3339 UTC timestamp format so a run's stdout and stderr are trivially joinable on wall clock.

## Dependency discipline

Set on day 1, must be preserved:

- `default-features = false` on `reqwest`, `tokio`, `tracing-subscriber`. Feature lists are enumerated explicitly in root `Cargo.toml` under `[workspace.dependencies]`. Do not add `tokio` with `features = ["full"]`.
- JS runtime: **`rquickjs`**, used only inside the `script` module; its types stay off the public surface.
- LLM stack: `genai`, accessed only through `LlmTransport`.
- MCP stack: `rmcp`, accessed only through `McpClient`.
- `unsafe_code = "forbid"` at the crate level in both crates.
- **MSRV policy.** `rust-version` in the root `Cargo.toml` must match `rust-toolchain.toml`'s `channel`. Bumping one requires bumping the other in the same commit. Current MSRV: 1.95.

Pedantic clippy is `warn` for the whole workspace via `[workspace.lints.clippy]` in the root `Cargo.toml`. Crates inherit with `[lints] workspace = true`. When a lint fires on intentional design, prefer crate-root `#![allow(...)]` with a one-line rationale in the source file. Avoid inline item-level `#[allow(...)]` — the workspace warns on `clippy::allow_attributes` to catch it. Use `#[expect(lint, reason = "...")]` for targeted inline suppression where the lint is certain to fire.

## Error conventions

One `thiserror` enum per subsystem (`CoreError`, `PipelineError`, `ScriptError`, `SandboxError`, `TapeError`, `WorktreeError`, `MergeError`, `NodeError`, `AgentError`, `ToolError`, `LlmError`, `McpError`) in `orno-core/src/error.rs`. `#[from]` only when the conversion is unambiguous and the variant carries no extra context; otherwise use an explicit struct variant with `#[source]`. `anyhow::Result` is used exclusively in the `orno` binary crate at dispatch boundaries.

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

Stream discipline is already fixed: stdout = NDJSON events, stderr = tracing JSON. `init_tracing` in `orno-cli/src/main.rs` is the single setup site — do not call `tracing_subscriber::fmt()` from anywhere else.

- **Structured fields, not format strings.** `info!(node.id = %id, attempt = i, "retrying")` — never `info!("retrying node {id}")`. Fields preserve types for downstream log pipelines.
- **`%` for Display, `?` for Debug.** Prefer `%` on human-readable types (ids, paths, model names); `?` on structured values. Never `?` a struct with many fields — pick the fields you want.
- **Field names are `snake_case` with dot namespaces.** `pipeline.run_id`, `node.id`, `node.kind`, `tool.name`, `llm.model`, `llm.provider`, `http.status_code`. Matches OpenTelemetry semantic conventions so filters compose across tools.
- **`#[instrument]` on every seam-crossing async function.** Transport calls, node execute, tool invoke, sink write. Use `skip(self, …)` to keep large fields out of the span, `name = "…"` when the function name is too generic, and `fields(node.id = %id)` to hoist parameters.
- **Attach async work with `.instrument(span)`.** Never `let _g = span.enter()` across an `.await` — entering a span across yields corrupts the active-span stack.
- **No secrets in logs above `debug!`.** API keys, token-bearing headers, and MCP server env blocks are redacted before emission. Tool outputs may contain user data — never log them at `info!`.
- **Events ≠ tracing.** `EventSink::emit` is the user-facing log (stdout, versioned envelope, schema guaranteed). `tracing` is internal observability (stderr, no schema). Do not emit user-facing state via `tracing`, and do not emit diagnostic noise via `EventSink`.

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

- **CLI integration tests use `assert_cmd` + `predicates`.** They live in `crates/orno-cli/tests/` and invoke `orno` as a subprocess. `tests/cli.rs` is the template — copy its pattern rather than starting a parallel one. Pipelines under test are small `.js` files written to a tempdir; `ORNO_TEST_LLM_TRANSPORT=dummy` (or `scripted` with `ORNO_TEST_SCRIPTED_TAPE`, a JSON array of canned responses) needs the `test-transport` feature.
- **Event-stream assertions use `insta` YAML snapshots.** Snapshots contain `run_<ULID>` ids and RFC 3339 timestamps; redact with `insta::with_settings! { filters => vec![(regex, replacement)] }` alongside the test. The run_id redaction regex is `run_[0-9A-HJKMNP-TV-Z]{26}`; the timestamp regex matches the RFC 3339 form. Keep redactions next to the test, not in a shared helper — it makes the snapshot self-describing.
- **Parametric tests use `rstest`.** Each strictness dimension (iteration limit, unknown tool, mutation denied, network denied, budget exceeded) lands as an `#[rstest]` + `#[case]` table. Async cases combine `#[rstest]` with `#[tokio::test]` and mark fixture args with `#[future]`.
- **Hand-rolled fakes, not `mockall`.** The seam count is small enough that a fake struct in a `mod tests` block is clearer than derived mocks. `mockall` adds proc-macro latency and obscures intent.
- **One test per terminal `AgentError` variant.** Every strictness dimension must have at least one test that asserts termination with the exact expected variant. The loop's contract is "bounded" — only a test that checks the bound actually proves it.
- **`cargo insta review`** is the accept-new-snapshots workflow. Never edit `.snap` files by hand; run the review command or delete and re-run.
- **Supplemental tooling.** `cargo-deny` (supply-chain, `deny.toml`), `typos` (`.typos.toml`), `cargo-machete` (unused deps), and dependabot (`.github/dependabot.yml`) back the CI workflow. Run locally before pushing if the change touches dependencies.

## Pipeline reference

- `docs/reference/pipeline-js.md` — user-facing reference for the JS API. Examples in `examples/` are `pipeline.js` files and are validated by `every_example_validates` in `tests/cli.rs`; `schemas/pipeline.schema.json` is the generated source of truth for the spec `plan()` returns.
