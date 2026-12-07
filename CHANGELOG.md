# Changelog

All notable changes to orno are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
once the first tagged release ships.

## 2.3.0 - unreleased

### Added

- OAuth client credentials for http MCP servers: `auth` kinds
  `oauth_client_secret` and `oauth_private_key_jwt` (RS256/384/512, ES256/384).
  orno discovers the token endpoint from the server's metadata, fetches a
  token at startup and renews it before it expires. A server that publishes no
  OAuth metadata fails the startup and is sent no credential. Issued tokens
  join the run's redaction.
- Python SDK exports `AgentEffort`, the type alias for `AgentConfig.effort`.
- Static Linux builds for `x86_64-unknown-linux-musl` and
  `aarch64-unknown-linux-musl`. They run on glibc and musl distributions,
  including Alpine, and Linux ARM64 is now supported. `install.sh` picks
  them for v2.3.0 and later. The `x86_64-unknown-linux-gnu` tarball is still
  published.
- PyPI wheels for Linux x64 and ARM64 tagged `manylinux_2_17` and
  `musllinux_1_2`, plus an npm package `@doctormozg/orno-linux-arm64`.
- A `py3-none-any` Python wheel for platforms without a native wheel. The SDK
  and its `orno` command use an `orno` binary found on `PATH`, skipping the
  SDK's own command shim.
- Optional `startup_timeout_secs` on `mcp_servers` entries (default 30). It
  bounds a server's whole startup, spawn or connect plus `tools/list`, where
  each step used to get its own 30 s. A timeout fails the run with
  `mcp_server_failed` and a `reason` naming the limit.
- `tool_denied` events carry `reason_code`, a stable code for the cause
  (`not_listed`, `effect_disallowed`, `domain_blocked`, `outside_roots`, …),
  and `terminal`. Every refusal now emits exactly one `tool_denied` event with
  the declared tool name, terminal ones included. These envelopes use
  `schema_version: 9`.
- The `tool_denied` node failure and `OrnoError` carry `reason_code`.
- Every call rejection a script sees carries `node_id`, so the results of
  `Promise.allSettled` map back to their nodes.
- `orno schema --events` prints the JSON Schema of the event envelopes, also
  checked in as `schemas/events.schema.json`.
- Typed SDK events generated from that schema: a `TypedDict` or interface per
  event (`RunFinishedEvent`, …) and per failure, a `KnownEvent` union, and the
  narrowing guards `is_event(event, "run_finished")` in Python and
  `isEvent(event, "run_finished")` in npm, which also exports `EVENT_TYPES`.
  `EventEnvelope.event` stays open to event types from newer engines.
- `prompt_cache` middleware. It asks Anthropic models, direct or through
  OpenRouter, to cache each request's prefix, with an optional `1h` TTL. See
  [Prompt caching](docs/reference/middleware.md#prompt-caching).

- `price.cache_read_usd_per_mtok`. Cached prompt tokens are charged at that
  price and count toward `max_total_tokens` at the ratio of the cache price to
  the input price. The event shape is unchanged; cache reads stay visible
  through `cache_telemetry`.

- Agents with `output_schema` keep their last iteration and last tool call for
  `Respond`. Other tool calls on that turn are not run or charged, and the model
  is told beforehand, so a long exploration ends with an answer instead of
  `budget_exceeded`. In a subagent tree each such agent keeps its call on
  every shared limit, so a child cannot spend the call its parent answers with.

### Changed

- npm Linux packages ship the static musl build and no longer require glibc.
- `orno run` starts only the MCP servers some agent lists in `allowed_tools`.
  A declared server no agent references is skipped, and `orno validate` warns
  about it.
- MCP server startup counts against the run's `budget.timeout_secs`: the clock
  starts before the servers do, and a server's startup never outlasts what is
  left of it.
- **Breaking:** a model calling a tool missing from `allowed_tools` now fails
  the call with `tool_denied` (`reason_code: not_listed`) instead of
  `executor_error`, and a terminal `WebFetch` URL or redirect refusal moves
  from `executor_error` to `tool_denied` too. Consumers matching on
  `executor_error` for these cases must switch. An `allowed_tools` entry with
  no registered handler is still `executor_error`.
- `context_budget` scales its byte estimate by the input tokens the provider
  reports, so code-heavy turns no longer overflow the window unnoticed.
- `context_budget` evicts old turns in a batch down to three quarters of the
  input budget and keeps that cut on later turns, so a provider's prefix cache
  survives between evictions.

### Security

- Upgrade `serde_json` to 1.0.157 for RUSTSEC-2026-0649 (stack overflow when
  parsing untrusted input) and the `RawValue`-from-map validation advisory.

### Fixed

- An agent no longer sends its whole remaining `max_total_tokens` budget as the
  provider's `max_tokens`. The budget becomes the completion cap only while
  16,384 or fewer tokens remain; above that the provider default applies, so a
  multi-million budget no longer fails with HTTP 400.
- Provider HTTP error bodies are kept again on `LlmError::ApiError` (first 512
  bytes, with a truncation marker). Configured secrets in the body are masked
  in the node failure message as well as in `llm_request_failed`.
- Literal credentials outside agent headers are now redacted at run time:
  MCP http headers, bearer tokens and basic passwords (with the encoded
  `user:password` pair), and MCP stdio or command `env` values that have a
  credential name such as `GITHUB_TOKEN` or look like a token. `orno plan`
  masks the same values, and `orno validate` warns when a credential-named env
  entry holds a literal instead of `secret("NAME")`.
- The Python and npm SDKs no longer wait forever on a hung worker. A new
  `timeout_secs` (Python) / `timeoutSecs` (npm) option, defaulting to the budget's
  `timeout_secs` plus 60 seconds, raises `OrnoError` with kind
  `worker_timeout`; the session handshake has its own 30-second limit.
- SDK shutdown escalates from closing stdin to `SIGTERM` (POSIX) and then
  `SIGKILL`, and the worker runs in its own session so only the SDK signals it.
  The npm SDK previously had no kill path at all.
- Cancelling a Python run during shutdown, for example a second Ctrl-C, no
  longer leaks the worker process.
- Pending npm callback calls reject with an `AbortError` when the run ends, and
  Python callbacks see a real task cancellation. Both READMEs now document this.
- Python wheels include the license as `.dist-info/licenses/LICENSE` with a
  `License-File` entry instead of a copy inside the `orno` package.
- The release workflow fails when `CHANGELOG.md` has no dated heading for the
  tag's version.
- An MCP `tools/call` timeout now names `call_timeout_secs` and its default of
  30 seconds in the error.
- Reasoning a model returns with its tool calls now goes back with those calls
  on the next turn, so DeepSeek and Kimi thinking mode works with tools, and
  Anthropic, OpenRouter and Gemini keep their reasoning across a tool round
  trip. See [effort](docs/reference/pipeline-js.md#effort).
- A reply with no text and no tool call is now charged against the token and
  cost budgets. An agent with `output_schema` gets the usual reminder to call
  `Respond` instead of failing. The parse error raised for agents without a
  schema names the provider's `finish_reason`.

### Documentation

- `tool_denied` example now shows the real `allow_mutations=false` reason, and
  the [events reference](docs/reference/events.md#tool_denied) lists every
  reason string the policy gate emits.
- [Tools reference](docs/reference/tools.md), `orno.d.ts` and the Python types
  state that an omitted `allowed_tools` equals `[]`.
- [Middleware reference](docs/reference/middleware.md) explains how
  `context_budget` evicts turns, its byte-based token estimate, and why to leave
  headroom below the real model window.
- New [FAQ entry](docs/faq.md) on cost without `price`: `cost_usd` is omitted,
  not zero, and `max_cost_usd` needs a price on every reachable agent.
- The [events reference](docs/reference/events.md#tool_call_recorded) gives the
  exact text a non-terminal denial records, ``denied: tool `<tool_name>` blocked
  by <reason>``, instead of claiming it equals `tool_denied.reason`.
- `orno.d.ts` and the Python types document the `call_timeout_secs` default.

## 2.2.0 - 2026-12-07

### Added

- Five [opt-in middleware controls](docs/reference/middleware.md). Set pipeline
  defaults or override individual controls per agent. Each control is off by
  default.
  - `command_filter` projects recognized Bash output through
    [command packs](docs/reference/middleware.md#command-filter-packs) for
    Cargo, Git, test runners, compiler and linter diagnostics, builds, and
    infrastructure. The packs retain failure and status evidence.
  - `compression` shrinks eligible repeated lines and JSON array items in
    model-facing tool results.
  - `context_budget` reserves completion space, can narrow the model-visible
    tool catalog, and evicts eligible turns to fit a configured window.
  - `pii` applies local rules to redact or block matched values at supported
    boundaries.
  - `cache_telemetry` exposes supported provider cache observations on response
    events. Billing and budget accounting still use normalized provider usage.
- Typed [Python and npm SDKs](examples/sdk-pipelines.md) with callback-driven
  pipelines, middleware, native binaries, and async events.
- JSON Schema helpers in the JavaScript `orno` module for building structured
  agent output schemas.
- Per-agent [reasoning effort](docs/reference/pipeline-js.md#effort) on
  supported provider and model combinations.
- [`orno draft`](docs/reference/cli.md#orno-draft) generates and validates a
  JavaScript pipeline before writing it.
- `--progress` displays call lifecycle progress on stderr for run and replay.
  JavaScript call phase and label metadata appears in progress, events, and
  recordings.
- [External tools guide](docs/how-to/use-external-tools.md) for tools exposed
  through commands and MCP.

### Changed

- Refreshed Rust dependencies and GitHub Actions, including the HTTP client,
  MCP SDK, and process management library.

See the [provider usage limits](docs/reference/middleware.md#provider-usage-limits)
for how GenAI 0.7.7 usage overflow can undercharge token and cost budgets. The
[benchmark guide](docs/how-to/benchmark-middleware.md) records historical
synthetic results, skipped comparators, and unmeasured real-provider usage.

## 2.1.0 - 2026-12-05

Parallel coding agents that each work in their own git worktree, and a merge
queue that lands their branches one at a time behind a test command. Every
pipeline written for 2.0.0 runs unchanged.

```js
const wts = await Promise.all(tasks.map((t, i) => ctx.worktree.create({ name: `t${i}` })));
await Promise.all(tasks.map((t, i) => ctx.agent.coder(t, { workspace: wts[i] })));
const merged = await ctx.merge({ into: "orno/integrate", branches: wts, verify: "test" });
```

### Added

- A `git` block in the spec `plan()` returns: `repo`, a mandatory
  `max_worktrees`, and `merge_into`, the branch globs a merge may move (`*`
  does not cross `/`). Without it a script has no git calls. `orno run`
  checks that `repo` is inside a git work tree before anything starts.
- `ctx.worktree.create({ name, base })`: a worktree on branch
  `orno/<run_id>/<name>` under `.git/orno-worktrees/<run_id>/`, cut from
  `base` (default `HEAD`). Resolves with `{ name, path, branch, base, base_sha }`.
- A `workspace` option on agent and command calls. An agent call works in the
  worktree: it becomes the first of the agent's `roots`, Bash starts there, and
  sandbox mounts under the old first root move into the worktree. A command
  runs with the worktree as its working directory.
- `ctx.merge({ into, branches, verify, message })`: merges the worktree
  branches into `into` one at a time in a separate staging worktree, runs the
  declared `verify` command after each, and reports each branch as `merged`,
  `conflict` or `verify_failed`. `into` moves only once verify passes, so a
  failed branch never reaches it and the queue goes on. Uncommitted work is committed first as `orno: <name>`. `into` must
  match `merge_into`, and a branch checked out anywhere, including your own
  checkout, is refused, never touched. Merges into one branch are serialized.
  A resumed run picks up a worktree an interrupted create left behind.
- Cleanup at run end: a successful run removes its worktrees, except those with
  uncommitted changes or commits no other branch holds. A failed run keeps them
  all. `run_finished.kept_worktrees` lists what stayed.
- Events `worktree_created` and `merge_step`, the `worktrees` budget kind, and
  `run_finished.kept_worktrees`. The envelope `schema_version` is now `7`.
- Examples `parallel-worktrees` and `pipeline-writer`, and the how-tos
  [Run parallel coders](docs/how-to/run-parallel-coders.md) and
  [Generate a pipeline](docs/how-to/generate-a-pipeline.md).

### Changed

- Bash started without a `cwd` argument now runs in the agent's first root
  instead of orno's working directory, as the `roots` documentation already
  said. This affects every agent with `roots` and the `Bash` tool.
- `worktree` and `merge` are reserved agent and command names when a spec
  declares `git`.

### Security

- orno's own git commands (worktree, auto-commit, merge) never let a worktree's
  files choose a program to run: hooks and fsmonitor are off, embedded
  repositories are not looked into, and the worktree's git directory comes
  from the repository's records rather than a `.git` file an agent can
  rewrite. The `verify` command runs as declared.
- Sandbox mounts of a bound call, and of the `verify` command, that sit under
  the directory the call would otherwise work in move into the worktree, so
  they cannot write your checkout.

## 2.0.0 - 2026-12-04

**Breaking: YAML pipelines are removed. Pipelines are JavaScript now.**
`orno run`, `validate` and `plan` take a `.js` / `.mjs` file only; a YAML
file is refused. There is no compatibility layer.

Migrating a pipeline:

| YAML | JavaScript |
| --- | --- |
| `agents:`, `mcp_servers:` | the same objects, returned from `plan()` under `agents` and `mcp_servers` |
| `nodes:` with `kind: shell` | a named entry under `commands` (`{ argv, env?, timeout_secs? }`) and `await ctx.cmd.<name>(args)` in `run()` |
| `nodes:` with `kind: agent` | `await ctx.agent.<name>(prompt, { input?, timeout_secs? })` |
| `needs:` | `await` order; `Promise.all` for parallel calls |
| `{{ nodes.x.output }}` | the call's result: `.text`, `.json`, `.state`, `.usage`; a command gives `.stdout`, `.stderr`, `.exit_code` |
| `vars:` and `{{ vars.x }}` | plain JS constants and template literals |
| a prompt kept in a file with `{{ x }}` | `file("prompts/x.md")` with `${x}` placeholders, filled by a few lines of JS (see [Prompts in files](docs/reference/pipeline-js.md#prompts-in-files)) |
| `pass_env:` and `{{ env.X }}` | `export const env = ["X"]` and `ctx.env.X` |
| `secrets:` and `{{ secrets.X }}` | `export const secrets = ["X"]` and `secret("X")` in credential fields |
| `--record-tape`, `--replay-tape`, `--record-tool-tape`, `--replay-tool-tape`, `--record-bundle` | `--record <file>`, `--resume <file>` and `orno replay <file>` |

Run `orno types > orno.d.ts` for editor types, and `orno schema` for the JSON
Schema of the spec `plan()` returns. See [Pipeline JS](docs/reference/pipeline-js.md)
and the ported `examples/`.

### Removed

- The YAML pipeline loader, the MiniJinja template engine, `vars`, `pass_env`,
  `needs`, the DAG scheduler and the `node_skipped` event with its
  `SkipReason`. The `minijinja`, `serde_yaml_ng` and `lru` dependencies go
  with them.
- The `{{ secrets.X }}` string form. A secret is now the typed handle
  `secret("X")`, accepted in credential fields only; the wire form
  `{"$secret": "X"}` is unchanged.
- `--record-tape`, `--replay-tape`, `--record-tool-tape`,
  `--replay-tool-tape` and `--record-bundle`, with the bundle format.
  `--record`, `--resume` and `orno replay` are the only recording mechanism.
- The `template_render_failed` node failure, and the `plan_node` and
  `plan_summary` output of `orno plan`, which now prints the spec.
- `McpError::UnsupportedTransport`: `auth: basic` was its only use.

### Added

- `auth: { kind: "basic", user, password }` on an HTTP MCP server sends
  `Authorization: Basic ...`. Before, it passed validation and failed at the
  handshake. Setting `auth` and an `Authorization` header together is a
  validation error.
- `secret(name, { prefix })` puts literal text before the value, so
  `secret("T", { prefix: "Bearer " })` builds a `Bearer <token>` header.
  Only the value is redacted.
- `run_finished.error` has a new kind, `mcp_server_failed { server, reason }`,
  for an MCP server that failed to start or handshake. Before, `error` was
  absent.
- `orno validate` (and `plan` and `run`) rejects an unknown `provider`, a
  file tool (`Read`, `Write`, `Edit`, `Grep`, `Glob`) with no
  `policy.roots`, and a module without a `run` export. These used to fail
  only once the run started.

- `orno types` prints the TypeScript declarations (`orno.d.ts`) for pipeline
  scripts. A test fails when the spec schema gains a property the file does
  not declare.

- Bubblewrap sandbox. `sandbox: { ro?, rw?, network }` on a JS
  `commands.<name>` and on an agent's `policy` (applies to `Bash`) runs the
  child with read-only system directories, only the listed paths mounted, and
  no network unless `network: true`. Linux only; a run with a sandbox refuses
  to start when `bwrap` is missing, while `validate` and `plan` do not need
  it. A sandboxed `Bash` whose `rw` paths sit inside `roots` (and has
  `network: false` next to `allowed_domains`) no longer needs
  `unconfined_shell`. CI installs bubblewrap for the test and coverage jobs.
- JS pipeline files. `orno validate x.js` and `orno plan x.js` load an ES
  module in a sandboxed QuickJS VM (vendored, no system library) and
  evaluate its `plan(ctx)`, which returns the budget, agents, MCP servers and
  commands. Only `orno` and relative imports inside the file's directory
  load; `fetch`, timers, fs and `process` do not exist; `Date` and
  `Math.random` are fixed; the VM has a 64 MiB heap, a 1 MiB stack and a 5 s
  deadline. `export const env` / `secrets` declare what the script may read,
  and `secret(name)` handles are accepted only in credential fields. `orno
  plan` prints the validated spec as sorted JSON with secrets as handles, and
  `orno schema` prints the JSON Schema of that spec.
  See [Pipeline JS](docs/reference/pipeline-js.md).
- `orno run x.js` runs a JS pipeline's `run(ctx)`. `ctx.agent.<name>(prompt,
  { input?, timeout_secs? })` runs an agent and `ctx.cmd.<name>(args?, { stdin?,
  env?, timeout_secs? })` runs a declared command; each call is a node
  `<name>#<n>`, failures reject with an `OrnoError` carrying the node failure
  `kind`, and `Promise.all` fans calls out up to `--max-parallel` (default 4).
  `fence(text)` from `orno` marks untrusted text. The spec's `budget` bounds the
  run (agent calls, command calls, tokens, cost, wall clock) and a breach
  cancels calls in flight. `run_finished` gains `output` and `error`, node
  failures gain `cancelled`, `budget_exceeded` gains `agent_calls`, `cmd_calls`
  and `wall_clock`, and `schema_version` is now 6. Example:
  `examples/hello`.
- Record, replay and resume for JS pipelines. `orno run x.js --record
  run.ndjson` writes every agent and command call as it finishes (answer,
  spend, events, a hash of the request and of its declared config), with the
  run id and clock in the header. `orno replay run.ndjson` reruns `run()` from
  the recording with no model, process or MCP server and gives the same event
  stream and output; a call it cannot answer ends the run with the new
  `replay_miss` run failure. `orno run x.js --resume run.ndjson` replays
  calls while id and hash match, then goes live from the first miss and for
  every call after it; `--record` saves the combined run. See
  [Pipeline JS](docs/reference/pipeline-js.md#recording-replay-and-resume).
- `Grep` and `Glob` builtin tools: read-only regex content search and file
  listing that honor `.gitignore`, skip hidden and binary files, and are
  jailed to `policy.roots` like `Read`.
- `output_schema` on an agent: a JSON Schema (object root) for the final
  answer. The agent finishes through a synthetic `Respond` tool, invalid
  answers are sent back for correction (twice at most), and the validated
  value is available as `json` on the call's result. A failed run ends with the new
  `output_schema_violation` node failure. A subagent with a schema returns
  its JSON to the parent as the tool result.
- `on_history_overflow: summarize` in an agent's policy. When the history
  goes over `max_message_history_bytes`, the oldest turns are summarized by
  the agent's own model instead of dropped. The summary call is charged to
  `max_total_tokens` and recorded for replay. `truncate` stays the default.
- `base_url` and `headers` on an agent: send `openai`, `anthropic`,
  `openrouter` (and `ollama`, replacing `OLLAMA_HOST`) calls to a proxy or
  gateway. The url follows the MCP http rule, header values are redacted
  like secrets, and the vendor API key becomes optional.
- `price` on an agent and `policy.max_cost_usd`: a USD budget across the
  whole subagent tree, with `cost_usd` on `llm_response_received` and
  `usage.cost_usd` on the call's result. A breach ends the node with the new `cost` budget
  kind. Every agent reachable from one with a cost limit must have a `price`.
- `history_compacted` event, emitted whenever the history cap removes turns,
  with the strategy, the number of messages removed and the size before and
  after.

### Security

- `url` is bumped to 2.5.9 for RUSTSEC-2026-0592.
- Command stdout/stderr are redacted before the
  `--max-node-output-bytes` cut, so a secret split by the cap no longer
  leaks its head.
- Two secrets that share bytes (one ends where the other begins) are
  redacted as one span; before, the second one's tail stayed visible.
- `mcp_server_crashed` reasons are redacted.
- **Breaking:** an agent `base_url` or an MCP `url` with credentials
  (`user:pass@`) is a validation error. The url is printed by `orno plan`
  and echoed by transport errors, and its userinfo is not a secret handle,
  so redaction could not reach it. Use `auth` or `headers` with `secret()`.
- WebFetch redirect warnings log the source and target host instead of
  the full URL, so userinfo and query strings stay out of the logs.
- `Read`, `Write` and `Edit` open the final path component with
  `O_NOFOLLOW`, so a file swapped for a symlink after the root check is
  refused. Intermediate directories are not covered; `docs/security.md`
  describes the residual race.

### Changed

- **Breaking:** `-e NAME=...` for a name the script does not declare in
  `export const env` is an error, so a typo no longer passes silently. An
  undeclared `--env-file` key logs a warning and is ignored.
- **Breaking:** relative sandbox `ro` / `rw` paths resolve against the
  working directory, like `policy.roots` and the command itself, instead of
  the pipeline file's directory. `file()` and imports still resolve against
  the pipeline file.
- A recording stores its script path relative to the recording's directory,
  so the two can move together and no machine-specific prefix lands in the
  file. `orno replay` resolves it from there.
- Replay matches a call whose own entry's hash differs to the earliest
  unused entry with the same request hash, and re-stamps that entry's events
  with the call's id. A call started after an `await` inside `Promise.all`
  is numbered by which sibling finished first, so a replay used to miss it.
- `node_output_truncated.node_kind` is `"cmd"`, matching the call's other
  envelopes. It said `"shell"`.

- The binary package is renamed `orno-cli` -> `orno`, so `cargo run -p orno`
  and `cargo install orno`. The directory stays `crates/orno-cli/`.
- Every entry in `policy.roots` is honored by `Read`, `Write` and `Edit`: an
  absolute path may sit inside any root, and a relative path resolves against
  `roots[0]`. Before, only `roots[0]` was consulted.
- The self-review reviewer caps its history at 150 000 bytes, so re-sent
  tool output stays inside its token budget.
- **Breaking:** SIGTERM is handled like SIGINT: orno emits `run_finished`
  with `failed_nodes: ["<interrupted>"]`, flushes the recording, drains MCP
  servers, and exits 143. Before, the
  process died without closing the stream. Both handlers are installed
  before MCP servers start, and a second signal during the drain kills
  the MCP process groups and exits at once.
- **Breaking:** an `mcp.*` tool in `allowed_tools` needs both
  `allow_mutations` and `allow_network`, matching its
  `MutationsAndNetwork` effect class. Malformed references such as
  `mcp.srv.` or `mcp.a.b.c` are rejected at load.
- **Breaking:** `max_subagent_depth` counts the delegation levels left
  below an agent. A subagent call is allowed while it is at least 1, and
  each child declares at most its parent's value minus 1. Before, the
  runtime compared it with the absolute depth, so a tree reached about
  half the depth that load validation allowed.
- **Breaking:** `on_parse_error: retry_once` allows one parse-error retry
  per agent run. Before, the retry was tracked per tool call id, and
  providers issue a fresh id every turn, so it never ran out. A subagent
  gets its own retry.
- **Breaking:** WebFetch `timeout_secs` must be between 1 and 600; a
  value outside the range is a terminal `InvalidArgs`. The tool
  description changed with it, so recordings made with WebFetch in
  `allowed_tools` no longer match on replay. Re-record them.
- **Breaking:** the Ollama provider talks to the native `/api/chat` route.
  The endpoint is `http://host:port/`, and a trailing `/v1` on
  `OLLAMA_HOST` is stripped. `OLLAMA_HOST` is read like the `ollama` CLI
  reads it: an empty value means the default, and a schemeless host
  without a port gets 11434 instead of 80. The remote-host warning logs
  the host name only, never userinfo from the value.
- Two tool references that map to the same wire name (`a.b` and `a_b`)
  are rejected at load.
- An agent that lists MCP tools and declares `roots` or `allowed_domains`
  gets a validation warning: those bounds only apply to builtins.
- `Edit` refuses files over 10 MiB with a recoverable `invalid_data`
  error, matching the `Read` cap.
- Bash with a `cwd` outside `roots` ends the node with a `tool_denied`
  failure instead of a generic executor error.
- LLM transport retries add jitter: each backoff delay is drawn from
  `[d/2, d]`.
- New direct dependency: `process-wrap`, which `rmcp`'s child-process
  transport pulled in before; orno now spawns stdio servers itself. Each
  stdio MCP server runs as a process-group leader so shutdown reaches
  grandchildren such as `npx` -> `node`.

### Fixed

- `WebFetch` sends `User-Agent: orno/<version>`. Without it, GitHub's API
  answered every call with 403.
- Examples: `pr-review` reads the checkout it runs in and takes `BASE_REF`
  from the environment instead of a hard-coded `/workspace` and
  `origin/main`; its verdict comes back through `output_schema`, and the
  parent's tree-wide budget now covers its three lenses. `release-notes`
  keeps merge commits so PR numbers are found, and writes
  `target/orno-release-notes/<tag>.md` instead of overwriting
  `CHANGELOG.md`. `commit-digest` asks for `git shortlog -sn HEAD`, which
  works without a terminal.
- The self-review dogfood pipeline diffs against the PR's base commit from
  the event payload, so a re-run after merge reviews the PR's own change
  instead of an empty diff.
- The dogfood workflow skips the review when the PR has no changes against
  its base, rather than posting a `VERDICT: PASS` for nothing.
- Large PR diffs are capped at 60 000 bytes (generated `Cargo.lock` and
  `*.ndjson` left out) with an explicit truncation marker, so the review
  degrades to a partial one instead of exceeding the token budget.
- The dogfood verdict check strips markdown decoration around the last
  line, so `## VERDICT: PASS` or `**VERDICT: PASS**` counts as a pass.
- Agent nodes that hit `max_iterations`, a token or tool-call budget, or a
  terminal tool denial finish with the typed `iteration_limit_exceeded`,
  `budget_exceeded` or `tool_denied` failure. Before, every agent error
  surfaced as `executor_error`.
- HTTP errors from non-streaming LLM calls map to `auth_failed`,
  `rate_limited`, `model_not_found` or `api_error` by status code instead
  of a generic failure. The `transport` failure text is redacted and
  capped like `body_excerpt`.
- Ollama requests no longer 404 on `/v1/api/chat`, and Ollama tool calls
  are kept when the model reports `done_reason: stop`.
- Stdio MCP servers and their children are killed as a process group on
  shutdown and on error paths instead of being left orphaned. A server that
  exits mid-run stays unreaped until its group is killed at shutdown, so the
  kill cannot reach an unrelated process that reused its pid. On shutdown a
  server gets 1 s to exit after its stdin closes and 1 s after `SIGTERM`.
  Commands and the `Bash` tool follow the same order: the process group
  is killed before the leader is reaped.
- On FreeBSD, DragonFly and NetBSD, a symlink refused at open is a
  `Denied` tool error, as on Linux and macOS, not an I/O error.
- Excerpts (`stderr_tail`, `body_excerpt`) never exceed the byte cap; the
  `…` marker now counts against it.
- A command killed by a signal no longer logs a spurious
  `exit_code is not an integer` warning.
- Two JSON keys that redact to the same text keep both entries (`***`,
  `***#2`) instead of one overwriting the other.
- The missing-`usage` warning fires whenever any budget in the agent's
  chain caps tokens, not only the agent's own `max_total_tokens`.

## 0.3.0 - 2026-11-15

### Security

- Redaction runs before truncation for node stderr/stdout tails and agent
  tool output, so a secret cut by the size cap no longer leaks its tail.
- The redactor also matches uppercase hex, unpadded base64, base64 of a
  secret embedded at byte offset 1 or 2, percent-encoded and JSON-escaped
  forms, and each long line of a multi-line secret; `redact_json` redacts
  object keys too.
- Provider API keys read from the process env (`OPENAI_API_KEY`, ...) are
  redacted for the providers a pipeline uses, even when not declared under
  `secrets:`.
- `--record-bundle` scrubs every literal MCP `env` value, `headers` value
  and `auth` token/password, not only HTTP bearer tokens.
- `{{ secrets.* }}` / `{{ env.* }}` in `mcp_servers` (url, command, env,
  headers, auth) are now rendered; before, the template text was sent
  literally. A name listed in both `pass_env` and `secrets` fails
  validation, and the `self-review` example moves `GH_TOKEN` to `secrets:`.
- Dotenv parse errors and `-e` errors no longer echo the offending line,
  and `Debug` output of MCP auth, `env` and `headers` config hides values.
- `Read` / `Write` / `Edit` no longer follow a symlinked directory out
  of the root when the target does not exist yet (`link/new.txt` with
  `link -> /elsewhere`), and relative paths resolve against the root
  instead of the process cwd.

### Added

- Optional per-server `call_timeout_secs` on `mcp_servers` entries
  (default 30).
- Each LLM request attempt is cut off after 5 minutes and surfaces as a
  transport failure; a timed-out attempt is not retried.
- A shell node that hits its `timeout:` keeps the output it captured:
  `failure.stderr_tail` on the `timed_out` failure shows what it printed
  last.

### Changed

- **Breaking:** the bundle and tape format is version 2. A bundle or
  tape entry is `{key, seq, outcome}` instead of carrying the full
  request, so files no longer grow quadratically with the conversation,
  and a bundle gains a `run_inputs` line. `orno replay` refuses version 1
  bundles and names both versions; re-record them. The reader also
  insists on the header first, the trailer last, and exactly one
  `pipeline_yaml` and `run_inputs`.
- A missing provider API key is reported as a configuration error that
  names the env var to set, instead of `AuthFailed`.
- A recoverable tool failure (missing file, non-UTF-8 content, Bash or
  WebFetch timeout, `Edit` with no or several matches, MCP `isError: true`)
  is fed back to the model as an `error: ...` tool result and the loop
  continues; a Bash timeout includes the partial output. Jail and policy
  denials and internal failures still terminate the run.
- `max_total_tokens` and `max_tool_calls` now cover the whole subagent
  tree: grandchild spend counts against the root, and a child's tool
  calls count against each ancestor. Iterations stay per loop.
- **Breaking (wire):** `schema_version` is now `4`.
  `node_output_truncated.captured_bytes` is renamed `total_bytes`
  (it always held the total the child wrote), and `Event::BudgetExceeded`
  stays removed; see `docs/reference/events.md`.
- **Breaking:** an agent that lists `Bash` together with a non-empty
  `allowed_domains` or `roots` now fails validation, because a shell
  escapes both limits. Add `unconfined_shell: true` to the agent's
  policy to accept that (the `commit-digest` and `flaky-test-triage`
  examples do).
- **Breaking:** unknown keys in a pipeline file are rejected with the key
  and node id in the error (a typo like `need:` or
  `blocked_domain:` used to be dropped silently). The JSON schema now
  sets `additionalProperties: false`.
- **Breaking:** node ids must match `[A-Za-z_][A-Za-z0-9_]*`, so
  `nodes.<id>` is writable in templates. `timeout: 0` and an empty shell
  `command` are rejected.
- **Breaking:** `orno run`, `plan` and `replay` run the full validation
  that only `orno validate` ran before (undeclared agents, unknown tools,
  zero budgets, effect gates) and report every error at once, so a run
  fails before its first node starts. `orno plan` exits non-zero on an
  undeclared agent instead of printing a node for it.
- Validation also compiles every template and checks that
  `nodes.<id>` reads name a transitive `needs:` ancestor. Dependency
  cycles are reported as `InvalidGraph` everywhere.
- `policy.roots` entries and shell-node `env:` values are rendered
  through the template engine, so `{{ vars.* }}` / `{{ env.* }}` work
  there.
- `orno run` emits `run_finished { ok: false }` when the DAG walker or
  the `vars:` render fails before the first node, and engine errors no
  longer skip MCP shutdown or tape flushing.
- Ready nodes run in YAML source order among ties, as documented. The
  walker used to pick the most recently unblocked node first, so `a`, `b`,
  `c` (needs `a`) ran `a`, `c`, `b`.
- `LlmRequest.provider`, `model`, `prompt` and `system` are `Arc<str>`, and
  `LlmRequest::from_prompt` takes only provider, model and prompt. The
  serialized request, and so the tape key, is unchanged.
- `expand_mcp_wildcards` returns `()` instead of a `Result` that could not
  fail.
- `ReplayMcpStubHandler` moves from `tool::mcp_handler` to `tool::replay`
  (still exported from `orno_core::tool`).
- The `docs` CI job builds rustdoc with `-D warnings`.

### Fixed

- A secret in a prompt, a tool argument or a tool result no longer makes
  `orno replay` miss the tape: entries are keyed on the request with
  secrets masked, which is the form replay can rebuild.
- Identical requests issued concurrently replay in call order; each
  entry carries a per-key sequence number taken when the call started.
- `--record-bundle` writes to a temporary file and renames it into place,
  so a failed run leaves no partial bundle; a truncated bundle is
  rejected instead of replayed with a warning.
- `orno replay` works for pipelines that read `env.*` or `secrets.*` in
  `vars` or in node templates: the bundle records the rendered `vars`,
  the `env` values (redacted) and the secret names with masked values.
- A replayed tool error keeps its class: a recoverable failure stays
  recoverable with the same kind, and terminal errors stay terminal.
- A tool-call turn keeps the text the model wrote beside the call, and a
  404 only means "model not found" when the body mentions the model, so
  a wrong `OLLAMA_HOST` shows up as an API error.
- MCP call excerpts and `llm_request_failed` body excerpts are redacted
  before truncation.
- History eviction no longer leaves a `ToolResult` without its tool call
  (providers answered 400); it drops whole turns once per turn, off a
  running byte total instead of re-summing the history.
- A subagent's `system` and `policy.roots` templates are rendered with the
  parent node's context, and a rendered root outside the parent's roots
  is rejected.
- `..` in `policy.roots` is rejected, so `/work/../etc` no longer passes
  the subagent roots check against `/work`.
- A templated MCP server `url` is now validated (http/https, loopback-only
  plain http, blocked IPs) after rendering, right before the server is
  spawned; load-time validation only sees the template text.
- A tape or bundle flush failure no longer leaks MCP child processes or
  hides the engine error; the bundle records the pipeline text loaded at
  startup instead of re-reading the file.
- `Read`, `Write` and `Edit` reject FIFOs, devices and directories
  instead of hanging, and run their file I/O off the async workers.
- `Write` and `Edit` keep the target's permissions (a 0755 script stays
  0755).
- `Read` decodes invalid UTF-8 lossily for files of every size.
- Shell nodes and `Bash` run in their own process group and SIGKILL it on
  exit, timeout or cancellation, so a background grandchild neither hangs
  the node on the inherited pipes nor outlives a timeout.
- Capped shell and `Bash` output no longer collapses to empty when it
  ends in stray UTF-8 continuation bytes.
- `orno replay` keeps each agent's recorded `allow_mutations` and
  `allow_network`, so recorded MCP and mutating tool calls replay instead
  of being denied and missing the next LLM entry. Replay still runs
  nothing live: tool calls answer from the tape.
- `examples/mcp-http-demo/bundle.ndjson` is re-recorded with the current
  request shape, and a test replays every bundle under `examples/` so a
  stranded recording fails CI.
- CLI integration tests strip provider API keys from the child env, so a
  `cargo test` without `--features test-transport` fails with a clear
  message instead of calling a live, billed LLM.

### Removed

- `Event::BudgetExceeded` (never emitted; budget breaches surface as
  `NodeFailure::BudgetExceeded` on `node_finished`).
- `AgentError::SubagentDepthExceeded` and `LlmError::NotImplemented`
  (never constructed).
- The uncompiled `orno_core::config` module.
- Unused public items: `Context::merge`, `Context::empty`,
  `ContextConflict`, `orno_core::telemetry` (`run_span`),
  `SubagentHandler::child_agent_name`, `impl Clone for Redactor`,
  `AgentError::UnsupportedYet`, `NodeError::UnsupportedYet`,
  `NodeError::UnknownKind` and `McpError::{ServerCrashed, ShutdownTimeout,
  UnknownTool}`. `DagWalker::is_done` and `statuses` are test-only. The
  `hex` dependency is gone.

### Fixed

- MCP stdio servers' stderr no longer leaks into orno's stderr; it is
  logged at debug level.
- MCP tool calls with non-object arguments now fail instead of running
  with none, image/audio-only results yield a placeholder instead of an
  empty string, and a repeated `initialize` returns the cached tools.

### Security

- A call to `subagent.<name>` is now checked against `allowed_tools`
  like every other tool; an unlisted subagent used to dispatch.
- `WebFetch` receives the calling agent's `allowed_domains` /
  `blocked_domains` on every call. Redirect hops were checked against
  empty lists, so an open redirect on an allowlisted host could reach
  any domain.
- `WebFetch` resolves names through a guard that drops blocked
  addresses at connect time (closing the DNS-rebinding window between
  the check and the dial) and ignores `HTTP(S)_PROXY`.
- The blocked-address list now covers `0.0.0.0/8`, `192.0.0.0/24`,
  `198.18.0.0/15`, multicast and `240.0.0.0/4` for IPv4, and `::`,
  multicast, documentation, NAT64, 6to4 and Teredo for IPv6, and
  bracketed IPv6 literals are recognized.
- `blocked_domains` and `allowed_domains` matching ignores case and a
  trailing dot, so `evil.com.` no longer slips past `evil.com`.
- The network gate scans tool arguments recursively for http(s) URLs in
  any case, not just top-level strings starting with lowercase `http`.
- Bump `rmcp` to 3.10 (fixes RUSTSEC-2026-0462, unbounded response
  buffering in the streamable HTTP client).

## 0.2.0 - 2026-05-03

### Security

- **SSRF defense in `WebFetchHandler` redirect handling.** The previous
  redirect path used `reqwest`'s built-in follower, which checks the
  initial host against `allowed_domains` / `blocked_domains` /
  private-IP rules but lets the followed hops escape that gate. A
  malicious public host could `302` to `http://169.254.169.254/`
  (cloud metadata) or to an internal hostname and the request would
  proceed. The handler now sets `Policy::none()` and runs the redirect
  loop manually: each hop re-resolves the host through the bounded
  blocking DNS path, re-checks every IP against the private-block list,
  and re-validates the host against the agent's domain policy. DNS is
  capped at 5 s via `tokio::time::timeout` over `spawn_blocking` and
  fails closed.
- **Bash `cwd` now requires a configured jail.** Previously, agents
  with an empty `roots` list could pass an arbitrary `cwd:` to the
  Bash tool and execute commands rooted anywhere on the filesystem.
  The handler now denies `cwd` outright when `roots` is empty so a
  pipeline cannot accidentally hand a bash node unrestricted reach.
  Pipelines that want a working directory must declare a `roots`
  list; cwd is then validated against those roots.
- **Bundle integrity: post-trailer content rejected.** `read_bundle`
  used to verify the BLAKE3 trailer and stop, but additional bytes
  appended *after* the trailer were silently consumed without error.
  An attacker who could append to a record bundle (e.g., shared
  storage with append-but-not-overwrite ACLs) could thus inject extra
  recorded turns that replay would treat as legitimate. The new
  `BundleError::ExtraContentAfterTrailer { line_count }` variant
  surfaces any post-trailer bytes and aborts the read.

### Bug fixes

- Bash node no longer denied when `allowed_domains` is configured but
  `allow_network` is `true`. The `MutationsAndNetwork` policy arm
  previously forced `allowed_domains` to imply network-required, even
  for tools (like Bash) whose effects don't traverse the network at
  all.
- LoopAgent: `declared_tools` is now stored as `Arc<Vec<OrnoChatTool>>`
  and shared by reference across iterations rather than deep-cloned
  every turn. Cuts a per-iteration allocation that grew with the tool
  count.
- LoopAgent: `Arc::make_mut` invariant on the message history is now
  covered by a regression test (`RetainingTransport`) that retains an
  `Arc::clone` of the request and asserts the loop's copy-on-write
  path produces a fresh allocation, guarding against a future refactor
  that accidentally aliases storage with an external retainer.
- `wire_name_from_yaml` (formerly `LoopAgent::to_wire_name`) is now a
  public free function in `agent::loop_agent`, removing the duplicate
  `yaml_to_wire_name` helper from the replay command.
- `LlmRequest::with_tools(...)` builder added to centralize the
  `Arc<Vec<OrnoChatTool>>` wrap-and-replace pattern across the seven
  call sites that previously inlined it.
- Tracing parity: `ReadHandler::invoke` and `DenyShellExecutor::execute`
  now carry `#[instrument]` attributes matching the rest of the tool /
  executor seams.
- `install.sh`: corrected sha256 sidecar URL derivation. Previous
  versions appended `.sha256` to the archive URL, producing
  `<bin>-<version>-<target>.tar.gz.sha256`, but
  `taiki-e/upload-rust-binary-action` publishes the sidecar with the
  archive extension *replaced* (`<bin>-<version>-<target>.sha256`),
  so v0.1.1 installs failed with a 404 on the checksum download.
  Action consumers pinned to v0.1.1 had to set `ORNO_SKIP_SHA256=1`
  as a workaround; that workaround is no longer required at v0.2.0.
- Regenerated `schemas/pipeline.schema.json` to include `roots`,
  `max_message_history_bytes`, and `max_tool_output_bytes` on
  `AgentPolicy`. These three fields landed in 0.1.1 but the regenerated
  schema was not committed, so IDE yaml-language-server users saw
  stale autocomplete for one release.

### Other changes

- CI `install-smoke` now enforces a schema drift gate (`orno schema`
  must match the checked-in `schemas/pipeline.schema.json`) and validates
  every `examples/*/pipeline.yaml` rather than only `hello`.
- New CI `dogfood` job runs `examples/hello/pipeline.yaml` end-to-end
  through the binary using `ORNO_TEST_LLM_TRANSPORT=dummy`, asserting a
  `run_finished` event with `ok: true`. Closes the gap between
  "validates" and "actually runs" for the user-facing `orno run` path.
- Replay-bundle golden test (`crates/orno-cli/tests/replay_goldens.rs`)
  pins `orno replay tests/bundles/hello.ndjson` to an `insta` YAML
  snapshot of the redacted event stream. The committed bundle is the
  immutable input; a snapshot diff signals one of three drifts that
  the existing fresh-record-every-test integration tests cannot catch:
  bundle reader/writer format change, `EventEnvelope` shape change, or
  engine ordering drift. Regenerate via `cargo insta accept` only after
  confirming the diff is intentional.
- New `examples/self-review/` pipeline (rubric + YAML + README) plus a
  `dogfood-self-review` CI workflow that runs orno against every internal
  PR. The reviewer agent is single-shot Claude Sonnet 4.5 via OpenRouter,
  Read-only, with mutations and network denied at the policy level and
  `roots` jailed to the PR-head checkout. Two-checkout pattern (trusted
  master + PR head) prevents a malicious PR from rewriting either the
  pipeline YAML or the rubric; the orno binary itself is installed from
  the pinned `DoctorMozg/orno@v0.2.0` release tag, never built from the
  PR commit. Forks are excluded by an explicit `if:` guard. The verdict
  step parses `VERDICT: PASS` / `VERDICT: FAIL` from the produced
  `.orno-self-review.md` and gates the PR check accordingly.
- `dogfood-self-review` workflow gained a bootstrap-detection step:
  if `examples/self-review/pipeline.yaml` is not yet on master, the
  job emits a `::notice::` and short-circuits to a green check
  instead of failing. Activates automatically once the file lands on
  master.

## 0.1.1 - 2026-04-28

### Breaking changes

- **`roots` field required for file tools** (`Read`, `Write`, `Edit`). Any pipeline agent that
  uses these tools must now declare a `roots:` list in its `AgentPolicy`. Agents that omit
  `roots:` will receive a `ToolError::Denied` on every file-tool call. Migration:
  add `roots: ["/path/to/project"]` to the agent's policy block in your YAML.

- **`ORNO_TEST_LLM_TRANSPORT` env var gated behind `test-transport` feature**. The escape hatch
  that allowed tests to inject a scripted transport via the environment variable is now only
  compiled when `--features test-transport` is passed to `cargo`. CLI integration tests that
  rely on this mechanism must add `--all-features` to their `cargo test` invocation.

### Security fixes

- Hardened CI distribution surface against supply-chain RCE in GitHub Actions (`action.yml`,
  `release.yml`): pinned third-party actions to full commit SHAs, added `permissions: {}` floor,
  scoped `contents: write` to the single job that needs it.
- Closed SSRF allowlist gaps in `WebFetchHandler`: added IPv4 CGNAT (100.64.0.0/10), link-local
  (169.254.0.0/16), and documentation ranges to the block list; fixed redirect policy to re-check
  the literal-IP block list on every hop so a permitted host cannot redirect to a loopback address.
- Bash tool environment isolation: cleared `LD_PRELOAD`, `LD_LIBRARY_PATH`, `DYLD_INSERT_LIBRARIES`,
  `DYLD_LIBRARY_PATH`, and `PYTHONPATH` before exec to prevent library-injection attacks.
- Path jail (`jail_path`) enforced on all file tools; symlink traversal outside the jail now
  returns `ToolError::Denied`.
- Write and Edit tools now use `NamedTempFile` + atomic rename instead of direct `fs::write` to
  prevent partial-write corruption and toctou races.
- Tape file creation now uses `O_EXCL` (`create_new(true)`) and `mode(0o600)` on Unix so stale
  tapes cannot be silently overwritten and tape contents are not world-readable.
- Redactor upgraded to Aho-Corasick (`LeftmostLongest`) for O(N) multi-pattern secret scrubbing;
  replaces the previous sequential per-secret `replace` loop.
- Replay deserialization now uses per-key `VecDeque` for correct FIFO ordering when the same tool
  is called multiple times in a recorded session.
- WebFetch body now streamed in chunks up to 1 MiB cap; previously `response.bytes().await`
  allocated the full body before truncation, allowing a malicious server to OOM the process.

### Bug fixes

- Pipeline `vars` are now pre-rendered against the `{ env, secrets }` namespace at engine
  entry, so a pattern like `vars.tag: "{{ env.RELEASE_TAG }}"` resolves to the env value
  before any node is dispatched. Previously the literal template source was substituted
  verbatim by the single-pass downstream renderer, breaking shell args of the form
  `["{{ vars.prev }}..{{ vars.curr }}"]`. Cross-var references (`vars.b: "{{ vars.a }}"`)
  remain unsupported in v0.1.x — the render context exposes only `env` and `secrets`.

### Other changes

- `AgentPolicy.max_message_history_bytes` (default 4 MiB) bounds per-agent conversation history;
  the oldest messages are evicted when the cap is exceeded, keeping at least the most recent two.
- `LoopAgentRequest` fields `initial_prompt`, `system`, `provider`, `model` changed to `Arc<str>`
  to eliminate per-iteration `String` clones on the hot path.
- Template engine LRU cache capacity fixed: now correctly removes evicted templates from the
  MiniJinja `Environment` (was using `put` instead of `push`, leaking compiled templates).
- Generic `TapeWriter<T>` / `TapeReader<T>` NDJSON tape abstraction added to `orno_core::util`;
  existing LLM and tool tape layers still use their own I/O (migration deferred).
- `orno-cli`'s `run.rs` split into `run/mod.rs`, `run/agent.rs`, `run/secrets.rs`,
  `run/transport.rs` for maintainability.

## 0.1.0

- Initial release.
