# Changelog

All notable changes to orno are recorded here. Each release lists
one line per change under Features, Improvements, Changes, Fixes and Breaking
changes, with a link to its PR or commit.
The project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Improvements

- Git commands start without forking the host process on Unix, which took up to half a second in a large host. ([#98](https://github.com/DoctorMozg/orno/pull/98), [SGO-219](https://linear.app/sgonai/issue/SGO-219))

### Fixes

- `ctx.merge` no longer asks to upgrade Git when another process briefly holds the new hook file open. ([#99](https://github.com/DoctorMozg/orno/pull/99), [SGO-219](https://linear.app/sgonai/issue/SGO-219))

## 3.0.0 - 2026-12-24

Upgrading from 2.x: [How to upgrade from 2.3 to 3.0](docs/how-to/upgrade-to-3.md).

### Features

- Universal format-2 recordings across CLI, Python and Node.js (`--record`, `--replay`, `--resume`, `workflow` identity and structured request matching): any host can record a run and any other host can replay it strictly offline or resume it live from the first miss. ([#96](https://github.com/DoctorMozg/orno/pull/96), [SGO-195](https://linear.app/sgonai/issue/SGO-195))
- Deferred MCP server activation on `--resume`: all-hit and non-agent-miss resumes start zero MCP servers, initializing referenced servers lazily on the first live agent call after a miss under a single shared teardown deadline. ([#96](https://github.com/DoctorMozg/orno/pull/96), [SGO-195](https://linear.app/sgonai/issue/SGO-195))
- Python and Node.js SDK `record`, `replay` and `resume` options, `Ready.env` binding into plan and run contexts, and typed pre-start refusal details (`RefusalKind`, `RefusalErrorDetails`). ([#96](https://github.com/DoctorMozg/orno/pull/96), [SGO-195](https://linear.app/sgonai/issue/SGO-195))
- Schema-driven generated SDK types, explicit workspace providers and typed Rust custom executors with deadlines and limits. ([#89](https://github.com/DoctorMozg/orno/pull/89), [#95](https://github.com/DoctorMozg/orno/pull/95), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- Agent `history` and `transcript`: a call continues an earlier conversation from `AgentRequest.history` and returns the messages it added in `AgentRun.transcript`. JS agent calls take a `history` option and resolve with `transcript`. See [Carry history across calls](docs/how-to/embed-orno-core.md#carry-history-across-calls). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `LoopHooks` on `LoopAgent` (`before_llm_call`, `before_dispatch`, `after_result`), awaited for the root agent and every subagent. A subagent's `HookAbort` takes effect when root dispatch receives it. See [Gate the loop with hooks](docs/how-to/embed-orno-core.md#gate-the-loop-with-hooks). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK loop hooks gate model calls, tool dispatch and tool results through Python `hooks=` and npm `hooks`. Hook aborts normally return `executor_error` and can return `privacy_blocked` under settlement privacy rules. ([#71](https://github.com/DoctorMozg/orno/pull/71))
- Embedder cancellation through `cancel_pair`, `CancelHandle` and `AgentRequest.cancel`. A cancelled call closes its open tool calls with `INTERRUPTED_TOOL_RESULT`, so `history` plus `transcript` resumes it. See [Cancel and resume](docs/how-to/embed-orno-core.md#cancel-and-resume). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `orno-core` cargo features `script`, `mcp`, `mcp-auth` and `sandbox`, all on by default. See [Pick cargo features](docs/how-to/embed-orno-core.md#pick-cargo-features). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `LlmTransport::stream` and `StreamObserver`: model text deltas reach the observer set on `AgentRequest.stream`. The default `stream` calls `complete`. See [Stream text deltas](docs/how-to/embed-orno-core.md#stream-text-deltas). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Provider blocks orno does not model, such as Anthropic's `server_tool_use`, are kept as `RawBlock` (`raw` on `OrnoChatMessage::Assistant` and `OrnoChatMessage::ToolCalls`, `LlmResponse.raw_blocks`) and sent back on requests to the same provider. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Images in user messages and tool results: `ImagePart` on `OrnoChatMessage::User` and `OrnoChatMessage::ToolResult`, and `ToolOutput.images` from `ToolHandler::invoke_output`. See [Keep raw blocks and send images](docs/how-to/embed-orno-core.md#keep-raw-blocks-and-send-images). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `prompt_cache` with the `anthropic` provider marks explicit cache breakpoints after the tool definitions and after the system prompt. See [Prompt caching](docs/reference/middleware.md#prompt-caching). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK types for `history` and `transcript` (Python `ChatMessage`), and the `examples/multi-turn` pipeline. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK transcript types declare `raw` (`RawBlock`) on assistant and tool_calls messages (Python `RawBlock`, npm `RawBlock`). ([#68](https://github.com/DoctorMozg/orno/pull/68))
- Per-call cancellation controls for SDK agents through Python task cancellation and the npm `signal` option. ([#69](https://github.com/DoctorMozg/orno/pull/69))
- Streamed text deltas on SDK agent calls via Python `on_delta` and npm `onDelta`, with secret redaction across chunk boundaries. ([#70](https://github.com/DoctorMozg/orno/pull/70))
- SDK worker `ready` frame lists `capabilities`. npm rejects a live per-call `signal` with `OrnoError` kind `protocol` if the worker lacks `cancel`. ([#69](https://github.com/DoctorMozg/orno/pull/69))
- `price.cache_write_usd_per_mtok` and `price.cache_write_1h_usd_per_mtok` price cache writes. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `run_finished.usage` carries the run's token and cost totals. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK `RunResult.usage`, and `spend` in the error details of a failed run. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `worker_info()` (Python) and `workerInfo()` (npm), and the SDK version as `orno.__version__` (Python) and `version` (npm). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `run_started.orno_version`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `llm_request_started.effort`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK run options `max_parallel`, `excerpt_bytes` and `max_node_output_bytes` (`maxParallel`, `excerptBytes`, `maxNodeOutputBytes` in npm). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Plan-level `mcp_defaults` with `call_timeout_secs` for servers that set none. See [mcp_defaults](docs/reference/pipeline-js.md#mcp_defaults). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Per-server MCP `effect`: `read_only`, `network`, `mutations` or `mutations_and_network` (default). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Read-only roots: `policy.roots` entries `{ path, mode: "ro" | "rw" }`. See [Root modes](docs/reference/tools.md#root-modes). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `policy.search` (`hidden`, `respect_ignore`) controls how `Grep` and `Glob` walk the roots. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `policy.bash_env` (`set`, `pass`) sets the `Bash` environment. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `retry` at plan level and per agent: `max_attempts`, `base_delay_ms`, `max_delay_ms`. See [retry](docs/reference/pipeline-js.md#retry). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `policy.max_output_tokens` caps the tokens per response. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `cmd.<name>` tools: a command with a `tool` block is offered to agents. See [`cmd.<name>`](docs/reference/tools.md#cmdname). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `callback.<name>` tools from `callback_tools`, served by SDK callbacks. See [`callback.<name>`](docs/reference/tools.md#callbackname). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `FakeLlm` offline test helper in `orno.testing` (Python) and `@doctormozg/orno/testing` (npm). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Python source distribution (sdist) on PyPI. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `mcp-auth` cargo feature: rmcp OAuth client credentials for http MCP servers, on by default. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `RmcpClient::from_pipes` for MCP servers the host spawns. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `RmcpClient::with_call_timeout` and `RmcpClient::with_startup_timeout`, where `None` switches the timeout off. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `GenAiTransportOptions` (`env_key_fallback`, `top_level_cache_marker`) and `GenAiTransport::from_providers_with_options`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `on_tool_denied: "feedback"` returns fixable tool denials to the model instead of failing the call. ([#64](https://github.com/DoctorMozg/orno/pull/64))
- `on_unknown_tool: "feedback"` answers calls to tools missing from `allowed_tools` instead of failing the call. ([#64](https://github.com/DoctorMozg/orno/pull/64))
- `max_output_corrections` sets how many corrections an `output_schema` agent gets (default 2). ([#64](https://github.com/DoctorMozg/orno/pull/64))
- `on_iteration_limit: "wrap_up"` tells the model before its last turn to answer with what it has. ([#64](https://github.com/DoctorMozg/orno/pull/64))

### Improvements

- Dedicated `test-cross-host` CI job covering all 9 directed `(cli, python, node)` host pairs across `replay` and `resume` (18 scenarios), 9 combined-tape strict replays and forced-cleanup watchdog checks. ([#96](https://github.com/DoctorMozg/orno/pull/96), [SGO-195](https://linear.app/sgonai/issue/SGO-195))
- Indexed replay fallback queues and bounded `Glob` path retention (first 2,000 paths in lexical order). ([#87](https://github.com/DoctorMozg/orno/pull/87), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- Isolated Python wheel build directories per build target and optional transcript guards in the multi-turn example. ([#88](https://github.com/DoctorMozg/orno/pull/88), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- SDK worker timeouts report the `phase` (`handshake` or `run`) and the real deadline. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Callback exceptions keep their type and traceback. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- A call to an unknown agent or command name lists the declared ones. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- LLM retries honor `retry-after`, in seconds or as an HTTP date, capped by `retry.max_delay_ms`. See [LLM retries](docs/reference/errors.md#llm-retries). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Docs: the capability probe, JSON Schema handling and the `tool_choice` rationale. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `no-default-features` CI job: checks, lints and tests `orno-core` with no default features, and checks each feature on its own. ([#67](https://github.com/DoctorMozg/orno/pull/67))

### Changes

- Dependencies updated (`rmcp` 3.16.0, `jsonschema` 0.66.1, `process-wrap` 11.1.0, `futures-core` 0.3.34, `actions/setup-python` 7, `softprops/action-gh-release` 3.0.6) and self-review workflow skipped on Dependabot PRs. ([#77](https://github.com/DoctorMozg/orno/pull/77), [#78](https://github.com/DoctorMozg/orno/pull/78), [#79](https://github.com/DoctorMozg/orno/pull/79), [#80](https://github.com/DoctorMozg/orno/pull/80), [#81](https://github.com/DoctorMozg/orno/pull/81), [#90](https://github.com/DoctorMozg/orno/pull/90), [#91](https://github.com/DoctorMozg/orno/pull/91), [#92](https://github.com/DoctorMozg/orno/pull/92), [#93](https://github.com/DoctorMozg/orno/pull/93), [#94](https://github.com/DoctorMozg/orno/pull/94))
- `AgentRequest.cancel` interrupts a pending root `LoopHooks` callback. A ready hook answer takes precedence, and cancellation prevents further tool dispatch or `Respond` acceptance. ([#71](https://github.com/DoctorMozg/orno/pull/71))
- Completions and the models probe use the named Anthropic API-version constants `ANTHROPIC_API_VERSION` and `ANTHROPIC_MODELS_API_VERSION`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- The default LLM retry budget is 3 requests in total (`retry.max_attempts: 3` counts the first try), and 2.x made up to 4 (1 + 3 retries). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- SDK callback results must be plain JSON in both SDKs, and other values (`Date` or `toJSON` objects in npm, `NaN`, cycles) are reported as `tool_reported`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- The GitHub Action installs the release its own ref carries when `version` is omitted, not the latest release. ([#73](https://github.com/DoctorMozg/orno/pull/73))
- 3.x releases are not marked Latest on GitHub, so `install.sh` without `ORNO_VERSION` and 2.x action refs without `version` install 2.x. ([#73](https://github.com/DoctorMozg/orno/pull/73))
- The GitHub release body is the version's changelog section. ([#73](https://github.com/DoctorMozg/orno/pull/73))
- README banner and animated GIFs restyled to the SGON brand, with a new orno mark and a light and dark banner. ([#66](https://github.com/DoctorMozg/orno/pull/66))
- Relicense from AGPL-3.0-only to MIT and drop the commercial license and CLA ([#82](https://github.com/DoctorMozg/orno/pull/82))

### Fixes

- All provider text blocks are joined in order across complete and streamed replies instead of keeping only the first block. ([#84](https://github.com/DoctorMozg/orno/pull/84), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- Parent replay request hashes include every reachable subagent declaration in stable order. ([#85](https://github.com/DoctorMozg/orno/pull/85), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- Python SDK start-frame writes share the run deadline, and both SDKs copy usage totals before invoking `on_event` callbacks. ([#86](https://github.com/DoctorMozg/orno/pull/86), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- QuickJS VM execution and tape I/O run off Tokio workers, read-only workspace command confinement and Git worktree publication recovery are hardened, SDK worker settlement and teardown are atomic, and redacted MCP protocol diagnostics are preserved. ([#89](https://github.com/DoctorMozg/orno/pull/89), [#95](https://github.com/DoctorMozg/orno/pull/95), [SGO-7](https://linear.app/sgonai/issue/SGO-7))
- HTTP 529 and other 5xx responses were not retried. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `WebFetch` connect-time DNS refusals are reported as `tool_denied` with `blocked_address` instead of `executor_error`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Secrets-map values are redacted from provider error bodies in `LlmError` and `AgentError` text. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `serde`, `serde_core` and `serde_derive` 1.0.230 replace the yanked 1.0.229. ([#72](https://github.com/DoctorMozg/orno/pull/72))
- `Read` on a directory is a recoverable `invalid_data` error the model can act on, instead of a denial that failed the node. FIFOs and devices are still denied. ([#83](https://github.com/DoctorMozg/orno/pull/83))

### Breaking changes

- Recordings use format version 2 (`host`, `workflow`, optional `script`, ordered event and call positions); format-1 recordings are refused by `replay` and `--resume`. ([#96](https://github.com/DoctorMozg/orno/pull/96), [SGO-195](https://linear.app/sgonai/issue/SGO-195))
- Minimum supported Rust version is 1.98.1, up from 1.95. ([#69](https://github.com/DoctorMozg/orno/pull/69))
- SDK `secrets` takes a name-to-value map instead of a list of names, in Python and npm. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Python `AgentEffort` and the `orno.d.ts` type of the same name are renamed to `Effort`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `AgentNodeRequest` gained `history`, `deadline`, `workspace` and `controls`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `AgentPolicy.roots` holds `Root` values instead of paths. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `Agent::run` returns `AgentRun { transcript, result }` instead of a `Result`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `AgentRequest` has new fields, including `history`, `cancel` and `stream`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `OrnoChatMessage::User` and `OrnoChatMessage::ToolResult` gained `images`, and `OrnoChatMessage::Assistant` and `OrnoChatMessage::ToolCalls` gained `raw`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `LlmResponse` gained `raw_blocks`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `builtin_handlers` depends on the cargo features: without `sandbox`, a sandboxed `Bash` call is denied even when a `Bwrap` is passed. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- New `AgentError` variants `HookAborted` and `Cancelled`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Event `usage` fields renamed: `prompt_tokens` to `input_tokens`, `completion_tokens` to `output_tokens`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- An MCP `tools/call` timeout returns to the model as a recoverable tool error. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `Grep` and `Glob` no longer apply ignore files above the walk root. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Cache token counts (`cache_read_tokens`, `cache_write_tokens`, `cache_write_1h_tokens`) appear in event `usage` by default, and are omitted under `pii`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- An agent with an `ro` root that lists `Bash` without a `sandbox` fails validation, and such a call is denied with `read_only_root`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `schema_version` 10 on `run_started`, `run_finished`, `llm_request_started`, `llm_response_received` and `tool_call_recorded`. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- MCP OAuth (`oauth_client_secret`, `oauth_private_key_jwt`) needs the `orno-core` feature `mcp-auth`, and `--no-default-features --features mcp` builds refuse such servers. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- 2.x readers cannot read 3.0 recordings and event streams: the usage fields are renamed, and `run_started.orno_version` and `run_finished.usage` are required. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- Sandboxed `Bash` binds an agent's `rw` root writable when it neither contains nor sits inside a `sandbox.ro` or `sandbox.rw` path (2.x bound no roots); to keep a root read-only, declare it `mode: "ro"` in `policy.roots` or list its path under `sandbox.ro`. See [Bubblewrap sandbox](docs/security.md#bubblewrap-sandbox). ([#67](https://github.com/DoctorMozg/orno/pull/67))
- A failing `on_event` callback is logged and no longer aborts the run; set `on_event_error="raise"` (Python) or `onEventError: "raise"` (npm) to abort it as in 2.x. ([#67](https://github.com/DoctorMozg/orno/pull/67))
- `on_parse_error` is replaced by `max_parse_retries` (default 0): `"fail"` is `0`, `"retry_once"` is `1`. Agent request hashes change, so recordings made before 3.0.0 do not replay and need re-recording. ([#64](https://github.com/DoctorMozg/orno/pull/64))

## 2.3.0 - 2026-12-07

### Features

- OAuth client credentials for http MCP servers: `auth` kinds `oauth_client_secret` and `oauth_private_key_jwt` (RS256/384/512, ES256/384). ([#55](https://github.com/DoctorMozg/orno/pull/55))
- `prompt_cache` middleware for Anthropic models, direct or through OpenRouter, with an optional `1h` TTL. See [Prompt caching](docs/reference/middleware.md#prompt-caching). ([#52](https://github.com/DoctorMozg/orno/pull/52))
- `price.cache_read_usd_per_mtok` prices cache reads and counts them toward `max_total_tokens` at the cache-to-input price ratio. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- Agents with `output_schema` keep their last iteration and last tool call for `Respond`. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- Static `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl` builds; `install.sh` picks them for v2.3.0 and later. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- PyPI wheels for Linux x64 and ARM64 (`manylinux_2_17`, `musllinux_1_2`). ([#53](https://github.com/DoctorMozg/orno/pull/53))
- npm package `@doctormozg/orno-linux-arm64`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `py3-none-any` Python wheel that uses an `orno` binary from `PATH`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `startup_timeout_secs` on `mcp_servers` entries (default 30). ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `reason_code` and `terminal` on `tool_denied` events, and exactly one `tool_denied` event per refusal (`schema_version: 9`). ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `reason_code` on the `tool_denied` node failure and `OrnoError`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `node_id` on every call rejection a script sees. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `orno schema --events` and `schemas/events.schema.json`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Generated SDK event types: `KnownEvent`, `is_event` (Python), `isEvent` and `EVENT_TYPES` (npm). ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Python SDK exports `AgentEffort`. ([#53](https://github.com/DoctorMozg/orno/pull/53))

### Improvements

- `context_budget` scales its byte estimate by the input tokens the provider reports. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- `context_budget` evicts old turns in a batch down to three quarters of the input budget. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- MCP `tools/call` timeout error names `call_timeout_secs` and its default. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Docs: exact `tool_denied` reasons, `allowed_tools` default, `context_budget` eviction, cost without `price`, SDK timeouts and cancellation. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Release workflow publishes `orno-core` and `orno` to crates.io through trusted publishing. ([#58](https://github.com/DoctorMozg/orno/pull/58))

### Changes

- npm Linux packages ship the static musl build. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `orno run` starts only MCP servers an agent lists in `allowed_tools`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `orno validate` warns about MCP servers no agent references. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- MCP server startup counts against `budget.timeout_secs`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- The release workflow requires a dated changelog heading; prerelease tags skip the check. ([#53](https://github.com/DoctorMozg/orno/pull/53))

### Fixes

- `serde_json` 1.0.157 for RUSTSEC-2026-0649 and the `RawValue`-from-map validation advisory. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Provider `max_tokens` is set from the remaining token budget only at 16,384 tokens or fewer; larger budgets failed with HTTP 400. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Provider HTTP error bodies are kept on `LlmError::ApiError` (first 512 bytes) with secrets masked. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Literal credentials in MCP http headers, bearer tokens, basic passwords and credential-named `env` values are redacted. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `orno plan` masks literal credentials. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- `orno validate` warns on literal values in credential-named `env` entries. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- SDKs raise `worker_timeout` on a hung worker (`timeout_secs` / `timeoutSecs`, default budget timeout plus 60 s). ([#53](https://github.com/DoctorMozg/orno/pull/53))
- SDK shutdown escalates from closing stdin to `SIGTERM` and `SIGKILL`; the worker runs in its own session. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Cancelling a Python run during shutdown leaked the worker process. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Pending npm callbacks reject with `AbortError` when the run ends; Python callbacks see task cancellation. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Python wheels carry the license as `.dist-info/licenses/LICENSE`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Reasoning returned with tool calls is sent back on the next turn. See [effort](docs/reference/pipeline-js.md#effort). ([#52](https://github.com/DoctorMozg/orno/pull/52))
- A reply with no text and no tool call is charged against token and cost budgets. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- An `output_schema` agent gets the `Respond` reminder after an empty reply instead of failing. ([#52](https://github.com/DoctorMozg/orno/pull/52))
- The parse error for agents without a schema names `finish_reason`. ([#52](https://github.com/DoctorMozg/orno/pull/52))

### Breaking changes

- A call to a tool missing from `allowed_tools` fails with `tool_denied` (`reason_code: not_listed`) instead of `executor_error`. ([#53](https://github.com/DoctorMozg/orno/pull/53))
- Terminal `WebFetch` URL and redirect refusals fail with `tool_denied` instead of `executor_error`. ([#53](https://github.com/DoctorMozg/orno/pull/53))

## 2.2.0 - 2026-12-07

### Features

- Add five [opt-in middleware controls](docs/reference/middleware.md). Set
  pipeline defaults or override individual controls per agent. Each control is
  off by default. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add `command_filter` middleware, which projects recognized Bash output
  through [command packs](docs/reference/middleware.md#command-filter-packs) for
  Cargo, Git, test runners, compiler and linter diagnostics, builds, and
  infrastructure. The packs retain failure and status evidence. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add `compression` middleware, which shrinks eligible repeated lines and JSON
  array items in model-facing tool results. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add `context_budget` middleware, which reserves completion space, can narrow
  the model-visible tool catalog, and evicts eligible turns to fit a configured
  window. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add `pii` middleware, which applies local rules to redact or block matched
  values at supported boundaries. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add `cache_telemetry` middleware, which exposes supported provider cache
  observations on response events. Billing and budget accounting still use
  normalized provider usage. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add typed [Python and npm SDKs](examples/sdk-pipelines.md) with
  callback-driven pipelines, middleware, native binaries, and async events. ([#49](https://github.com/DoctorMozg/orno/pull/49))
- Add JSON Schema helpers to the JavaScript `orno` module for building
  structured agent output schemas. ([#46](https://github.com/DoctorMozg/orno/pull/46))
- Add per-agent [reasoning effort](docs/reference/pipeline-js.md#effort) on
  supported provider and model combinations. ([#44](https://github.com/DoctorMozg/orno/pull/44))
- Add [`orno draft`](docs/reference/cli.md#orno-draft), which generates and
  validates a JavaScript pipeline before writing it. ([#43](https://github.com/DoctorMozg/orno/pull/43))
- Add `--progress`, which displays call lifecycle progress on stderr for run
  and replay. ([#43](https://github.com/DoctorMozg/orno/pull/43))
- Show JavaScript call phase and label metadata in progress, events, and
  recordings. ([#43](https://github.com/DoctorMozg/orno/pull/43))

### Changes

- Add an [External tools guide](docs/how-to/use-external-tools.md) for tools
  exposed through commands and MCP. ([7d3df94](https://github.com/DoctorMozg/orno/commit/7d3df944a69cdfe26c9d3e7bcd3249f4c58c4662))
- Refresh Rust dependencies and GitHub Actions, including the HTTP client, MCP
  SDK, and process management library. ([#47](https://github.com/DoctorMozg/orno/pull/47))
- Document the [provider usage limits](docs/reference/middleware.md#provider-usage-limits):
  GenAI 0.7.7 usage overflow can undercharge token and cost budgets. ([#48](https://github.com/DoctorMozg/orno/pull/48))
- Add a [benchmark guide](docs/how-to/benchmark-middleware.md) that records
  historical synthetic results, skipped comparators, and unmeasured
  real-provider usage. ([#48](https://github.com/DoctorMozg/orno/pull/48))

## 2.1.0 - 2026-12-05

```js
const wts = await Promise.all(tasks.map((t, i) => ctx.worktree.create({ name: `t${i}` })));
await Promise.all(tasks.map((t, i) => ctx.agent.coder(t, { workspace: wts[i] })));
const merged = await ctx.merge({ into: "orno/integrate", branches: wts, verify: "test" });
```

### Features

- Add a `git` block to the spec `plan()` returns: `repo`, a mandatory
  `max_worktrees`, and `merge_into`, the branch globs a merge may move (`*`
  does not cross `/`). Without it a script has no git calls. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Check in `orno run` that `repo` is inside a git work tree before anything
  starts. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add `ctx.worktree.create({ name, base })`: a worktree on branch
  `orno/<run_id>/<name>` under `.git/orno-worktrees/<run_id>/`, cut from `base`
  (default `HEAD`). Resolves with `{ name, path, branch, base, base_sha }`. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Pick up a worktree an interrupted `ctx.worktree.create` left behind in a
  resumed run. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add a `workspace` option on agent and command calls. An agent call works in
  the worktree: it becomes the first of the agent's `roots`, Bash starts there,
  and sandbox mounts under the old first root move into the worktree. A command
  runs with the worktree as its working directory. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add `ctx.merge({ into, branches, verify, message })`: merges the worktree
  branches into `into` one at a time in a separate staging worktree, runs the
  declared `verify` command after each, and reports each branch as `merged`,
  `conflict` or `verify_failed`. `into` moves only once verify passes, so a
  failed branch never reaches it and the queue goes on. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Commit uncommitted work as `orno: <name>` before `ctx.merge` merges a
  branch. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Require `into` to match `merge_into`, and refuse, never touch, a branch
  checked out anywhere, including your own checkout. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Serialize merges into one branch. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Clean up worktrees at run end: a successful run removes its worktrees, except
  those with uncommitted changes or commits no other branch holds. A failed run
  keeps them all. `run_finished.kept_worktrees` lists what stayed. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add events `worktree_created` and `merge_step`, the `worktrees` budget kind,
  and `run_finished.kept_worktrees`. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add examples `parallel-worktrees` and `pipeline-writer`. ([#42](https://github.com/DoctorMozg/orno/pull/42))

### Changes

- Run Bash started without a `cwd` argument in the agent's first root instead
  of orno's working directory, as the `roots` documentation already said. This
  affects every agent with `roots` and the `Bash` tool. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Reserve `worktree` and `merge` as agent and command names when a spec
  declares `git`. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Set the envelope `schema_version` to `7`. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Keep pipelines written for 2.0.0 running unchanged. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Add the how-tos [Run parallel coders](docs/how-to/run-parallel-coders.md) and
  [Generate a pipeline](docs/how-to/generate-a-pipeline.md). ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Harden orno's own git commands (worktree, auto-commit, merge) so a worktree's
  files never choose a program to run: hooks and fsmonitor are off, embedded
  repositories are not looked into, and the worktree's git directory comes from
  the repository's records rather than a `.git` file an agent can rewrite. The
  `verify` command runs as declared. ([#42](https://github.com/DoctorMozg/orno/pull/42))
- Move sandbox mounts of a bound call, and of the `verify` command, that sit
  under the directory the call would otherwise work in into the worktree, so
  they cannot write your checkout. ([#42](https://github.com/DoctorMozg/orno/pull/42))

## 2.0.0 - 2026-12-04

### Breaking changes

- Remove YAML pipelines; pipelines are JavaScript now. `orno run`, `validate`
  and `plan` take a `.js` / `.mjs` file only, and a YAML file is refused. There
  is no compatibility layer. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Make `-e NAME=...` for a name the script does not declare in
  `export const env` an error, so a typo no longer passes silently. An
  undeclared `--env-file` key logs a warning and is ignored. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Resolve relative sandbox `ro` / `rw` paths against the working directory,
  like `policy.roots` and the command itself, instead of the pipeline file's
  directory. `file()` and imports still resolve against the pipeline file. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Reject an agent `base_url` or an MCP `url` with credentials (`user:pass@`)
  with a validation error. The url is printed by `orno plan` and echoed by
  transport errors, and its userinfo is not a secret handle, so redaction could
  not reach it. Use `auth` or `headers` with `secret()`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Handle SIGTERM like SIGINT: orno emits `run_finished` with
  `failed_nodes: ["<interrupted>"]`, flushes the recording, drains MCP servers,
  and exits 143. Before, the process died without closing the stream. Both
  handlers are installed before MCP servers start, and a second signal during
  the drain kills the MCP process groups and exits at once. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Require both `allow_mutations` and `allow_network` for an `mcp.*` tool in
  `allowed_tools`, matching its `MutationsAndNetwork` effect class. Malformed
  references such as `mcp.srv.` or `mcp.a.b.c` are rejected at load. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Make `max_subagent_depth` count the delegation levels left below an agent. A
  subagent call is allowed while it is at least 1, and each child declares at
  most its parent's value minus 1. Before, the runtime compared it with the
  absolute depth, so a tree reached about half the depth that load validation
  allowed. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Allow one parse-error retry per agent run with `on_parse_error: retry_once`.
  Before, the retry was tracked per tool call id, and providers issue a fresh id
  every turn, so it never ran out. A subagent gets its own retry. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Require WebFetch `timeout_secs` to be between 1 and 600; a value outside the
  range is a terminal `InvalidArgs`. The tool description changed with it, so
  recordings made with WebFetch in `allowed_tools` no longer match on replay.
  Re-record them. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Make the Ollama provider talk to the native `/api/chat` route. The endpoint
  is `http://host:port/`, and a trailing `/v1` on `OLLAMA_HOST` is stripped.
  `OLLAMA_HOST` is read like the `ollama` CLI reads it: an empty value means the
  default, and a schemeless host without a port gets 11434 instead of 80. The
  remote-host warning logs the host name only, never userinfo from the value. ([#37](https://github.com/DoctorMozg/orno/pull/37))

Migrating a pipeline from YAML to JavaScript:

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

### Features

- Add `auth: { kind: "basic", user, password }` on an HTTP MCP server, which
  sends `Authorization: Basic ...`. Before, it passed validation and failed at
  the handshake. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `secret(name, { prefix })`, which puts literal text before the value, so
  `secret("T", { prefix: "Bearer " })` builds a `Bearer <token>` header. Only
  the value is redacted. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add a new kind to `run_finished.error`, `mcp_server_failed { server, reason }`,
  for an MCP server that failed to start or handshake. Before, `error` was
  absent. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `orno types`, which prints the TypeScript declarations (`orno.d.ts`) for
  pipeline scripts; run `orno types > orno.d.ts` for editor types. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add a bubblewrap sandbox. `sandbox: { ro?, rw?, network }` on a JS
  `commands.<name>` and on an agent's `policy` (applies to `Bash`) runs the
  child with read-only system directories, only the listed paths mounted, and
  no network unless `network: true`. Linux only; a run with a sandbox refuses to
  start when `bwrap` is missing, while `validate` and `plan` do not need it. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add JS pipeline files. `orno validate x.js` and `orno plan x.js` load an ES
  module in a sandboxed QuickJS VM (vendored, no system library) and evaluate
  its `plan(ctx)`, which returns the budget, agents, MCP servers and commands.
  See [Pipeline JS](docs/reference/pipeline-js.md). ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Restrict the pipeline VM: only `orno` and relative imports inside the file's
  directory load; `fetch`, timers, fs and `process` do not exist; `Date` and
  `Math.random` are fixed; the VM has a 64 MiB heap, a 1 MiB stack and a 5 s
  deadline. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Let a script declare what it may read with `export const env` / `secrets`, and
  accept `secret(name)` handles only in credential fields. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Make `orno plan` print the validated spec as sorted JSON with secrets as
  handles, and add `orno schema`, which prints the JSON Schema of that spec. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `orno run x.js`, which runs a JS pipeline's `run(ctx)`.
  `ctx.agent.<name>(prompt, { input?, timeout_secs? })` runs an agent and
  `ctx.cmd.<name>(args?, { stdin?, env?, timeout_secs? })` runs a declared
  command; each call is a node `<name>#<n>`, and failures reject with an
  `OrnoError` carrying the node failure `kind`. Example: `examples/hello`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Fan out `Promise.all` calls up to `--max-parallel` (default 4). ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `fence(text)` from `orno` to mark untrusted text. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Bound the run with the spec's `budget` (agent calls, command calls, tokens,
  cost, wall clock); a breach cancels calls in flight. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `output` and `error` to `run_finished`, `cancelled` to node failures, and
  `agent_calls`, `cmd_calls` and `wall_clock` to `budget_exceeded`. The
  `schema_version` is now 6. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `orno run x.js --record run.ndjson`, which writes every agent and command
  call as it finishes (answer, spend, events, a hash of the request and of its
  declared config), with the run id and clock in the header. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `orno replay run.ndjson`, which reruns `run()` from the recording with no
  model, process or MCP server and gives the same event stream and output; a
  call it cannot answer ends the run with the new `replay_miss` run failure. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `orno run x.js --resume run.ndjson`, which replays calls while id and hash
  match, then goes live from the first miss and for every call after it;
  `--record` saves the combined run. See
  [Pipeline JS](docs/reference/pipeline-js.md#recording-replay-and-resume). ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `Grep` and `Glob` builtin tools: read-only regex content search and file
  listing that honor `.gitignore`, skip hidden and binary files, and are jailed
  to `policy.roots` like `Read`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `output_schema` on an agent: a JSON Schema (object root) for the final
  answer. The agent finishes through a synthetic `Respond` tool, invalid answers
  are sent back for correction (twice at most), and the validated value is
  available as `json` on the call's result. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- End a failed `output_schema` run with the new `output_schema_violation` node
  failure. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Return the JSON of a subagent with a schema to the parent as the tool
  result. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `on_history_overflow: summarize` in an agent's policy. When the history
  goes over `max_message_history_bytes`, the oldest turns are summarized by the
  agent's own model instead of dropped. The summary call is charged to
  `max_total_tokens` and recorded for replay. `truncate` stays the default. ([#35](https://github.com/DoctorMozg/orno/pull/35))
- Add `base_url` and `headers` on an agent: send `openai`, `anthropic`,
  `openrouter` (and `ollama`, replacing `OLLAMA_HOST`) calls to a proxy or
  gateway. The url follows the MCP http rule, header values are redacted like
  secrets, and the vendor API key becomes optional. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add `price` on an agent and `policy.max_cost_usd`: a USD budget across the
  whole subagent tree, with `cost_usd` on `llm_response_received` and
  `usage.cost_usd` on the call's result. A breach ends the node with the new
  `cost` budget kind. Every agent reachable from one with a cost limit must have
  a `price`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add the `history_compacted` event, emitted whenever the history cap removes
  turns, with the strategy, the number of messages removed and the size before
  and after. ([#35](https://github.com/DoctorMozg/orno/pull/35))

### Improvements

- Reject an unknown `provider`, a file tool (`Read`, `Write`, `Edit`, `Grep`,
  `Glob`) with no `policy.roots`, and a module without a `run` export in
  `orno validate` (and `plan` and `run`). These used to fail only once the run
  started. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Reject setting `auth` and an `Authorization` header together on an HTTP MCP
  server with a validation error. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Stop requiring `unconfined_shell` for a sandboxed `Bash` whose `rw` paths sit
  inside `roots` (and has `network: false` next to `allowed_domains`). ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Honor every entry in `policy.roots` in `Read`, `Write` and `Edit`: an
  absolute path may sit inside any root, and a relative path resolves against
  `roots[0]`. Before, only `roots[0]` was consulted. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Warn at validation when an agent lists MCP tools and declares `roots` or
  `allowed_domains`: those bounds only apply to builtins. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Add jitter to LLM transport retries: each backoff delay is drawn from
  `[d/2, d]`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Fail `Bash` with a `cwd` outside `roots` with a `tool_denied` failure instead
  of a generic executor error. ([#37](https://github.com/DoctorMozg/orno/pull/37))

### Changes

- Remove the YAML pipeline loader, the MiniJinja template engine, `vars`,
  `pass_env`, `needs`, the DAG scheduler and the `node_skipped` event with its
  `SkipReason`. The `minijinja`, `serde_yaml_ng` and `lru` dependencies go with
  them. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Remove the `{{ secrets.X }}` string form. A secret is now the typed handle
  `secret("X")`, accepted in credential fields only; the wire form
  `{"$secret": "X"}` is unchanged. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Remove `--record-tape`, `--replay-tape`, `--record-tool-tape`,
  `--replay-tool-tape` and `--record-bundle`, with the bundle format.
  `--record`, `--resume` and `orno replay` are the only recording mechanism. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Remove the `template_render_failed` node failure, and the `plan_node` and
  `plan_summary` output of `orno plan`, which now prints the spec. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Remove `McpError::UnsupportedTransport`: `auth: basic` was its only use. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Port the `examples/` to JavaScript pipelines. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Add a test that fails when the spec schema gains a property `orno.d.ts` does
  not declare. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Install bubblewrap in CI for the test and coverage jobs. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Store a recording's script path relative to the recording's directory, so the
  two can move together and no machine-specific prefix lands in the file.
  `orno replay` resolves it from there. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Set `node_output_truncated.node_kind` to `"cmd"`, matching the call's other
  envelopes. It said `"shell"`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Rename the binary package `orno-cli` -> `orno`, so `cargo run -p orno` and
  `cargo install orno`. The directory stays `crates/orno-cli/`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Cap the self-review reviewer's history at 150 000 bytes, so re-sent tool
  output stays inside its token budget. ([#35](https://github.com/DoctorMozg/orno/pull/35))
- Reject two tool references that map to the same wire name (`a.b` and `a_b`)
  at load. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Make `Edit` refuse files over 10 MiB with a recoverable `invalid_data` error,
  matching the `Read` cap. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Add the direct dependency `process-wrap`, which `rmcp`'s child-process
  transport pulled in before; orno now spawns stdio servers itself. Each stdio
  MCP server runs as a process-group leader so shutdown reaches grandchildren
  such as `npx` -> `node`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Bump `url` to 2.5.9 for RUSTSEC-2026-0592. ([#37](https://github.com/DoctorMozg/orno/pull/37))

### Fixes

- Fix replay of a call whose own entry's hash differs: it matches the earliest
  unused entry with the same request hash, and re-stamps that entry's events
  with the call's id. A call started after an `await` inside `Promise.all` is
  numbered by which sibling finished first, so a replay used to miss it. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Send `User-Agent: orno/<version>` from `WebFetch`. Without it, GitHub's API
  answered every call with 403. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Fix `examples/pr-review` to read the checkout it runs in and take `BASE_REF`
  from the environment instead of a hard-coded `/workspace` and `origin/main`;
  its verdict comes back through `output_schema`, and the parent's tree-wide
  budget now covers its three lenses. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Fix `examples/release-notes` to keep merge commits so PR numbers are found,
  and to write `target/orno-release-notes/<tag>.md` instead of overwriting
  `CHANGELOG.md`. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Fix `examples/commit-digest` to ask for `git shortlog -sn HEAD`, which works
  without a terminal. ([#39](https://github.com/DoctorMozg/orno/pull/39))
- Fix the self-review dogfood pipeline to diff against the PR's base commit from
  the event payload, so a re-run after merge reviews the PR's own change instead
  of an empty diff. ([#33](https://github.com/DoctorMozg/orno/pull/33))
- Skip the review in the dogfood workflow when the PR has no changes against its
  base, rather than posting a `VERDICT: PASS` for nothing. ([#33](https://github.com/DoctorMozg/orno/pull/33))
- Cap large PR diffs at 60 000 bytes (generated `Cargo.lock` and `*.ndjson` left
  out) with an explicit truncation marker, so the review degrades to a partial
  one instead of exceeding the token budget. ([#33](https://github.com/DoctorMozg/orno/pull/33))
- Strip markdown decoration around the last line in the dogfood verdict check,
  so `## VERDICT: PASS` or `**VERDICT: PASS**` counts as a pass. ([#36](https://github.com/DoctorMozg/orno/pull/36))
- Finish agent nodes that hit `max_iterations`, a token or tool-call budget, or
  a terminal tool denial with the typed `iteration_limit_exceeded`,
  `budget_exceeded` or `tool_denied` failure. Before, every agent error
  surfaced as `executor_error`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Map HTTP errors from non-streaming LLM calls to `auth_failed`,
  `rate_limited`, `model_not_found` or `api_error` by status code instead of a
  generic failure. The `transport` failure text is redacted and capped like
  `body_excerpt`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Fix Ollama requests 404ing on `/v1/api/chat`, and keep Ollama tool calls when
  the model reports `done_reason: stop`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Kill stdio MCP servers and their children as a process group on shutdown and
  on error paths instead of leaving them orphaned. A server that exits mid-run
  stays unreaped until its group is killed at shutdown, so the kill cannot reach
  an unrelated process that reused its pid. On shutdown a server gets 1 s to
  exit after its stdin closes and 1 s after `SIGTERM`. Commands and the `Bash`
  tool follow the same order: the process group is killed before the leader is
  reaped. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Return a `Denied` tool error, as on Linux and macOS, instead of an I/O error
  for a symlink refused at open on FreeBSD, DragonFly and NetBSD. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Never exceed the byte cap in excerpts (`stderr_tail`, `body_excerpt`); the `…`
  marker now counts against it. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Fix a spurious `exit_code is not an integer` warning for a command killed by
  a signal. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Keep both entries (`***`, `***#2`) of two JSON keys that redact to the same
  text instead of one overwriting the other. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Fire the missing-`usage` warning whenever any budget in the agent's chain caps
  tokens, not only the agent's own `max_total_tokens`. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Redact command stdout/stderr before the `--max-node-output-bytes` cut, so a
  secret split by the cap no longer leaks its head. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Redact two secrets that share bytes (one ends where the other begins) as one
  span; before, the second one's tail stayed visible. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Redact `mcp_server_crashed` reasons. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Log the source and target host instead of the full URL in WebFetch redirect
  warnings, so userinfo and query strings stay out of the logs. ([#37](https://github.com/DoctorMozg/orno/pull/37))
- Open the final path component with `O_NOFOLLOW` in `Read`, `Write` and `Edit`,
  so a file swapped for a symlink after the root check is refused.
  Intermediate directories are not covered; `docs/security.md` describes the
  residual race. ([#37](https://github.com/DoctorMozg/orno/pull/37))

## 0.3.0 - 2026-11-15

### Breaking changes

- Change the bundle and tape format to version 2. A bundle or tape entry is
  `{key, seq, outcome}` instead of carrying the full request, so files no
  longer grow quadratically with the conversation, and a bundle gains a
  `run_inputs` line. `orno replay` refuses version 1 bundles and names both
  versions; re-record them. The reader also insists on the header first, the
  trailer last, and exactly one `pipeline_yaml` and `run_inputs`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Set `schema_version` (wire) to `4`. `node_output_truncated.captured_bytes` is
  renamed `total_bytes` (it always held the total the child wrote), and
  `Event::BudgetExceeded` stays removed; see `docs/reference/events.md`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fail validation for an agent that lists `Bash` together with a non-empty
  `allowed_domains` or `roots`, because a shell escapes both limits. Add
  `unconfined_shell: true` to the agent's policy to accept that (the
  `commit-digest` and `flaky-test-triage` examples do). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Reject unknown keys in a pipeline file with the key and node id in the error
  (a typo like `need:` or `blocked_domain:` used to be dropped silently). The
  JSON schema now sets `additionalProperties: false`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Require node ids to match `[A-Za-z_][A-Za-z0-9_]*`, so `nodes.<id>` is
  writable in templates. `timeout: 0` and an empty shell `command` are
  rejected. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Run the full validation that only `orno validate` ran before (undeclared
  agents, unknown tools, zero budgets, effect gates) in `orno run`, `plan` and
  `replay`, and report every error at once, so a run fails before its first
  node starts. `orno plan` exits non-zero on an undeclared agent instead of
  printing a node for it. ([#32](https://github.com/DoctorMozg/orno/pull/32))

### Features

- Add optional per-server `call_timeout_secs` on `mcp_servers` entries
  (default 30). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Cut off each LLM request attempt after 5 minutes and surface it as a
  transport failure; a timed-out attempt is not retried. ([#32](https://github.com/DoctorMozg/orno/pull/32))

### Improvements

- Widen the redactor to match uppercase hex, unpadded base64, base64 of a secret
  embedded at byte offset 1 or 2, percent-encoded and JSON-escaped forms, and
  each long line of a multi-line secret; `redact_json` redacts object keys
  too. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Redact provider API keys read from the process env (`OPENAI_API_KEY`, ...) for
  the providers a pipeline uses, even when not declared under `secrets:`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fail validation when a name is listed in both `pass_env` and `secrets`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Keep the output a shell node captured when it hits its `timeout:`:
  `failure.stderr_tail` on the `timed_out` failure shows what it printed
  last. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Report a missing provider API key as a configuration error that names the env
  var to set, instead of `AuthFailed`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Feed a recoverable tool failure (missing file, non-UTF-8 content, Bash or
  WebFetch timeout, `Edit` with no or several matches, MCP `isError: true`)
  back to the model as an `error: ...` tool result and continue the loop; a
  Bash timeout includes the partial output. Jail and policy denials and
  internal failures still terminate the run. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Compile every template in validation and check that `nodes.<id>` reads name a
  transitive `needs:` ancestor. Dependency cycles are reported as
  `InvalidGraph` everywhere. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Render `policy.roots` entries and shell-node `env:` values through the
  template engine, so `{{ vars.* }}` / `{{ env.* }}` work there. ([#32](https://github.com/DoctorMozg/orno/pull/32))

### Changes

- Cover the whole subagent tree with `max_total_tokens` and `max_tool_calls`:
  grandchild spend counts against the root, and a child's tool calls count
  against each ancestor. Iterations stay per loop. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Move the `self-review` example's `GH_TOKEN` to `secrets:`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Change `LlmRequest.provider`, `model`, `prompt` and `system` to `Arc<str>`,
  and make `LlmRequest::from_prompt` take only provider, model and prompt. The
  serialized request, and so the tape key, is unchanged. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Return `()` from `expand_mcp_wildcards` instead of a `Result` that could not
  fail. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Move `ReplayMcpStubHandler` from `tool::mcp_handler` to `tool::replay` (still
  exported from `orno_core::tool`). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Build rustdoc with `-D warnings` in the `docs` CI job. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Remove `Event::BudgetExceeded` (never emitted; budget breaches surface as
  `NodeFailure::BudgetExceeded` on `node_finished`). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Remove `AgentError::SubagentDepthExceeded` and `LlmError::NotImplemented`
  (never constructed). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Remove the uncompiled `orno_core::config` module. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Remove unused public items: `Context::merge`, `Context::empty`,
  `ContextConflict`, `orno_core::telemetry` (`run_span`),
  `SubagentHandler::child_agent_name`, `impl Clone for Redactor`,
  `AgentError::UnsupportedYet`, `NodeError::UnsupportedYet`,
  `NodeError::UnknownKind` and
  `McpError::{ServerCrashed, ShutdownTimeout, UnknownTool}`.
  `DagWalker::is_done` and `statuses` are test-only. The `hex` dependency is
  gone. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Bump `rmcp` to 3.10 (fixes RUSTSEC-2026-0462, unbounded response buffering in
  the streamable HTTP client). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Ignore `HTTP(S)_PROXY` in `WebFetch`. ([#32](https://github.com/DoctorMozg/orno/pull/32))

### Fixes

- Run redaction before truncation for node stderr/stdout tails and agent tool
  output, so a secret cut by the size cap no longer leaks its tail. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Scrub every literal MCP `env` value, `headers` value and `auth`
  token/password in `--record-bundle`, not only HTTP bearer tokens. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Render `{{ secrets.* }}` / `{{ env.* }}` in `mcp_servers` (url, command, env,
  headers, auth); before, the template text was sent literally. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Stop echoing the offending line in dotenv parse errors and `-e` errors. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Hide values in the `Debug` output of MCP auth, `env` and `headers`
  config. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Stop `Read` / `Write` / `Edit` from following a symlinked directory out of the
  root when the target does not exist yet (`link/new.txt` with
  `link -> /elsewhere`), and resolve relative paths against the root instead of
  the process cwd. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fix `orno replay` missing the tape when a secret is in a prompt, a tool
  argument or a tool result: entries are keyed on the request with secrets
  masked, which is the form replay can rebuild. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Replay identical requests issued concurrently in call order; each entry
  carries a per-key sequence number taken when the call started. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Write `--record-bundle` to a temporary file and rename it into place, so a
  failed run leaves no partial bundle; a truncated bundle is rejected instead of
  replayed with a warning. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Make `orno replay` work for pipelines that read `env.*` or `secrets.*` in
  `vars` or in node templates: the bundle records the rendered `vars`, the `env`
  values (redacted) and the secret names with masked values. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Keep the class of a replayed tool error: a recoverable failure stays
  recoverable with the same kind, and terminal errors stay terminal. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Keep the text the model wrote beside a tool call in a tool-call turn, and treat
  a 404 as "model not found" only when the body mentions the model, so a wrong
  `OLLAMA_HOST` shows up as an API error. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Redact MCP call excerpts and `llm_request_failed` body excerpts before
  truncation. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fix history eviction leaving a `ToolResult` without its tool call (providers
  answered 400); it drops whole turns once per turn, off a running byte total
  instead of re-summing the history. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Render a subagent's `system` and `policy.roots` templates with the parent
  node's context, and reject a rendered root outside the parent's roots. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Reject `..` in `policy.roots`, so `/work/../etc` no longer passes the subagent
  roots check against `/work`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Validate a templated MCP server `url` (http/https, loopback-only plain http,
  blocked IPs) after rendering, right before the server is spawned; load-time
  validation only sees the template text. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Emit `run_finished { ok: false }` in `orno run` when the DAG walker or the
  `vars:` render fails before the first node, and stop engine errors from
  skipping MCP shutdown or tape flushing. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Run ready nodes in YAML source order among ties, as documented. The walker
  used to pick the most recently unblocked node first, so `a`, `b`, `c` (needs
  `a`) ran `a`, `c`, `b`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Stop a tape or bundle flush failure from leaking MCP child processes or
  hiding the engine error; the bundle records the pipeline text loaded at
  startup instead of re-reading the file. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Make `Read`, `Write` and `Edit` reject FIFOs, devices and directories instead
  of hanging, and run their file I/O off the async workers. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Keep the target's permissions in `Write` and `Edit` (a 0755 script stays
  0755). ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Decode invalid UTF-8 lossily in `Read` for files of every size. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Run shell nodes and `Bash` in their own process group and SIGKILL it on exit,
  timeout or cancellation, so a background grandchild neither hangs the node on
  the inherited pipes nor outlives a timeout. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fix capped shell and `Bash` output collapsing to empty when it ends in stray
  UTF-8 continuation bytes. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Keep each agent's recorded `allow_mutations` and `allow_network` in
  `orno replay`, so recorded MCP and mutating tool calls replay instead of being
  denied and missing the next LLM entry. Replay still runs nothing live: tool
  calls answer from the tape. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Re-record `examples/mcp-http-demo/bundle.ndjson` with the current request
  shape, and add a test that replays every bundle under `examples/` so a
  stranded recording fails CI. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Strip provider API keys from the child env in CLI integration tests, so a
  `cargo test` without `--features test-transport` fails with a clear message
  instead of calling a live, billed LLM. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Stop MCP stdio servers' stderr from leaking into orno's stderr; it is logged
  at debug level. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Fail MCP tool calls with non-object arguments instead of running with none,
  return a placeholder for image/audio-only results instead of an empty string,
  and return the cached tools for a repeated `initialize`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Check a call to `subagent.<name>` against `allowed_tools` like every other
  tool; an unlisted subagent used to dispatch. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Pass the calling agent's `allowed_domains` / `blocked_domains` to `WebFetch` on
  every call. Redirect hops were checked against empty lists, so an open
  redirect on an allowlisted host could reach any domain. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Resolve `WebFetch` names through a guard that drops blocked addresses at
  connect time, closing the DNS-rebinding window between the check and the
  dial. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Extend the blocked-address list to `0.0.0.0/8`, `192.0.0.0/24`,
  `198.18.0.0/15`, multicast and `240.0.0.0/4` for IPv4, and `::`, multicast,
  documentation, NAT64, 6to4 and Teredo for IPv6. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Recognize bracketed IPv6 literals. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Ignore case and a trailing dot when matching `blocked_domains` and
  `allowed_domains`, so `evil.com.` no longer slips past `evil.com`. ([#32](https://github.com/DoctorMozg/orno/pull/32))
- Scan tool arguments recursively for http(s) URLs in any case in the network
  gate, not just top-level strings starting with lowercase `http`. ([#32](https://github.com/DoctorMozg/orno/pull/32))

## 0.2.0 - 2026-05-03

### Features

- Add an `examples/self-review/` pipeline (rubric + YAML + README). ([#9](https://github.com/DoctorMozg/orno/pull/9))

### Improvements

- Store LoopAgent `declared_tools` as `Arc<Vec<OrnoChatTool>>` and share it by
  reference across iterations rather than deep-cloning it every turn, which cuts
  a per-iteration allocation that grew with the tool count. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Enforce a schema drift gate in CI `install-smoke` (`orno schema` must match
  the checked-in `schemas/pipeline.schema.json`) and validate every
  `examples/*/pipeline.yaml` rather than only `hello`. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Make the `dogfood-self-review` workflow detect a bootstrap: if
  `examples/self-review/pipeline.yaml` is not yet on master, the job emits a
  `::notice::` and short-circuits to a green check instead of failing. It
  activates automatically once the file lands on master. ([#9](https://github.com/DoctorMozg/orno/pull/9))

### Changes

- Add a `dogfood-self-review` CI workflow that runs orno against every internal
  PR. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Add a CI `dogfood` job that runs `examples/hello/pipeline.yaml` end-to-end
  through the binary using `ORNO_TEST_LLM_TRANSPORT=dummy`, asserting a
  `run_finished` event with `ok: true`. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Add `LlmRequest::with_tools(...)` builder to centralize the
  `Arc<Vec<OrnoChatTool>>` wrap-and-replace pattern across the seven call sites
  that previously inlined it. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Make `wire_name_from_yaml` (formerly `LoopAgent::to_wire_name`) a public free
  function in `agent::loop_agent`, removing the duplicate `yaml_to_wire_name`
  helper from the replay command. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Add `#[instrument]` attributes to `ReadHandler::invoke` and
  `DenyShellExecutor::execute`, matching the rest of the tool / executor
  seams. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Add a regression test (`RetainingTransport`) for the `Arc::make_mut` invariant
  on the LoopAgent message history. It retains an `Arc::clone` of the request
  and asserts the loop's copy-on-write path produces a fresh allocation,
  guarding against a future refactor that aliases storage with an external
  retainer. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Add a replay-bundle golden test (`crates/orno-cli/tests/replay_goldens.rs`)
  that pins `orno replay tests/bundles/hello.ndjson` to an `insta` YAML
  snapshot of the redacted event stream. The committed bundle is the immutable
  input; a snapshot diff signals a bundle reader/writer format change,
  an `EventEnvelope` shape change, or engine ordering drift, which the existing
  fresh-record-every-test integration tests cannot catch. Regenerate via
  `cargo insta accept` only after confirming the diff is intentional. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Configure the self-review reviewer agent as single-shot Claude Sonnet 4.5 via
  OpenRouter, Read-only, with mutations and network denied at the policy level
  and `roots` jailed to the PR-head checkout. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Use a two-checkout pattern (trusted master + PR head) in `dogfood-self-review`,
  so a malicious PR cannot rewrite either the pipeline YAML or the rubric. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Install the orno binary in `dogfood-self-review` from the pinned
  `DoctorMozg/orno@v0.2.0` release tag, never build it from the PR commit. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Exclude forks from `dogfood-self-review` by an explicit `if:` guard. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Make the `dogfood-self-review` verdict step parse `VERDICT: PASS` /
  `VERDICT: FAIL` from the produced `.orno-self-review.md` and gate the PR check
  accordingly. ([#9](https://github.com/DoctorMozg/orno/pull/9))

### Fixes

- Fix SSRF through redirects in `WebFetchHandler`. The previous redirect path
  used `reqwest`'s built-in follower, which checks the initial host against
  `allowed_domains` / `blocked_domains` / private-IP rules but lets the followed
  hops escape that gate, so a malicious public host could `302` to
  `http://169.254.169.254/` (cloud metadata) or to an internal hostname. The
  handler now sets `Policy::none()` and runs the redirect loop manually: each
  hop re-resolves the host through the bounded blocking DNS path, re-checks
  every IP against the private-block list, and re-validates the host against the
  agent's domain policy. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Cap DNS in `WebFetchHandler` at 5 s via `tokio::time::timeout` over
  `spawn_blocking`, and fail closed. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Require a configured jail for Bash `cwd`. Previously, agents with an empty
  `roots` list could pass an arbitrary `cwd:` to the Bash tool and execute
  commands rooted anywhere on the filesystem. The handler now denies `cwd`
  outright when `roots` is empty. Pipelines that want a working directory must
  declare a `roots` list; `cwd` is then validated against those roots. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Reject post-trailer content in `read_bundle`. It used to verify the BLAKE3
  trailer and stop, so additional bytes appended after the trailer were silently
  consumed without error, and an attacker who could append to a record bundle
  (e.g., shared storage with append-but-not-overwrite ACLs) could inject extra
  recorded turns that replay would treat as legitimate. The new
  `BundleError::ExtraContentAfterTrailer { line_count }` variant surfaces any
  post-trailer bytes and aborts the read. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Fix Bash node being denied when `allowed_domains` is configured but
  `allow_network` is `true`. The `MutationsAndNetwork` policy arm previously
  forced `allowed_domains` to imply network-required, even for tools (like Bash)
  whose effects don't traverse the network at all. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Fix `install.sh` sha256 sidecar URL derivation. Previous versions appended
  `.sha256` to the archive URL, producing
  `<bin>-<version>-<target>.tar.gz.sha256`, but
  `taiki-e/upload-rust-binary-action` publishes the sidecar with the archive
  extension replaced (`<bin>-<version>-<target>.sha256`), so v0.1.1 installs
  failed with a 404 on the checksum download. Action consumers pinned to v0.1.1
  had to set `ORNO_SKIP_SHA256=1` as a workaround; that workaround is no longer
  required at v0.2.0. ([#9](https://github.com/DoctorMozg/orno/pull/9))
- Regenerate `schemas/pipeline.schema.json` to include `roots`,
  `max_message_history_bytes`, and `max_tool_output_bytes` on `AgentPolicy`.
  These three fields landed in 0.1.1 but the regenerated schema was not
  committed, so IDE yaml-language-server users saw stale autocomplete for one
  release. ([#9](https://github.com/DoctorMozg/orno/pull/9))

## 0.1.1 - 2026-04-28

### Breaking changes

- Require the `roots` field for file tools (`Read`, `Write`, `Edit`). Any
  pipeline agent that uses these tools must now declare a `roots:` list in its
  `AgentPolicy`. Agents that omit `roots:` receive a `ToolError::Denied` on
  every file-tool call. Migration: add `roots: ["/path/to/project"]` to the
  agent's policy block in your YAML. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Gate the `ORNO_TEST_LLM_TRANSPORT` env var behind the `test-transport`
  feature. The escape hatch that allowed tests to inject a scripted transport
  via the environment variable is now only compiled when
  `--features test-transport` is passed to `cargo`. CLI integration tests that
  rely on this mechanism must add `--all-features` to their `cargo test`
  invocation. ([#8](https://github.com/DoctorMozg/orno/pull/8))

### Improvements

- Upgrade the redactor to Aho-Corasick (`LeftmostLongest`) for O(N)
  multi-pattern secret scrubbing, replacing the previous sequential per-secret
  `replace` loop. ([#8](https://github.com/DoctorMozg/orno/pull/8))

### Changes

- Harden the CI distribution surface against supply-chain RCE in GitHub Actions
  (`action.yml`, `release.yml`): pin third-party actions to full commit SHAs,
  add a `permissions: {}` floor, scope `contents: write` to the single job that
  needs it. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Add `AgentPolicy.max_message_history_bytes` (default 4 MiB) to bound
  per-agent conversation history; the oldest messages are evicted when the cap
  is exceeded, keeping at least the most recent two. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Change `LoopAgentRequest` fields `initial_prompt`, `system`, `provider`,
  `model` to `Arc<str>` to eliminate per-iteration `String` clones on the hot
  path. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Add generic `TapeWriter<T>` / `TapeReader<T>` NDJSON tape abstraction to
  `orno_core::util`; existing LLM and tool tape layers still use their own I/O
  (migration deferred). ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Split `orno-cli`'s `run.rs` into `run/mod.rs`, `run/agent.rs`,
  `run/secrets.rs`, `run/transport.rs` for maintainability. ([#8](https://github.com/DoctorMozg/orno/pull/8))

### Fixes

- Close SSRF allowlist gaps in `WebFetchHandler`: add IPv4 CGNAT
  (100.64.0.0/10), link-local (169.254.0.0/16), and documentation ranges to the
  block list. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Fix the `WebFetchHandler` redirect policy to re-check the literal-IP block list
  on every hop, so a permitted host cannot redirect to a loopback address. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Clear `LD_PRELOAD`, `LD_LIBRARY_PATH`, `DYLD_INSERT_LIBRARIES`,
  `DYLD_LIBRARY_PATH`, and `PYTHONPATH` before exec in the Bash tool to prevent
  library-injection attacks. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Enforce the path jail (`jail_path`) on all file tools; symlink traversal
  outside the jail now returns `ToolError::Denied`. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Use `NamedTempFile` + atomic rename in the Write and Edit tools instead of
  direct `fs::write` to prevent partial-write corruption and toctou races. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Use `O_EXCL` (`create_new(true)`) and `mode(0o600)` on Unix for tape file
  creation, so stale tapes cannot be silently overwritten and tape contents are
  not world-readable. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Use a per-key `VecDeque` in replay deserialization for correct FIFO ordering
  when the same tool is called multiple times in a recorded session. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Stream the WebFetch body in chunks up to a 1 MiB cap; previously
  `response.bytes().await` allocated the full body before truncation, allowing a
  malicious server to OOM the process. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Pre-render pipeline `vars` against the `{ env, secrets }` namespace at engine
  entry, so a pattern like `vars.tag: "{{ env.RELEASE_TAG }}"` resolves to the
  env value before any node is dispatched. Previously the literal template
  source was substituted verbatim by the single-pass downstream renderer,
  breaking shell args of the form `["{{ vars.prev }}..{{ vars.curr }}"]`.
  Cross-var references (`vars.b: "{{ vars.a }}"`) remain unsupported in
  v0.1.x — the render context exposes only `env` and `secrets`. ([#8](https://github.com/DoctorMozg/orno/pull/8))
- Fix the template engine LRU cache capacity: it now removes evicted templates
  from the MiniJinja `Environment` (it used `put` instead of `push`, leaking
  compiled templates). ([#8](https://github.com/DoctorMozg/orno/pull/8))

## 0.1.0

### Changes

- Initial release. ([#7](https://github.com/DoctorMozg/orno/pull/7))
