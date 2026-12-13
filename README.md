# orno

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/title-enamel.png" />
    <img src="docs/images/title-paper.png" alt="orno, by SGON.AI: an agentic engine for bounded, replayable loops" width="100%" />
  </picture>
</p>

<p align="center">
  <a href="https://github.com/DoctorMozg/orno/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/DoctorMozg/orno/ci.yml?branch=master&amp;label=CI&amp;logo=github&amp;style=flat" alt="CI" /></a>
  <a href="https://github.com/DoctorMozg/orno/releases"><img src="https://img.shields.io/github/v/release/DoctorMozg/orno?include_prereleases&amp;sort=semver&amp;logo=github&amp;label=release&amp;style=flat" alt="GitHub release" /></a>
  <a href="https://github.com/DoctorMozg/orno/blob/master/LICENSE"><img src="https://img.shields.io/github/license/DoctorMozg/orno?color=blue&amp;style=flat" alt="License: AGPL-3.0-only" /></a>
  <a href="https://github.com/DoctorMozg/orno/blob/master/Cargo.toml"><img src="https://img.shields.io/badge/Rust-1.98.1%2B-A44716?style=flat&amp;logo=rust" alt="Rust: 1.98.1+" /></a>
  <a href="https://github.com/DoctorMozg/orno/blob/master/README.md#use-as-a-github-action"><img src="https://img.shields.io/badge/GitHub%20Action-505C69?style=flat&amp;logo=githubactions" alt="GitHub Action" /></a>
  <a href="https://github.com/DoctorMozg/orno/blob/master/docs/tutorials/record-replay.md"><img src="https://img.shields.io/badge/replay-offline-126B67?style=flat" alt="replay: offline" /></a>
</p>

Agent runs that nobody watches need more than a good prompt. orno turns the workflow into a JavaScript program: `plan()` declares the contract (agents and their models, tools, effects, budgets), `run(ctx)` makes the calls, and orno enforces the contract at runtime and records every call. Run it in CI, from a cron job, as an offline test, or from a Node or Python app.

## Why orno

- **Replay as a test.** Record a run with `--record`, then `orno replay` it with no API key and no network. Change a prompt and the first call that no longer matches fails with `replay_miss`. Replay never falls back to a live call.
- **Resume, don't rerun.** A crashed or killed run leaves a usable recording. `--resume` answers the finished calls from it and goes live at the first miss, so you pay only for the rest.
- **Parallel coders, verified merges.** `ctx.worktree.create` gives each agent its own git worktree, and `ctx.merge` lands branches one at a time after a verify command passes.
- **The contract is data.** `plan()` returns the limits as a plain object. orno validates it before anything runs and enforces it on every call, and the script has no way to switch it off.
- **One binary, your choice of model.** OpenAI, Anthropic, Ollama or OpenRouter, picked per agent. No server, database or scheduler. NDJSON events on stdout, tracing JSON on stderr. Use the GitHub Action (`DoctorMozg/orno@v3.0.0`), any other CI, a systemd timer, or the [Python and Node.js SDKs](#call-orno-from-python-or-nodejs).

## The five strictness dimensions

Every agent call enforces all five at runtime. A breach terminates the call with the corresponding event on the log.

| Dimension                | What it bounds                                  | Config key(s)                                                                                        |
| ------------------------ | ----------------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Bounded iteration        | Agent-loop turns                                | `policy.max_iterations`                                                                              |
| Bounded tool surface     | Which tools the model may call                  | `allowed_tools` (builtin names, `mcp.<server>.<tool>`, `subagent.<name>`)                            |
| Bounded effects          | Mutating ops, network calls, domain reach       | `policy.allow_mutations`, `policy.allow_network`, `policy.allowed_domains`, `policy.blocked_domains`, `policy.sandbox` (Linux) |
| Bounded resources        | Total tokens, total tool calls, subagent depth  | `policy.max_total_tokens`, `policy.max_tool_calls`, `policy.max_subagent_depth`                      |
| Bounded non-determinism  | Every call recorded, and replay is exact        | `orno run --record` / `orno replay`                                                                  |

On top of the per-agent policy, the spec's `budget` caps the whole run: agent calls, command calls, tokens, cost and wall clock. Per-call deadlines are the `timeout_secs` option on a call, and apply to agent and command calls alike.

<p align="center"><img src="assets/gifs/guardrail.gif" alt="An agent calls Read and passes the policy gate, calls Bash and is denied by allow_mutations false, then hits max_iterations and is terminated with iteration_limit_exceeded" width="100%"></p>

## Quickstart

### Install

Grab the release binary for your platform:

```bash
curl --proto '=https' --tlsv1.2 -fsSL https://raw.githubusercontent.com/DoctorMozg/orno/v3.0.0/install.sh | ORNO_VERSION=v3.0.0 bash
```

The script pulls `orno` from GitHub Releases and drops it into `${CARGO_HOME:-$HOME/.cargo}/bin`. Override the destination with `ORNO_INSTALL_DIR=/path/to/bin`, or pin a version with `ORNO_VERSION=v3.0.0`. Without `ORNO_VERSION` it installs the release GitHub marks Latest, which stays on 2.x.

Supported targets: `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl` (static, for any Linux distribution), `aarch64-apple-darwin`, and `x86_64-pc-windows-msvc` (via Git Bash). Releases before v2.3.0 ship only `x86_64-unknown-linux-gnu` for Linux, which the script picks for those versions.

On any other platform, build it from crates.io with Rust 1.98.1 or newer:

```bash
cargo install orno
```

### Call Orno from Python or Node.js

Install `orno` from PyPI or `@doctormozg/orno` from npm to use a plan and
callback from application code. Both packages include a platform-specific
worker for Linux x64 and ARM64 (glibc or musl), macOS ARM64, and Windows x64,
plus typed middleware settings. On other platforms the Python package finds
an `orno` binary on `PATH`, for example one built with `cargo install orno`. [Runnable SDK examples](examples/sdk-pipelines.md).

### Use as a GitHub Action

Run an orno pipeline from a workflow without bringing your own binary:

```yaml
- uses: DoctorMozg/orno@v3.0.0
  with:
    pipeline: examples/hello/pipeline.js
    command: run                # run | plan | validate | replay (default: run)
    secrets-file: .env.secrets  # optional, run only
    args: --record run.ndjson   # optional, forwarded to orno
```

`pipeline` is the file handed to the subcommand, so with `command: replay` it is the recording. `secrets-file` is forwarded as `--secrets-file`, which only `orno run` accepts.

Pin to a tagged release (`@v3.0.0`) when you want the run reproducible. Pin to the major tag (`@v3`) if you'd rather take non-breaking patches as they ship. The action installs orno into the runner's tool cache and runs the pipeline. Stdout is NDJSON and stderr is tracing JSON, the same shape you'd see invoking it locally.

### Build from source

Build against the workspace's pinned toolchain (MSRV 1.98.1):

```bash
git clone https://github.com/DoctorMozg/orno.git
cd orno
cargo build --release -p orno
./target/release/orno --help
```

### Run an example

`examples/hello/pipeline.js` calls a real LLM through OpenRouter. If you don't have an API key handy, build with the `test-transport` feature and point it at the dummy transport. It returns a deterministic canned response and skips the network entirely:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -p orno --features test-transport -- run examples/hello/pipeline.js
```

Release binaries and builds without the feature ignore `ORNO_TEST_LLM_TRANSPORT` and call the real API.

For a real run:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/hello/pipeline.js
```

`examples/hello/pipeline.js` in full:

```js
// Smallest useful pipeline: one command call, one agent call, a returned value.
// Print the editor types with `orno types > orno.d.ts`.
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 120 },
    agents: {
      greeter: {
        model: "openai/gpt-5",
        provider: "openrouter",
        system: "You are friendly.",
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
        },
      },
    },
    commands: {
      today: { argv: ["date", "+%Y-%m-%d"], timeout_secs: 5 },
    },
  };
}

export async function run(ctx) {
  const date = await ctx.cmd.today();
  const reply = await ctx.agent.greeter(
    `Say hello to README.md in one sentence and mention that today is ${date.stdout.trim()}.`,
  );
  return { greeting: reply.text, tokens: reply.usage };
}
```

## Pipeline shape

A pipeline is one JavaScript file. `plan()` returns the spec: a run `budget`, named `agents`, optional `commands` (fixed `argv`, never a shell) and `mcp_servers`. `run(ctx)` drives the work: `await ctx.agent.<name>(prompt)` runs the strict loop against a named agent and resolves with `text`, `json`, `state` and `usage`. `await ctx.cmd.<name>(args)` runs a command and resolves with `stdout`, `stderr` and `exit_code`. Plain `await` orders the calls and `Promise.all` fans them out. Credentials are `secret("NAME")` handles in credential fields only, and they are redacted from events, logs and recordings. A script cannot reach the outside world on its own: no `fetch`, timers, filesystem or `process`, and a fixed `Date` and `Math.random`, so a run is a function of its inputs and the answers to its calls. The full reference lives in [`docs/reference/pipeline-js.md`](docs/reference/pipeline-js.md), `orno types` prints the editor declarations, and each folder under `examples/` walks through one piece of functionality.

## Commands

- **`orno run <pipeline.js>`**: execute a pipeline. NDJSON events to stdout, tracing JSON to stderr.
  Key flags: `-e KEY=VAL`, `--env-file`, `--secrets-file`, `-v` / `--verbose`, `--stderr-tail-bytes`, `--max-node-output-bytes`, `--max-parallel`, `--record`, `--resume` (answer calls from a recording, then go live from the first miss).
- **`orno replay <recording.ndjson>`**: re-execute a run recorded with `--record`. No live LLM calls, no network, no MCP servers, no commands.
- **`orno validate <pipeline.js>`**: evaluate `plan()` and validate the full policy surface (tool names, agent and MCP references, budget fields).
- **`orno plan <pipeline.js>`**: static preview. No LLM or network. Prints the validated spec as JSON, with secrets as handles.
- **`orno draft <goal> --provider <provider> --model <model> --output <path.js>`**: ask a model for a pipeline. Only a draft whose `plan()` validates is written; `run()` is not checked, so review it before you run the draft.
- **`orno types`**: print the TypeScript declarations (`orno.d.ts`) for pipeline scripts.
- **`orno schema`**: print the JSON Schema of the spec `plan()` returns. Used to regenerate `schemas/pipeline.schema.json`.
- **`orno completions <shell>`**: emit shell completions (bash, zsh, fish, elvish, powershell).

Both `orno run` streams carry RFC 3339 UTC timestamps, so joining them on wall clock is a one-liner. Exit code is `0` on success, non-zero if the pipeline failed to load or the run failed. See [exit codes](docs/reference/exit-codes.md).

<p align="center"><img src="assets/gifs/two-streams.gif" alt="orno sends NDJSON events on stdout to jq, Splunk or Datadog and tracing JSON on stderr to a log file, on separate lanes that never cross" width="100%"></p>

## Documentation

Documentation lives under [`docs/`](docs/README.md):

- [What is orno](docs/what-is-orno.md): the runtime contract, in plain English.
- [Install](docs/install.md): building, running, and verifying a setup.
- Tutorials: [Your first pipeline](docs/tutorials/first-pipeline.md), [Record and replay](docs/tutorials/record-replay.md), [Multi-agent PR review](docs/tutorials/multi-agent-pr-review.md).
- How-to: [MCP servers](docs/how-to/add-mcp-server.md), [Secrets](docs/how-to/pass-secrets.md), [State between calls](docs/how-to/pass-state-between-calls.md), [Budget](docs/how-to/tighten-budget.md), [Debugging](docs/how-to/debug-failure.md).
- Reference: [CLI](docs/reference/cli.md), [Pipeline JS](docs/reference/pipeline-js.md), [Tools](docs/reference/tools.md), [Events](docs/reference/events.md), [Errors](docs/reference/errors.md), [Environment variables](docs/reference/env-vars.md), [Exit codes](docs/reference/exit-codes.md).
- Explanation: [Strict agentic loops](docs/explanation/strict-agentic-loops.md), [Comparisons](docs/explanation/comparisons.md), [Security](docs/security.md).
- [Glossary](docs/glossary.md) and [FAQ](docs/faq.md).

Browsable, runnable example pipelines live in [`examples/`](examples/README.md), one folder per example.

## Changelog

See [`CHANGELOG.md`](CHANGELOG.md) for notable changes between releases.

## License

AGPL-3.0-only. See `Cargo.toml` for the canonical SPDX identifier.
