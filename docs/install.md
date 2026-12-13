# Install

orno is a Rust workspace with two crates: `orno-core` (library) and `orno` (the binary, in `crates/orno-cli/`). The CLI is the user-facing entry point.

## Prerequisites

- A Rust toolchain at MSRV 1.98.1 or later. The repo pins the channel via `rust-toolchain.toml`, so a `rustup`-managed install picks the right toolchain automatically once you `cd` into the workspace.
- A working `git` for examples that consume git history (`commit-digest`, `release-notes`, `pr-review`).
- Optional: `npx` (Node) for the stdio MCP examples that spawn `@modelcontextprotocol/server-filesystem` or `@modelcontextprotocol/server-github`.
- Optional: an `OPENROUTER_API_KEY` if you want to run examples against a real LLM.
- Optional: [bubblewrap](https://github.com/containers/bubblewrap) (`bwrap` on `PATH`), Linux only, for pipelines that declare a `sandbox`. `orno validate` and `orno plan` never need it.

Pipelines are JavaScript files, but you don't install Node to run them. The script runs in a QuickJS VM that is vendored into the binary.

## Install a release binary

```bash
curl --proto '=https' --tlsv1.2 -fsSL https://raw.githubusercontent.com/DoctorMozg/orno/v3.0.0/install.sh | ORNO_VERSION=v3.0.0 bash
```

The script pulls `orno` from GitHub Releases into `${CARGO_HOME:-$HOME/.cargo}/bin`. Set `ORNO_INSTALL_DIR=/path/to/bin` to change the destination or `ORNO_VERSION=v3.0.0` to pin a version. Without `ORNO_VERSION` it installs the release GitHub marks Latest, which stays on 2.x. Supported targets: `x86_64-unknown-linux-musl` and `aarch64-unknown-linux-musl` (static, for any Linux distribution), `aarch64-apple-darwin`, and `x86_64-pc-windows-msvc` (via Git Bash). Releases before v2.3.0 ship only `x86_64-unknown-linux-gnu` for Linux, which the script picks for those versions.

## Install from crates.io

```bash
cargo install orno
```

This builds the `orno` crate with Rust 1.98.1 or newer and puts the binary in `${CARGO_HOME:-$HOME/.cargo}/bin`. Use it on platforms without a release binary. Add `--version 3.0.0` to pin a version.

## Install the Python or Node.js SDK

```bash
python -m pip install orno
npm install @doctormozg/orno
```

The packages include the CLI and a callback API, with type definitions for
plans, run contexts, and middleware. Use Python 3.11 or later, or Node.js 18.19
or later. See the [SDK examples](../examples/sdk-pipelines.md) for the supported
worker targets and a runnable pipeline for each language.

## Build from source

```bash
git clone https://github.com/DoctorMozg/orno.git
cd orno
cargo build --release -p orno
./target/release/orno --help
```

For development you can run the binary through cargo without building a release artifact:

```bash
cargo run -p orno -- --help
cargo run -p orno -- validate examples/hello/pipeline.js
```

`validate` needs no API key and prints `ok: agents=1 mcp_servers=0 commands=1` for the hello example.

## Verify the install

A clean working tree should pass orno's full quality gate:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
cargo deny check
cargo machete
typos
cargo doc --workspace --all-features --no-deps
```

You don't need the supplemental tools (`cargo deny`, `cargo machete`, `typos`) to use orno. You need them to *contribute* to it. See the repo-root `CONTRIBUTING.md` once it lands.

## Smoke-test against the dummy transport

`examples/hello/pipeline.js` calls a real LLM via OpenRouter, but you can exercise it against a deterministic dummy transport without needing a key. The dummy transport only exists in a build with `--features test-transport`. Release binaries and a plain `cargo install` ignore `ORNO_TEST_LLM_TRANSPORT`:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -p orno --features test-transport -- run examples/hello/pipeline.js
```

You should see NDJSON event envelopes on stdout, one `node_started` / `node_finished` pair each for the `today#1` command and the `greeter#1` agent, terminating in a `run_finished` envelope with `"ok": true` whose `output` is what `run()` returned.

## Smoke-test against a real LLM

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/hello/pipeline.js
```

The key is read from the process environment (or from `--secrets-file`) when an agent's `provider` is `openrouter`. orno redacts it from every event body, tracing line and recording.

To keep the run for later, add `--record run.ndjson`, then `orno replay run.ndjson` runs it again offline.

## Editor support

```bash
orno types > orno.d.ts
```

Point `jsconfig.json` or `tsconfig.json` at `orno.d.ts` for completion on `plan()`, `ctx` and the `orno` module, and add `// @ts-check` to a pipeline for type errors in the editor.

## Set up shell completions

```bash
orno completions bash > /etc/bash_completion.d/orno
orno completions zsh  > "${fpath[1]}/_orno"
orno completions fish > ~/.config/fish/completions/orno.fish
```

The `completions` subcommand also supports `elvish` and `powershell`.

## Where to go next

- [What is orno](what-is-orno.md): the runtime contract, in plain English.
- [Pipeline JS reference](reference/pipeline-js.md): every field of the spec, the `ctx` API and the `orno` module.
- The per-example READMEs under [`../examples/`](../examples/README.md) hold runnable shapes to copy from.
