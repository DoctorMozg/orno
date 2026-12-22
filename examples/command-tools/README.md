# `command-tools` lets an agent read Git history

The historian calls a declared `git log` command as the tool `cmd.git_log` and summarizes the recent commits by theme.

## Surface exercised

- `plan()` declares a fixed argv for `git log --oneline --no-decorate -n 20` and exposes the command as an agent tool.
- The agent lists `cmd.git_log` in `allowed_tools`. The tool declares `effect: "read_only"` and can append arguments, for example to limit the history to a path.
- Bubblewrap mounts the checkout read-only and runs the command offline. The agent's mutation and network permissions are off. Orno still connects to OpenRouter for model calls.
- `run(ctx)` invokes the historian and returns its summary and usage.

## Inputs

Run from the root of a regular Git checkout with a `.git` directory, on Linux with `git` and `bwrap` on `PATH` and bubblewrap permitted to start. The sandbox mounts `.`. In a linked worktree, `.git` is a file pointing to a Git directory outside that mount, so `git log` fails. Use the main checkout or a regular clone for the live example.

The pipeline declares no `env` or `secrets`. Live runs read `OPENROUTER_API_KEY` from the process environment.

## Run live

With `OPENROUTER_API_KEY` exported in your shell, run from the checkout root.

```bash
cargo run -p orno -- run examples/command-tools/pipeline.js
```

Stdout is an NDJSON event stream. The agent call appears as `historian#1`. The final `run_finished` event carries what `run()` returned in `output`, with `summary` and `tokens` fields.

## Inspect without spending tokens

Both commands evaluate the plan without starting the sandbox or calling OpenRouter. They work without provider credentials.

```bash
cargo run -p orno -- plan examples/command-tools/pipeline.js
cargo run -p orno -- validate examples/command-tools/pipeline.js
```

## Record and replay

```bash
cargo run -p orno -- run examples/command-tools/pipeline.js --record command-tools.ndjson
cargo run -p orno -- replay command-tools.ndjson
```

The recording step needs the live-run inputs above. Replay serves the recorded call without credentials, network access or a new `git log` subprocess. `--record` refuses to overwrite an existing file.

See [Pipeline JS](../../docs/reference/pipeline-js.md) for the API and [Command tools](../../docs/reference/tools.md#cmdname) for the tool contract.
