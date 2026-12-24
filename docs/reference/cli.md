# CLI reference

The `orno` binary has eight subcommands. Every subcommand exits `0` on success and non-zero on failure. See [exit codes](exit-codes.md).

```
orno <COMMAND> [OPTIONS]
```

`orno --help` and `orno <command> --help` print the same surface this page documents.

| Command                       | Purpose                                                        |
| ----------------------------- | -------------------------------------------------------------- |
| [`run`](#orno-run)            | Execute a pipeline.                                            |
| [`replay`](#orno-replay)      | Re-run a recorded run with no model, network or commands.      |
| [`validate`](#orno-validate)  | Evaluate `plan()` and check the spec.                          |
| [`plan`](#orno-plan)          | Print a masked JSON inspection of the validated spec.          |
| [`draft`](#orno-draft)        | Generate and validate a new pipeline file.                     |
| [`schema`](#orno-schema)      | Print the JSON Schema of the spec.                             |
| [`types`](#orno-types)        | Print TypeScript declarations for pipeline scripts.            |
| [`completions`](#orno-completions) | Print shell completions.                                  |

The `<PIPELINE>` argument is a [JS pipeline](pipeline-js.md). It must end in `.js` or `.mjs`. Any other path, a YAML pipeline included, is refused before it is read.

## orno run

Load the pipeline, call `plan()`, validate the spec, then call `run()`.

```
orno run <PIPELINE> [OPTIONS]
```

| Flag                              | Value     | Description                                                                                                                                                              |
| --------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `-e`, `--env <KEY=VAL>`           | `KEY=VAL` | Value for a name in the script's `export const env`. Repeatable, and the last flag wins. Refused for names in `export const secrets`, because argv leaks into shell history. A name the script does not declare is an error. |
| `--env-file <PATH>`               | path      | Dotenv file with values for the declared `env` names. Repeatable, and later files shadow earlier ones. A private file may also supply bindings declared in `secrets`. Any other undeclared key is ignored with a warning on stderr. |
| `--secrets-file <PATH>`           | path      | Dotenv file with values for the declared secrets. Repeatable, and later files shadow earlier ones. A key that is not declared in `secrets` is an error.                       |
| `-v`, `--verbose`                 | flag      | Bumps tracing to `debug` (unless `RUST_LOG` is set) and lifts the default `--stderr-tail-bytes` from 2 KB to 64 KB.                                                      |
| `--stderr-tail-bytes <BYTES>`     | integer   | Cap on captured stderr in failure diagnostics, and on similar bounded excerpts (event excerpts, `SetState` payloads, error text). Default `2048`, `65536` with `--verbose`. An explicit value always wins. |
| `--max-node-output-bytes <BYTES>` | integer   | Cap on a command's captured `stdout` and `stderr`, per stream. Default 8 MiB. Past the cap the prefix is kept, the child keeps running, and one `node_output_truncated` event is emitted per stream. |
| `--max-parallel <N>`              | integer   | Most `ctx.agent`, `ctx.cmd`, `ctx.worktree.create` and `ctx.merge` calls in flight at once, and the rest wait in call order. Default 4. Accepts 1 to 4294967295; `0` is refused.                                                      |
| `--progress`                     | flag      | Show call starts, finishes, and counts by phase on stderr. |
| `--record <PATH>`                 | path      | Write every agent and command call to this file for `orno replay` and `--resume`. Fails if the file exists. The file is created with mode 0600. Refused before any effect when privacy rules or secret redaction would change the plan's [`workflow`](pipeline-js.md#recording-replay-and-resume): `the plan's workflow name is not safe to store in a recording`. |
| `--resume <PATH>`                 | path      | Answer calls using the [recording's matching rules](pipeline-js.md#recording-replay-and-resume), then run live from the first miss. Keeps the recorded run id and clock. Defers MCP server startup until the first live agent call after a miss, so an all-hit resume—or a resume with only non-agent misses when the run makes no subsequent live agent call—starts zero MCP processes. Refuses a recording from an earlier format, or one whose host or workflow does not match the plan, as `orno replay` does. Does not check the script hash or the recorded positions, so a recording with a missing position plays live from its first miss. Add `--record` to save the combined run. |

Each dotenv file is limited to 1 MiB. On Unix, use mode `0600` for `--secrets-file` and any `--env-file` that contains a declared secret. A file with mode `0644` can supply declared environment values. The dialect supports `KEY=VAL` lines, `#` comments, an optional `export ` prefix, and multiline single or double quotes. Single-quoted values are literal. In double quotes, `\n` represents a newline. Orno does not expand variables.

Order of work: load and `plan()`, validate, resolve secrets, check agent endpoints, prepare sandboxes (needs `bwrap`), and check that `git.repo` lies in a git work tree (only with a [`git` block](pipeline-js.md#git), and it needs `git` on `PATH`). Resume inputs are opened before runtime preflight. The LLM transport is prepared before creating `--record` and starting MCP servers. On a normal or `--record` run, a failure during pre-run setup before MCP servers start emits no events: stdout stays empty and the error goes to stderr. If eager MCP startup fails, Orno emits MCP lifecycle events and a terminal `run_finished` event with `mcp_server_failed`. On `--resume`, MCP server startup is deferred until the first live agent call after a miss rather than running during pre-run setup; a deferred MCP startup failure occurs after `run_started` and surfaces as a live agent executor failure. The run emits `run_finished` after settling calls, draining MCP servers, finishing worktree cleanup and synchronizing its recording.

### Streams

- **stdout**: [`EventEnvelope`](events.md) NDJSON. Downstream tools consume this.
- **stderr**: `tracing` JSON logs, including the script's `console.*` output, plus a final `error: ...` line on failure.

Events and tracing logs use RFC 3339 UTC timestamps and can be joined on wall clock. With `--progress`, stderr also includes human-readable lines prefixed with `progress`. For a JSON log consumer, leave that flag off.

### Examples

```bash
# run a pipeline with an env binding and a secrets file
orno run examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main --secrets-file .env.secrets

# record a run, then resume after a crash and save the combined run
orno run pipeline.js --record run.ndjson
orno run pipeline.js --resume run.ndjson --record run2.ndjson

# two calls at a time, verbose diagnostics
orno run pipeline.js --max-parallel 2 -v
```

## orno replay

Re-run a recorded run. No LLM calls, no network, no MCP servers, no commands: every call is answered from the recording.

```
orno replay <RECORDING> [--script <PATH>] [--progress]
```

| Argument / flag   | Required | Description                                                                                                       |
| ----------------- | -------- | ----------------------------------------------------------------------------------------------------------------- |
| `<RECORDING>`     | yes      | A file written by `orno run --record`, or by the Python or Node.js SDK's `record` option.                          |
| `--script <PATH>` | no       | The pipeline file, when it is not at the path the recording names (resolved from the recording's directory). When the recording names a script, the file's BLAKE3 hash must equal the recorded one. Required for a recording made by an SDK host, which names no script. Without it replay fails with `` `<RECORDING>` was recorded by python; pass --script <pipeline.js> `` (or `node`). |
| `--progress`     | no       | Show replayed calls and counts by phase on stderr. |

The recorded `env` values are used, secrets are masked, and the recorded run id and clock are reused. A call the recording cannot answer ends the run with `run_finished.error.kind: "replay_miss"` and exit `1`. A recording closed by graceful cancellation replays to its recorded interruption boundary and also exits `1`. See [Recording, replay and resume](pipeline-js.md#recording-replay-and-resume).

Replay refuses before it emits any event, with stdout empty and exit `1`, when:

- the recording is from an earlier format: `it is version 1; record the run again with this build`.
- the script changed since it was recorded: `` `<PATH>` changed since it was recorded ``.
- its host or workflow does not match the plan: `cannot be played here: ...`, with the reasons listed under [Recording, replay and resume](pipeline-js.md#recording-replay-and-resume).
- a shutdown event has no position: `a shutdown event has no position`.
- an event recorded before or after the script carries a position: `a positioned event is outside the shutdown phase`.
- any position is missing: `position N is missing`. Torn recordings from a killed run and recordings whose calls carry no positions are checked the same way.
- a recording that holds shutdown events uses one position twice, across two calls, a call and an event, or two events: `position N is used twice`. A missing position is reported first. A recording without shutdown events is not refused for calls that share a position; its calls replay as call blocks.

Use `orno run --resume` for a recording with a missing or repeated position, or record the run again.

```bash
orno replay run.ndjson
```

## orno validate

Evaluate `plan()` and run the full spec validation without running anything.

```
orno validate <PIPELINE> [-e KEY=VAL]... [--env-file PATH]...
```

`-e` and `--env-file` behave as in [`orno run`](#orno-run) and are the only options. On success it prints `ok: agents=<n> mcp_servers=<n> commands=<n>` to stdout. Warnings print to stderr as `warning: ...`. On failure it prints a diagnostic to stderr and exits `1`. Invalid plans get a generic validation error that omits spec values and field details. No events are emitted, no secret needs a value, and neither `bwrap` nor a git repository is needed.

A declared `env` name with no value is an error, since `plan()` may read it. It also rejects an unknown `provider`, a file tool (`Read`, `Write`, `Edit`, `Grep`, `Glob`) with no `policy.roots`, and a module without a `run` export.

## orno plan

Print a masked inspection of the validated spec that `plan()` returned.

```
orno plan <PIPELINE> [-e KEY=VAL]... [--env-file PATH]...
```

Same options as `validate`. Stdout is one pretty-printed JSON document with sorted keys and defaults filled in. Secret handles stay as references. Orno masks literal credentials and recognized secret values in inspected fields. Middleware inspection shows effective settings and stage order, with privacy rules summarized by count. The inspection is intended for review. Use the original pipeline to run it. No LLM call, network or tool execution happens.

```bash
orno plan examples/hello/pipeline.js
```

## orno draft

Ask an explicitly selected model for a self-contained workflow.

```
orno draft <GOAL> --provider <PROVIDER> --model <MODEL> --output <PATH>
```

The provider uses its [usual credentials](env-vars.md#provider-credentials). The output path must end in `.js` or `.mjs` and its parent directory must already exist. Orno evaluates and validates the draft's `plan()` in a private directory. Validation errors go back to the model for up to three attempts total. Only a validated draft is published, and an existing output path is an error.

Orno accepts plain JavaScript or a reply that starts with a triple-backtick fence, optionally tagged `js` or `javascript`. When it finds the closing fence, it uses the code inside and ignores any commentary that follows.

On success, stdout contains one JSON document with `path`, `rounds`, and the resolved `plan`. On failure, stdout stays empty and stderr carries the error. Review the source for behavior and dependencies used by `run()` before invoking `orno run`.

## orno schema

The JSON Schema of the spec `plan()` returns, on stdout.

```
orno schema
```

It takes no arguments. The output is generated from the in-tree types and is the source of truth for field shapes. The repository copy is regenerated with:

```bash
cargo run -p orno -- schema > schemas/pipeline.schema.json
```

## orno types

Emit the TypeScript declarations for pipeline scripts.

```
orno types
```

```bash
orno types > orno.d.ts
```

The file declares the `orno` module, `PlanCtx`, `RunCtx`, `AgentResult`, `CmdResult`, `OrnoError` and every spec type. See [Editor support](pipeline-js.md#editor-support).

## orno completions

Print shell completions to stdout.

```
orno completions <SHELL>
```

`<SHELL>` is one of `bash`, `elvish`, `fish`, `powershell`, `zsh`.

```bash
orno completions bash > /etc/bash_completion.d/orno
orno completions zsh  > "${fpath[1]}/_orno"
orno completions fish > ~/.config/fish/completions/orno.fish
```

## See also

- [Pipeline JS](pipeline-js.md): the file format `<PIPELINE>` takes.
- [Exit codes](exit-codes.md), [environment variables](env-vars.md), [events](events.md).
