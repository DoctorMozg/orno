# orno documentation

orno is a CI-native runner for strict agentic loops. This directory holds the documentation set. The [top-level README](../README.md) holds the elevator pitch.

## Start here

1. [What is orno](what-is-orno.md): the runtime contract, in plain English.
2. [Install](install.md): building, running, and verifying a setup.
3. The [`hello`](../examples/hello/) example: the smallest pipeline that runs end to end.

## Tutorials

End-to-end walkthroughs. If you're new to orno, work through them in order.

- [Write a JavaScript pipeline](tutorials/first-js-script.md). Validate, run, and replay a command-only script without an API key.
- [Your first agent pipeline](tutorials/first-pipeline.md). Pass command output to an agent and return its answer.
- [Record and replay a run](tutorials/record-replay.md): record a run, replay it offline, and resume a killed one.
- [Multi-agent PR review](tutorials/multi-agent-pr-review.md): `subagent.<name>` delegation and the compose-down rule.

## How-to guides

Task-shaped recipes. Pick the one that matches what you're trying to do.

- [Add an MCP server](how-to/add-mcp-server.md): stdio + streamable-HTTP recipes.
- [Use external tools](how-to/use-external-tools.md). Set up search, GitHub, and browser tools,
  fixed API commands, and CI approvals.
- [Pass secrets](how-to/pass-secrets.md): `export const secrets`, `secret()` handles, redaction, provider keys.
- [Pass state between calls](how-to/pass-state-between-calls.md): `SetState`, `result.state` and plain JS variables.
- [Tighten the budget](how-to/tighten-budget.md): sizing the run budget and per-agent ceilings.
- [Benchmark middleware](how-to/benchmark-middleware.md). Reproduce the loopback matrix and check local comparator availability.
- [Debug a failed run](how-to/debug-failure.md): reading the streams, identifying the failure kind, replaying a recording.
- [Run parallel coders](how-to/run-parallel-coders.md): one agent per git worktree, landed through the merge queue behind a test command.
- [Generate a pipeline](how-to/generate-a-pipeline.md): have a model draft `pipeline.js`, then review it before `orno run`.
- [Upgrade from 2.3 to 3.0](how-to/upgrade-to-3.md): pins, pipeline and SDK changes, old recordings.
- [Embed orno-core](how-to/embed-orno-core.md): drive `LoopAgent` from Rust with your own history store, hooks, cancellation and MCP servers.

## Reference

Mechanical specs of every public surface, for looking something up. The explanation layer is where to go to understand it.

- [CLI](reference/cli.md): every subcommand and its flags.
- [Pipeline JS](reference/pipeline-js.md): the pipeline file, covering `plan()`, `run()`, worktrees and the merge queue, the `orno` module, recording and replay.
- [Middleware](reference/middleware.md). Configure the five opt-in controls and inspect their effective policy.
- [Tools](reference/tools.md): every builtin tool, its arguments, and its effect class.
- [Events](reference/events.md): wire format of the NDJSON event stream.
- [Errors](reference/errors.md): typed error enums and their causes.
- [Environment variables](reference/env-vars.md): variables orno reads at the runtime boundary.
- [Exit codes](reference/exit-codes.md): what each non-zero exit means.

The canonical JSON Schema of the spec `plan()` returns lives at `schemas/pipeline.schema.json` and is regenerated via `cargo run -p orno -- schema`. `orno types` prints the matching TypeScript declarations. When the schema and `pipeline-js.md` disagree, the schema wins.

## Explanation

These explain *why* orno is shaped the way it is.

- [Strict agentic loops](explanation/strict-agentic-loops.md): what makes the runtime contract *strict*, and why each dimension is shaped the way it is.
- [Comparisons](explanation/comparisons.md): how orno relates to LangGraph, Inngest, Temporal, n8n, multi-agent frameworks, and provider SDKs.
- [Security](security.md): threat model, what orno protects, what it doesn't, the bubblewrap sandbox, and recommended deployment shapes.

## Examples

Browsable, runnable example pipelines live in [`../examples/`](../examples/README.md), one folder per example. Each example folder ships its own README with the surface exercised and the inputs needed.

## Quick references

- [Glossary](glossary.md): vocabulary in one page.
- [FAQ](faq.md): common questions and recipes.
