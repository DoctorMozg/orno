# What is orno

orno is a CI-native runner for strict agentic loops. You write a pipeline as a JavaScript file and hand it to `orno run`. On stdout you get an NDJSON event log that records every decision, every tool call, every LLM exchange. A recording lets you replay any run without spending tokens.

orno isn't trying to be an agent framework. What it offers is a **contract**.

## A pipeline in one screen

```js
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: {
      greeter: {
        model: "openai/gpt-5",
        provider: "openrouter",
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
    },
  };
}

export async function run(ctx) {
  const reply = await ctx.agent.greeter("Say hello.");
  return { greeting: reply.text };
}
```

`plan()` declares everything the run may do. `run()` decides what to call and in which order. orno validates the plan before any call starts, and enforces it while the script runs.

## The contract

Every agent call enforces five guarantees at runtime. A breach ends the call and puts a typed event on the log.

1. **Bounded iteration.** `policy.max_iterations` caps how many times the agent loop can turn. Once the cap is hit, the call fails with `iteration_limit_exceeded`.
2. **Bounded tool surface.** `allowed_tools` is the closed set of names the model may call. Any other name ends the call, because the model and the runtime disagree about what exists.
3. **Bounded effects.** `policy.allow_mutations`, `policy.allow_network`, and `policy.allowed_domains` / `blocked_domains` gate what tools can actually do. A violation emits a `tool_denied` event, and the model sees the denial as a tool result. A `policy.sandbox` adds OS-level confinement for `Bash` on Linux.
4. **Bounded resources.** `policy.max_total_tokens` and `policy.max_tool_calls` cap LLM and tool consumption. `policy.max_subagent_depth` caps subagent depth. The run's `budget` adds ceilings across all calls, and `timeout_secs` bounds wall-clock time for the run and for each call.
5. **Bounded non-determinism.** Every agent and command call can be recorded (`orno run --record run.ndjson`). `orno replay` runs the script again and answers each call from the file, so the event stream and the output come out the same.

You can't switch these off. They aren't a default profile but the runtime contract every agent call honors, and there is no "raw mode."

## The pipeline shape

A pipeline file has two functions and up to two declarations:

- `plan(ctx)` is synchronous and returns the spec:
  - `budget`: run-level limits (agent calls, command calls, tokens, cost, wall clock).
  - `agents`: named agent configurations (model, system prompt, allowed tools, policy).
  - `commands`: fixed programs the script may run, as an `argv` array that never goes through a shell.
  - `mcp_servers`: Model Context Protocol servers, spawned at run start and shut down at run end. Stdio and streamable-HTTP transports are both supported.
- `run(ctx)` is async and drives the calls:
  - `await ctx.agent.<name>(prompt, { input })` runs the strict loop and resolves with `text`, `json`, `state` and `usage`.
  - `await ctx.cmd.<name>(args)` runs a command and resolves with `ok`, `exit_code`, `stdout` and `stderr`.
  - Plain `await` orders calls. `Promise.all` runs them in parallel, up to `--max-parallel`.
- `export const env = [...]` lists the environment names the script may read through `ctx.env`.
- `export const secrets = [...]` lists the credentials it may reference with `secret("NAME")`. A secret is redacted from every event, every log line and every recording.

The script runs in a sandboxed QuickJS VM with no `fetch`, timers, filesystem or `process`. Anything it needs from the outside goes through a declared command. That is what makes a run a function of its inputs and the answers to its calls.

## Multi-agent without peer-to-peer

orno's multi-agent model is recursive single-agent loops, not peer-to-peer messaging. A parent agent calls a child through the `subagent.<name>` tool. The child runs its own bounded loop under its own policy and returns its final answer to the parent, like any other tool result. Siblings have no chat channels between them.

A child can't relax its parent's effect policy, so a read-only parent can't delegate to a mutating child. `orno validate` enforces this.

## Hero surface: `plan` and `replay`

Two commands exist so that a pipeline can be reviewed and re-run without spending tokens.

**`orno plan`** loads the file, calls `plan()`, and prints the validated spec as one JSON document: defaults filled in, secrets as handles. No LLM calls, no network, no tool execution. Reviewers audit the worst-case ceiling (declared tools, effects, token and call limits, MCP dependencies) before anyone authorizes spend. It doesn't call `run()`, so it can't tell you which calls the script will make.

**`orno replay`** takes a recording written by `orno run --record` and runs `run()` again, answering every call from the file. It uses no live LLM, no network, no commands, and spawns no MCP servers. A call the recording can't answer ends the run with `replay_miss`, never a fallback to the live API.

`orno run --resume run.ndjson` is the third use of a recording: it replays calls while each one still matches, then goes live from the first miss. A run killed halfway picks up where it stopped.

## Stream discipline

`orno run` keeps two streams apart:

- **stdout** is the user-facing event log: NDJSON envelopes that downstream tools consume.
- **stderr** is internal observability: tracing JSON for log pipelines, including the script's `console.*` output.

Both streams stamp timestamps as RFC 3339 UTC, so they join on wall clock without any conversion. The exit code is `0` when `run()` returns within budget and non-zero on a load failure, an uncaught throw, or a run-level breach.

## What orno is not

- **Chat UI.** orno has no REPL, no streaming TUI, and no chat surface. It writes NDJSON to stdout and exits.
- **Vendor SDK.** Provider transport sits behind a single `LlmTransport` trait. Four providers are supported: `openrouter`, `openai`, `anthropic` and `ollama`.
- **Workflow engine.** A script can chain and fan out calls, but orno doesn't replace Temporal, Inngest, or Airflow at the orchestration layer. Use it inside CI for the AI-bounded leaf of a larger workflow.
- **General JavaScript runtime.** The VM has no I/O of its own, and `run()` has a wall-clock deadline.
- **"Autonomous agent."** Iteration, tools, effects, and resources are all bounded. Autonomy is what you authorize in the policy block, not the default.

## Where to go next

- [Install](install.md): get a working `orno` binary.
- [Pipeline JS reference](reference/pipeline-js.md): the full surface, every field.
- [`hello`](../examples/hello/): the smallest runnable example, and a good shape to copy from.
- [Glossary](glossary.md) and [FAQ](faq.md): vocabulary and common questions.
