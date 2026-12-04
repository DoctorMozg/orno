# Your first pipeline

This tutorial writes, validates and runs the smallest pipeline that exercises a real agent loop: one command call, one agent call, a value returned from `run()`. By the end you'll know what each part of a pipeline file does and how to read a run's output.

**Time:** 10 minutes. **Prerequisites:** a Rust toolchain (MSRV 1.95) and a checkout of orno. Steps 1 to 4 need no API key and no network. See [Install](../install.md) if you haven't built orno yet.

## What you'll build

One agent that says hello to a target, and one command that supplies today's date. No tools, no MCP, no network.

## Step 1: Write the pipeline

One JavaScript module is a whole pipeline: `plan()` declares what the run may use, and `run()` makes the calls. Save this as `hello.js` in the root of your orno checkout. The commands below say `orno`. From a checkout, read that as `cargo run -q -p orno --`.

```js
export const env = ["TARGET"];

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
          on_parse_error: "fail",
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
    `Say hello to ${ctx.env.TARGET} in one sentence and mention that today is ${date.stdout.trim()}.`,
  );
  return { greeting: reply.text, usage: reply.usage };
}
```

A quick tour:

- `export const env = ["TARGET"]` lists the environment names the script may read. They arrive as `ctx.env.TARGET`. Any other name throws, so the script cannot read your whole environment.
- `plan()` runs once, synchronously, before anything else. It returns a plain object: the run `budget`, the `agents`, and the `commands`. Nothing in it executes.
- `budget` caps the whole run. `max_agent_calls` and `timeout_secs` are required.
- `agents.greeter` configures one agent. `model` and `provider` pick the LLM, `system` is its system prompt, and `allowed_tools: []` is the closed set of tools it may call. Empty means none.
- `commands.today` is a fixed program. A command never goes through a shell, and `run()` can only call commands declared here.
- `run(ctx)` is an async function. `ctx.cmd.today()` runs the command and `ctx.agent.greeter(prompt)` runs the agent loop. Template literals are plain JavaScript: there's no template engine.

The `policy` block is required on every agent. It holds the strictness dimensions:

| Knob                              | Meaning                                                                                      |
| --------------------------------- | -------------------------------------------------------------------------------------------- |
| `max_iterations: 1`               | The loop runs at most one cycle. After one model turn it ends.                               |
| `max_total_tokens: 1000`          | Input plus output tokens across the call, capped at 1000.                                    |
| `max_tool_calls: 0`               | Zero tool calls. The agent can answer but cannot invoke anything.                            |
| `max_subagent_depth: 0`           | No subagents. This agent cannot delegate.                                                    |
| `allow_mutations`, `allow_network`| Both `false`. Even if a tool were listed, it couldn't change anything or reach the network.  |
| `on_parse_error: "fail"`          | Malformed tool arguments end the call. The other choice is `"retry_once"`.                   |

Every field is documented in [Pipeline JS](../reference/pipeline-js.md#plan).

## Step 2: Validate without spending tokens

```bash
orno validate hello.js -e TARGET=README.md
```

```text
ok: agents=1 mcp_servers=0 commands=1
```

`validate` loads the module, calls `plan()` and checks the returned spec against the schema and the semantic rules. It never calls the model and never runs `run()`.

`-e TARGET=README.md` supplies a value for the declared `env` name. Leave it off and validation stops early, because `plan()` is allowed to read `ctx.env`:

```text
error: env var `TARGET` is declared in `export const env` but has no value; set it in the process environment, with `-e TARGET=...`, or in an `--env-file`
```

Now break the policy on purpose. Rename `max_iterations` to `max_iters` in a copy of the file and validate it:

```text
error: validating the spec from `short.js`: pipeline validation failed: 2 errors:
  - agents.greeter.policy: "max_iterations" is a required property
  - agents.greeter.policy: Additional properties are not allowed ('max_iters' was unexpected)
```

Every problem is reported at once, with a field path. Unknown keys are rejected everywhere in the spec, so a misspelled key never silently falls back to a default.

## Step 3: Preview the spec with `plan`

`orno plan` prints the validated spec, with every default filled in:

```bash
orno plan hello.js -e TARGET=README.md | jq '{budget, tools: .agents.greeter.allowed_tools, commands: (.commands | keys)}'
```

```json
{
  "budget": {
    "max_agent_calls": 1,
    "max_cmd_calls": 1,
    "max_cost_usd": null,
    "max_total_tokens": null,
    "timeout_secs": 120
  },
  "tools": [],
  "commands": [
    "today"
  ]
}
```

Everything a reviewer cares about is in one document: the model, the tool list, the effects, the token and call ceilings. Keys are sorted and secrets appear as handles, so two runs print the same bytes and you can diff the output between commits. No model call happens.

## Step 4: Run without an API key

orno has a deterministic dummy LLM transport for smoke tests. It's compiled in only with the `test-transport` feature, so run from a source checkout. A release binary ignores the variable and calls the real API:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -q -p orno --features test-transport -- run hello.js -e TARGET=README.md
```

Stdout is an NDJSON event stream. A run of this pipeline has the same shape every time:

```text
run_started
node_started          today#1    (node_kind: cmd)
node_finished         today#1    ok: true
node_started          greeter#1  (node_kind: agent)
agent_iteration_started
llm_request_started
llm_response_received
node_finished         greeter#1  ok: true
run_finished          ok: true
```

Each `ctx.cmd` or `ctx.agent` call is a node with the id `<name>#<n>`, where `n` counts calls of that name from 1. The ids are the same on every run of the same script, which is what recordings key on in the [next tutorial](record-replay.md). Every envelope also carries `schema_version`, a strictly increasing `seq`, and an RFC 3339 UTC `timestamp`.

## Step 5: Read what `run()` returned

The last event, `run_finished`, carries the value your `run()` returned as `output`:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -q -p orno --features test-transport -- run hello.js -e TARGET=README.md \
  | jq 'select(.event.type == "run_finished") | .event.output'
```

```json
{
  "greeting": "[dummy] model=openai/gpt-5 prompt=\"Say hello to README.md in one sentence a\"",
  "usage": {
    "input_tokens": 0,
    "output_tokens": 0
  }
}
```

The dummy transport echoes the start of the prompt and reports zero tokens. `reply.text` is the agent's final answer and `reply.usage` the tokens it spent. A command result has `stdout`, `stderr`, `exit_code` and `ok` instead. See [AgentResult](../reference/pipeline-js.md#agentresult) and [CmdResult](../reference/pipeline-js.md#cmdresult).

`output` is redacted, and it is absent when `run()` returns `undefined` or `null`.

## Step 6: Run against a real LLM

Get an OpenRouter API key (https://openrouter.ai), then:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
orno run hello.js -e TARGET=README.md
```

The stream has the same shape as the dummy run. `content_excerpt` on `llm_response_received` now holds the model's reply, and `usage` holds real token counts.

orno reads the provider key (`OPENROUTER_API_KEY` for `provider: "openrouter"`) from the process environment and redacts it from every event. You don't need to declare it. To keep it in a file instead, add `export const secrets = ["OPENROUTER_API_KEY"];` to the pipeline and pass `--secrets-file .env.secrets`, a dotenv file with `chmod 600`. A key in a secrets file that the script doesn't declare is an error. See [environment variables](../reference/env-vars.md) for the other providers.

## Step 7: Keep the streams apart

`orno run` writes two separate streams:

- **stdout** carries the NDJSON events you just read with `jq`. It's the public, versioned wire format.
- **stderr** carries internal `tracing` JSON, including anything the script prints with `console.log`, plus a final `error: ...` line when the run fails.

A pipe like `orno run hello.js -e TARGET=README.md | downstream-tool` sees only events, and `2>tracing.log` captures the rest. Both streams use the same timestamp format, so they join on wall clock.

## What you've learned

- Pipelines are JavaScript modules: `plan()` returns the spec and `run(ctx)` drives the calls.
- Every agent declares a `policy`, and every run declares a `budget`.
- `export const env` is the only way the script reads your environment.
- `orno validate` and `orno plan` check and preview the spec without spending tokens.
- `orno run` writes events to stdout, and `run_finished.output` is what `run()` returned.

## Next steps

- [Record and replay a run](record-replay.md): record a run into a file and replay it offline.
- [Multi-agent PR review](multi-agent-pr-review.md): delegate with `subagent.<name>`.
- [How-to guides](../how-to/): task-shaped recipes for secrets, MCP, budgets and debugging.
- [Pipeline JS reference](../reference/pipeline-js.md): every field and default.
