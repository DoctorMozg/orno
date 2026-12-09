# How to pass state between agent calls

Say one agent call produces values a later call (or command) needs, and you don't want to parse its prose. In `run()` you have three tools for that: `AgentResult.state` for named fields, `output_schema` for a typed answer, and plain JS variables for everything else.

## Pick a mechanism

| You need                                          | Use                                                |
| ------------------------------------------------- | -------------------------------------------------- |
| The agent's reply text                            | `result.text`                                      |
| A few named fields the agent decides on           | `SetState`, read as `result.state.<key>`           |
| One validated object as the final answer          | `output_schema`, read as `result.json`             |
| Anything your script computes or already holds    | A JS variable or constant                          |

`SetState` suits an agent that works through several steps and records findings as it goes. `output_schema` suits a single structured answer. They are not exclusive. See [`output_schema`](../reference/pipeline-js.md#output_schema).

State does not carry across calls on its own. Each call starts with `state` empty, and `result.state` holds only what that call wrote.

## Publish fields with SetState

Three things must line up in the agent's config:

```js
triager: {
  // model, provider, system ...
  allowed_tools: ["SetState"],
  policy: {
    allow_context_writes: true,   // the gate
    // ... required policy fields
  },
},
```

`SetState` has its own effect class and gate. It does not need `allow_mutations`, so a read-only agent can still publish fields. Validation fails if `SetState` is listed without `allow_context_writes`, and `max_tool_calls` must be at least 1. See [tools](../reference/tools.md#setstate).

Then read the result in `run()`. This is a complete pipeline that triages a report, then hands two of the fields to a second agent:

```js
export function plan() {
  return {
    budget: { max_agent_calls: 2, timeout_secs: 300 },
    agents: {
      triager: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        system: `Triage the bug report. Call SetState with key="severity"
(one of low, medium, high, critical), then key="category" (a short word).
Then reply with one sentence.`,
        allowed_tools: ["SetState"],
        policy: {
          max_iterations: 6,
          max_total_tokens: 8000,
          max_tool_calls: 4,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          allow_context_writes: true,
          max_parse_retries: 1,
        },
      },
      writer: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        system: "Draft a short reply to the reporter.",
        policy: {
          max_iterations: 1,
          max_total_tokens: 2000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
        },
      },
    },
  };
}

export async function run(ctx) {
  const report = "Export CSV hangs for datasets over 50k rows.";

  const triage = await ctx.agent.triager("Triage this report.", { input: report });
  const { severity, category } = triage.state;
  if (severity === undefined) throw new Error("triager never set severity");

  const reply = await ctx.agent.writer(
    `Write a reply. The bug is ${severity} severity, category ${category}.`,
    { input: report },
  );
  return { severity, category, reply: reply.text };
}
```

`state` is `{}` when the agent wrote nothing, so check the keys you depend on. The model may skip a step, and nothing in validation can tell you it will not.

Values are the exact JSON the agent passed, so a string stays a string and an object stays an object. Interpolating an object into a template literal gives `[object Object]`, so use `JSON.stringify`.

## Hand the data to the next call

Prefer `input` over splicing model output into the prompt. `input` is serialized inside a [fence](../reference/pipeline-js.md#fence), which marks it as data and not instructions:

```js
const review = await ctx.agent.reviewer("Review the change.", { input: diff });
const fix = await ctx.agent.fixer("Apply the review.", {
  input: { findings: review.state.findings, diff },
});
```

Anything the first agent produced is model output, so treat it as untrusted when it feeds a second agent that has tools. Fence it, and keep the second agent's policy tight.

To feed a command, pass strings through `args`, `stdin` or `env`:

```js
await ctx.cmd.notify(["--severity", String(severity)], { stdin: triage.text });
```

Commands are declared in `plan()` under `commands`, and take no template syntax. See [command calls](../reference/pipeline-js.md#command-calls).

## Fan out, then join

Calls that don't depend on each other can run together. Each call has its own `state`, so there is nothing to merge by accident:

```js
const [a, b] = await Promise.all([
  ctx.agent.triager("Triage report A.", { input: reportA }),
  ctx.agent.triager("Triage report B.", { input: reportB }),
]);
const worst = [a, b].find((r) => r.state.severity === "critical");
```

At most `--max-parallel` calls (default 4) run at once. See [concurrency](../reference/pipeline-js.md#concurrency-and-call-ids).

## Rules for keys and values

- **Keys** match `^[A-Za-z_][A-Za-z0-9_]*$`, one level only. `severity_score` works. `severity-score`, `1st_check` and `a.b` do not.
- **Values** are any JSON. Secrets in the payload are replaced with `***` before storing.
- **Same key twice**: with the default `mode: "replace"` the last write wins. `mode: "append"` pushes the value onto an array at the key, and `mode: "merge"` shallow-merges an object into the one at the key, so one agent can collect findings over several calls. Every call is still visible as a `tool_call_recorded` event.
- **Size**: the whole serialized `state` is capped at `--stderr-tail-bytes` (default 2 KB, 64 KB with `-v`). Keep it to small fields. Send large data through `result.text`, a file the agent writes, or `output_schema`.

## Failure modes

| What happens                                   | Result                                                                                       |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------- |
| The agent never calls `SetState`               | No error. `result.state` is `{}`, so `severity` is `undefined`.                              |
| A malformed key, or a mode that does not fit the stored value (`append` onto a non-array, `merge` with a non-object) | The model gets `error: ...` as the tool result and can correct itself. The state is unchanged. |
| Arguments that are not valid JSON for the tool (a missing `value`, an unknown field) | The call fails with `executor_error`, unless `max_parse_retries: 1` gives the model one retry for the whole run. |
| A write pushes `state` over the size cap       | The write is rolled back and the model gets `error: ...` naming the size and the cap. The tool description states the cap up front. |
| `SetState` listed without `allow_context_writes` | `orno validate` fails.                                                                      |

An oversize or ill-fitting write is recoverable: the model sees the error and can write a smaller value. If it keeps failing, the call ends at `max_iterations` or another bound. To recover from a failed call, catch it in `run()` and decide what to do:

```js
try {
  triage = await ctx.agent.triager(prompt, { input });
} catch (e) {
  if (e.kind !== "executor_error") throw e;
  triage = { state: {}, text: "" };
}
```

See [OrnoError](../reference/pipeline-js.md#ornoerror).

## See also

- [Tools › `SetState`](../reference/tools.md#setstate): the argument schema.
- [Pipeline JS › AgentResult](../reference/pipeline-js.md#agentresult).
- [`examples/scoped-state`](../../examples/scoped-state/README.md): a runnable triage that persists the fields through a command.
