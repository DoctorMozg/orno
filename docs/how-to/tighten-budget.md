# How to tighten the budget

Bound what a pipeline can spend before it runs, and find out which limit tripped when one does.

## Three layers of limits

Limits live at three levels. The inner ones fail one call. The outer ones end the run.

| Layer     | Where                                          | Bounds                                                                 | A breach                                             |
| --------- | ---------------------------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------- |
| Run       | `plan().budget`                                | Agent calls, command calls, tokens, USD, wall clock for the whole run | Ends the run. `run()` is never answered.             |
| Agent     | `agents.<name>.policy`                         | Iterations, tokens, tool calls, USD, subagent depth for one call and its subagents | Fails that call. `run()` can catch it. |
| Call      | `{ timeout_secs }` on `ctx.agent`/`ctx.cmd`, or on a command | Wall clock for one call                                | Fails that call with `timed_out`.                    |

All of them are checked and enforced by orno, not by the model. The fields are in [Pipeline JS › budget](../reference/pipeline-js.md#budget) and [policy](../reference/pipeline-js.md#policy).

## A budgeted pipeline

```js
export function plan() {
  return {
    budget: {
      max_agent_calls: 3,
      max_cmd_calls: 2,
      max_total_tokens: 60000,
      max_cost_usd: 0.25,
      timeout_secs: 600,
    },
    agents: {
      reviewer: {
        model: "anthropic/claude-haiku-4.5",
        provider: "openrouter",
        price: { input_usd_per_mtok: 1.0, output_usd_per_mtok: 5.0 },
        allowed_tools: ["Read", "Grep"],
        policy: {
          max_iterations: 8,
          max_total_tokens: 30000,
          max_tool_calls: 15,
          max_subagent_depth: 0,
          max_cost_usd: 0.1,
          allow_mutations: false,
          allow_network: false,
          roots: ["."],
          on_parse_error: "retry_once",
        },
      },
    },
    commands: {
      tests: { argv: ["cargo", "test", "--quiet"], timeout_secs: 300 },
    },
  };
}

export async function run(ctx) {
  const review = await ctx.agent.reviewer("Review the change.", { timeout_secs: 120 });
  console.log("review usage", JSON.stringify(review.usage));
  return review.text;
}
```

`max_cost_usd` needs a `price` on every agent: orno has no built-in price table, so the numbers are yours and cannot go stale. Prices are USD per million tokens, and `price` also makes `result.usage.cost_usd` appear. An agent-level `policy.max_cost_usd` needs a `price` on that agent and on every agent it can reach through `subagent.*`.

## Step 1: Read the ceiling with `orno plan`

`orno plan` prints the validated spec as JSON, and calls no model. It is the review artifact: everything you can spend is in it.

```bash
orno plan pipeline.js | jq -c '.budget'
```

```json
{"max_agent_calls":3,"max_cmd_calls":2,"max_cost_usd":0.25,"max_total_tokens":60000,"timeout_secs":600}
```

Two numbers worth computing. Each agent call can spend up to that agent's `policy.max_total_tokens`, so a loose upper bound on tokens is the most expensive agent times `max_agent_calls`:

```bash
orno plan pipeline.js | jq '.budget.max_agent_calls as $n
  | ([.agents[].policy.max_total_tokens] | max) * $n'
# 90000
```

The run's own `max_total_tokens` (60000 above) and `max_cost_usd` cut that down, which is the point of having them. Set at least one of the two, or the ceiling is only as tight as the product above.

## Step 2: Size the knobs

Set each limit a bit above the peak you have seen. Without data, start from the agent's shape.

**Tool-free agent** (classifier, summarizer):

```js
policy: { max_iterations: 1, max_total_tokens: 5000, max_tool_calls: 0, max_subagent_depth: 0, /* ... */ }
```

One turn and no tools: the most it can spend is one round trip.

**Read-only agent** (`Read`, `Grep`, `WebFetch`):

```js
policy: { max_iterations: 6, max_total_tokens: 30000, max_tool_calls: 15, max_subagent_depth: 0, /* ... */ }
```

**Mutating agent** (`Edit`, `Write`, `Bash`):

```js
policy: { max_iterations: 20, max_total_tokens: 200000, max_tool_calls: 80, max_subagent_depth: 0, /* ... */ }
```

Coding agents probe for several turns before they commit to a change.

**Parent with subagents**:

```js
policy: { max_iterations: 10, max_total_tokens: 160000, max_tool_calls: 130, max_subagent_depth: 1, /* ... */ }
```

Size a parent to hold every child's caps plus its own turns, because the children's tokens and tool calls are charged to it. These numbers fit three read-only children at 40k tokens and 40 calls each.

Each snippet is the budget part of a `policy`. The required `allow_*` and `on_parse_error` fields still apply.

Rules that decide the numbers:

- `max_iterations` is per loop. A subagent has its own.
- `max_total_tokens` and `max_tool_calls` cover the agent and its whole subagent tree. A child's spend counts against the parent and every ancestor, and the child's own cap applies on top.
- `max_tool_calls` must be at least 1 when the agent has tools or an `output_schema`, since `Respond` counts as a call.
- `max_subagent_depth` is the number of delegation levels left below the agent. A child needs a strictly smaller depth than its parent.

## Step 3: Watch the real spend

Every `llm_response_received` event carries that request's usage, and `cost_usd` when the agent has a `price`:

```bash
orno run pipeline.js --record run.ndjson 2> trace.log \
  | jq -c 'select(.event.type == "llm_response_received")
           | {node: .event.node_id, tokens: .event.usage.total_tokens, usd: .event.cost_usd}'
```

```json
{"node":"reviewer#1","tokens":2150,"usd":0.0031}
{"node":"reviewer#1","tokens":2832,"usd":0.0039}
```

`usage` is `null` when a provider omits token counts. The token cap cannot charge such a response, so orno logs a warning and the cap is weaker for that call.

In the script, `result.usage` is `{ input_tokens, output_tokens, cost_usd? }` for the call and its subagents. Log it, or sum it to keep your own limit:

```js
let spent = 0;
for (const file of files) {
  const r = await ctx.agent.reviewer("Review this file.", { input: file });
  spent += r.usage.cost_usd ?? 0;
  if (spent > 0.05) break;
}
```

`run()` cannot read the run's total directly, so a loop like this is where you keep a limit softer than `budget.max_cost_usd`.

## Step 4: Read a breach

Find what tripped:

```bash
jq -c 'select(.event.type == "node_finished" and .event.ok == false) | .event' events.ndjson
jq -c 'select(.event.type == "run_finished") | .event' events.ndjson
```

An agent-level breach fails the call:

```json
{
  "type": "node_finished",
  "node_id": "reviewer#1",
  "node_kind": "agent",
  "ok": false,
  "failure": { "kind": "budget_exceeded", "budget_kind": "tokens" }
}
```

`budget_kind` is `tokens`, `tool_calls` or `cost` here. Running out of loop turns is its own kind, `iteration_limit_exceeded` with `max_iterations`. The script sees both as an `OrnoError` with the same `kind`, so it can handle them:

```js
try {
  review = await ctx.agent.reviewer(prompt, { input: diff });
} catch (e) {
  if (e.kind !== "budget_exceeded" && e.kind !== "iteration_limit_exceeded") throw e;
  review = null; // decide: skip, retry with a smaller input, or fail
}
```

A run-level breach is different. `agent_calls`, `cmd_calls`, `worktrees` and `wall_clock` stop the run without starting the call or answering the script, and a call that crosses the run's token or cost cap ends the run the same way. No `catch` sees it. The cause is `run_finished.error`:

```json
{ "kind": "budget_exceeded", "budget_kind": "cost" }
```

The run exits `1`, and calls still in flight finish `ok: false` with `cancelled`. The full list of `budget_kind` values: `tokens`, `tool_calls`, `cost`, `agent_calls`, `cmd_calls`, `wall_clock`, `worktrees`.

## Step 5: Tighten what is too loose

After a few representative runs, set each limit to the observed p99 plus 20 percent:

```
new_limit = ceil(observed_p99 * 1.2)
```

If a reviewer never used more than 24,000 tokens over 50 runs, `max_total_tokens: 30000` leaves room for ordinary variance and little for a runaway. A run that suddenly needs 50,000 trips the cap, and you investigate the spike with the recording instead of paying for it.

To measure, sum `usage.total_tokens` per node from the `llm_response_received` events of a few runs, or log `result.usage` from the script.

## Step 6: Wall clock

Wall clock is not an agent policy field. Three places set it:

- `budget.timeout_secs` bounds the whole run, and is also the deadline for `run()`. A script stuck in `while (true) {}` is interrupted at the deadline.
- `timeout_secs` on a call: `ctx.agent.x(prompt, { timeout_secs: 120 })` or `ctx.cmd.x(args, { timeout_secs: 300 })`.
- `timeout_secs` on a command in `plan()`, as the default for its calls. A call's own value wins.

A call timeout emits `node_timed_out`, then fails the call with `timed_out` and `limit_secs`. It cancels an LLM request or tool call still in flight and kills a command's process group. A timed-out command carries the tail of its stderr in `stderr_tail`. Bash has its own cap inside the loop: `timeout_secs` from 1 to 600, default 60. See [tools](../reference/tools.md#limits-at-a-glance).

## Step 7: Denied calls count

Every tool call is charged to `max_tool_calls` before the policy checks it, denied ones included. A model that emits 20 forbidden calls uses 20 entries even though none ran, so spamming denials is not free.

If a call breaches `tool_calls` with few successes, look for denials:

```bash
jq -c 'select(.event.type == "tool_denied") | .event' events.ndjson
```

The model is reaching for tools it does not have, or ones whose effect the policy forbids. Fix the prompt or the tool surface instead of raising the cap.

## Step 8: Subagent budgets

Spend is charged up the chain, so a grandchild's tokens land on the root, and the tightest cap on the chain applies to each request. A child's `policy` limits that child, and the root's `max_total_tokens` bounds the tree. `policy.max_cost_usd` works the same way and needs a `price` on every agent in the tree.

`orno plan` shows each agent's own caps. The sum across agents is a looser figure than the root's cap, so read the root's.

## Recipes

**Emergency lockdown.** A call is looping. Cut the agent down to the minimum and see whether it still trips:

```js
policy: { max_iterations: 2, max_total_tokens: 5000, max_tool_calls: 3, max_subagent_depth: 0, /* ... */ }
```

If it still does, the prompt is the problem.

**Exploration.** You are iterating on a prompt and don't know the numbers. Give a generous agent cap and a hard run cap, then tighten to p99 plus 20 percent after five to ten runs:

```js
budget: { max_agent_calls: 20, max_total_tokens: 500000, max_cost_usd: 2, timeout_secs: 900 },
// agent policy: max_iterations 50, max_total_tokens 200000, max_tool_calls 100
```

**Cost-capped CI run.** Set `budget.max_cost_usd` and a `price` on each agent. The run ends when a call crosses the cap, and the exit code is `1`. Check the cap before spending with `orno plan`, then keep a recording so a failed run can be read, or resumed after a fix, for free:

```bash
orno plan pipeline.js | jq '.budget'
orno run pipeline.js --record "run-$(date +%s).ndjson"
```

## Summary of failures

| What you see                                      | What to do                                                                     |
| ------------------------------------------------- | ------------------------------------------------------------------------------ |
| `budget_exceeded`, `budget_kind: tokens`          | Read the token trajectory. Usually a loop re-reading the same file.            |
| `budget_exceeded`, `budget_kind: tool_calls`      | Check for `tool_denied` storms.                                                |
| `iteration_limit_exceeded`                        | The agent did not converge. Fix the prompt before raising the limit.           |
| `budget_exceeded`, `agent_calls` or `cmd_calls`   | The script makes more calls than planned. Look for a loop in `run()`.          |
| `budget_exceeded`, `cost`                         | A price is wrong, or spend really is higher. Check `usd` per call.             |
| `timed_out`                                       | The limit is too tight, or the provider is slow. Raise `timeout_secs`.         |
| `wall_clock`                                      | `budget.timeout_secs` is shorter than the work. Raise it, or reduce the work.  |

## See also

- [Pipeline JS › budget](../reference/pipeline-js.md#budget), [policy](../reference/pipeline-js.md#policy) and [run budget](../reference/pipeline-js.md#run-budget).
- [Events › `llm_response_received`](../reference/events.md#llm_response_received) and [NodeFailure](../reference/events.md#nodefailure).
- [Strict agentic loops › Bounded resources](../explanation/strict-agentic-loops.md#4-bounded-resources): why the limits are enforced by the runtime.
- [Debug a failed run](debug-failure.md).
