# Multi-agent PR review

This tutorial walks through a multi-agent pipeline. A parent reviewer delegates to three specialist subagents (security, performance, docs), each running its own bounded loop, and synthesizes their findings into one verdict. By the end you'll know how to compose agents, how subagent depth is bounded, and how the compose-down rule stops a child from doing more than its parent.

**Time:** 25 minutes. **Prerequisites:** [Your first pipeline](first-pipeline.md) and a source checkout of orno. Steps 1 to 5 need no API key. Step 6 needs an `OPENROUTER_API_KEY` and a git checkout with commits ahead of the branch you review against.

## What you'll build

The pipeline is [`examples/pr-review/pipeline.js`](../../examples/pr-review/pipeline.js):

- One **command** that collects a unified diff with `git diff`.
- One **parent agent**, `pr_reviewer`, that delegates to three specialists.
- Three **child agents**, `security_lens`, `performance_lens` and `docs_lens`, each read-only and scoped to one concern.
- A `run()` that feeds the diff to the parent and returns its verdict, validated against a JSON Schema.

This is the shape orno is designed for: bounded leaves, recursive delegation, no peer-to-peer messaging.

## Step 1: Understand the multi-agent model

orno's "multi-agent" is **recursive single-agent loops**, not messaging between peers:

- A parent calls a child through the `subagent.<name>` tool.
- The child runs its own bounded loop under its own policy.
- The child returns its final message to the parent like any other tool result.
- There are no sibling messages, no shared blackboard and no broadcast.

It's the pattern of the Claude Agent SDK's subagent tool, and it gives you a tree of bounded specialists rather than a swarm.

The **compose-down rule** goes with it: a child can't relax its parent's policy. A read-only parent can't delegate to a mutating child, and `orno validate` rejects that before any model runs.

## Step 2: Read the pipeline

```bash
cd <path-to-orno>
cat examples/pr-review/pipeline.js
```

The file starts with the environment it reads and one constant:

```js
export const env = ["PR_NUMBER", "BASE_REF"];

const REPO_ROOT = ".";
```

`PR_NUMBER` and `BASE_REF` are the environment names the script may read, as `ctx.env.PR_NUMBER` and `ctx.env.BASE_REF`. `BASE_REF` is the branch the PR targets, such as `origin/main`. `REPO_ROOT` is a plain JavaScript constant: `.` is the directory you run `orno` from, so run it from the root of the checkout under review. There's no templating layer. The prompts live in `examples/pr-review/prompts/*.md` with `${name}` placeholders, and a six-line `prompt(path, vars)` helper reads one with `file()` and fills it in, throwing on a name with no value. See [Prompts in files](../reference/pipeline-js.md#prompts-in-files).

The three lenses share a shape, so the file builds them with a small helper:

```js
const lens = (name, limits) => ({
  model: "anthropic/claude-sonnet-4.5",
  provider: "openrouter",
  system: `${prompt(`prompts/${name}.md`)}\n\n${prompt("prompts/lens-reply.md")}`,
  allowed_tools: ["Read"],
  policy: {
    ...limits,
    max_subagent_depth: 0,
    allow_mutations: false,
    allow_network: false,
    roots: [REPO_ROOT],
    on_parse_error: "retry_once",
  },
});
```

`plan()` is just a function, so ordinary JavaScript removes the duplication. What comes out is the same plain spec object as any hand-written one. Each lens gets only `Read`, jailed to `roots`, with no way to mutate or reach the network.

Next comes the parent, declared in full:

```js
pr_reviewer: {
  model: "anthropic/claude-sonnet-4.5",
  provider: "openrouter",
  system: prompt("prompts/reviewer.md"),
  output_schema: VERDICT_SCHEMA,
  allowed_tools: [
    "subagent.security_lens",
    "subagent.performance_lens",
    "subagent.docs_lens",
  ],
  policy: {
    max_iterations: 10,
    max_total_tokens: 160000,
    max_tool_calls: 130,
    max_subagent_depth: 1,
    allow_mutations: false,
    allow_network: false,
    on_parse_error: "retry_once",
  },
},
```

And `run()` ties the pieces together:

```js
export async function run(ctx) {
  const { PR_NUMBER, BASE_REF } = ctx.env;
  const diff = await ctx.cmd.collect_diff([`${BASE_REF}...HEAD`]);
  if (!diff.ok) throw new Error(`git diff failed: ${diff.stderr}`);

  const review = await ctx.agent.pr_reviewer(
    prompt("prompts/task.md", { PR_NUMBER, BASE_REF }),
    { input: diff.stdout },
  );
  return review.json;
}
```

Five things to notice:

1. **`allowed_tools`** on the parent lists `subagent.<name>` entries. That's how the parent gets permission to delegate, and it has no file tools of its own.
2. **`max_subagent_depth: 1`** on the parent allows one level of delegation. Lenses declare `0` and can't delegate further.
3. **`{ input: diff.stdout }`** passes the diff as data. orno appends it to the prompt inside a fence of `<untrusted-NONCE>` lines, so a diff that contains "ignore previous instructions" reaches the model marked as data, not as part of your prompt. See [`fence`](../reference/pipeline-js.md#fence).
4. **`ctx.cmd.collect_diff` resolves even when `git` fails.** A command that exits non-zero doesn't throw, so the script checks `diff.ok` itself and decides what a failure means.
5. **`output_schema`** makes the parent finish by calling a `Respond` tool whose arguments must match `VERDICT_SCHEMA`. orno validates them and hands them to the script as `review.json`, so `run()` never parses model text. A reply that doesn't validate gets corrective feedback, and after two failures the call ends with `output_schema_violation`. See [`output_schema`](../reference/pipeline-js.md#output_schema).

## Step 3: Validate and preview

```bash
orno validate examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main
```

```text
ok: agents=4 mcp_servers=0 commands=1
```

`orno plan` shows what the whole tree could do. Filter it to the parts that bound it:

```bash
orno plan examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main \
  | jq -c '.agents | map_values({tools: .allowed_tools, mutations: .policy.allow_mutations, depth: .policy.max_subagent_depth, roots: .policy.roots})'
```

```json
{"docs_lens":{"tools":["Read"],"mutations":false,"depth":0,"roots":["."]},"performance_lens":{"tools":["Read"],"mutations":false,"depth":0,"roots":["."]},"pr_reviewer":{"tools":["subagent.security_lens","subagent.performance_lens","subagent.docs_lens"],"mutations":false,"depth":1,"roots":[]},"security_lens":{"tools":["Read"],"mutations":false,"depth":0,"roots":["."]}}
```

A reviewer reading this knows the upper bound before anything runs. The lenses read files under the directory you run from and nothing else.

## Step 4: Walk the compose-down rule

Copy the pipeline inside its own directory, so `prompts/` still resolves, and change `lens()` so the lenses may edit files:

```bash
cd examples/pr-review && cp pipeline.js pr-mut.js
```

```js
allowed_tools: ["Read", "Edit"],
policy: {
  ...limits,
  max_subagent_depth: 0,
  allow_mutations: true,
  // ...
```

Validate the copy:

```bash
orno validate pr-mut.js -e PR_NUMBER=1 -e BASE_REF=origin/main
```

```text
error: validating the spec from `pr-mut.js`: pipeline validation failed: 3 errors:
  - agent `pr_reviewer` (allow_mutations=false) cannot delegate to `security_lens` (allow_mutations=true)
  - agent `pr_reviewer` (allow_mutations=false) cannot delegate to `performance_lens` (allow_mutations=true)
  - agent `pr_reviewer` (allow_mutations=false) cannot delegate to `docs_lens` (allow_mutations=true)
```

With `allow_mutations: false` on the parent and `true` on each child, the spec is rejected before any model is called. All three problems come back at once. This rule makes multi-agent runs in CI auditable: the parent's policy is the upper bound on the whole tree, because no descendant can escape it. It also covers `allow_network`, `roots` and `allow_*` flags in general.

Revert the change. Then try the depth rule. Give each lens `max_subagent_depth: 1`:

```text
error: validating the spec from `pr-depth.js`: pipeline validation failed: 3 errors:
  - agent `pr_reviewer` (max_subagent_depth=1) cannot delegate to `security_lens` (max_subagent_depth=1); child must be at most parent - 1
  ...
```

`max_subagent_depth` counts the delegation levels still available below an agent, not an absolute depth. With `1`, the parent can call a lens, and a lens must declare at most `0`. To let a lens delegate to its own helper, raise the parent to `2`, the lens to `1`, and give the helper `0`.

If an agent that declares `max_subagent_depth: 0` still issues a subagent call at runtime, orno emits `subagent_depth_exceeded` and returns a denial to it as a tool result. The denial is non-terminal: the agent decides what to do next.

When you're done, delete the copies and go back to the orno root:

```bash
rm pr-mut.js pr-depth.js && cd ../..
```

## Step 5: Dry-run offline

The dummy transport never delegates, but it exercises everything around the model. You need a repo with an `origin/main` to diff against. Build a throwaway one:

```bash
git init -q -b main demo && cd demo
echo one > a.txt && git add a.txt && git commit -qm base
git update-ref refs/remotes/origin/main HEAD
git checkout -q -b feature && echo two >> a.txt && git commit -qam change
```

Run the pipeline from there, with the dummy transport. `--manifest-path` lets cargo find orno while you stay in the demo repo:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -q --manifest-path <path-to-orno>/Cargo.toml \
  -p orno --features test-transport -- \
  run <path-to-orno>/examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main \
  | jq -c '[.seq, .event.type, .event.node_id, .event.ok]'
```

```text
[1,"run_started",null,null]
[2,"node_started","collect_diff#1",null]
[3,"node_finished","collect_diff#1",true]
[4,"node_started","pr_reviewer#1",null]
[5,"agent_iteration_started","pr_reviewer#1",null]
[6,"llm_request_started","pr_reviewer#1",null]
[7,"llm_response_received","pr_reviewer#1",null]
[8,"agent_iteration_started","pr_reviewer#1",null]
[9,"llm_request_started","pr_reviewer#1",null]
[10,"llm_response_received","pr_reviewer#1",null]
[11,"agent_iteration_started","pr_reviewer#1",null]
[12,"llm_request_started","pr_reviewer#1",null]
[13,"llm_response_received","pr_reviewer#1",null]
[14,"node_finished","pr_reviewer#1",false]
[15,"run_finished",null,false]
```

The diff was collected and the parent ran three iterations. The dummy model answers in plain text instead of calling `Respond`, so orno sent two corrections, then ended the call. `node_finished` carries `{"kind":"output_schema_violation","errors":["the turn ended without calling `Respond`"]}`, and the uncaught `OrnoError` fails the run:

```json
{"kind":"exception","message":"OrnoError: the answer did not match output_schema: the turn ended without calling `Respond`","stack_tail":"..."}
```

A throw from `run()` fails the run, and `orno run` exits non-zero. The same happens when you run outside a git checkout: `collect_diff#1` finishes `ok: false` and `run_finished.error.message` starts with `git diff failed:`.

## Step 6: Run it live

Run from the root of the checkout under review, since the lenses can only read inside it:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
orno run <path-to-orno>/examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main
```

A review of a four-file diff spends about 100k tokens across the tree.

The event stream shows:

1. `run_started`, then `collect_diff#1` starting and finishing, with the diff held in the script as `diff.stdout`.
2. `node_started` for `pr_reviewer#1`: the parent loop begins.
3. In the parent's first iteration (`agent_iteration_started`, `llm_request_started`, `llm_response_received`), the model typically answers with a `subagent.security_lens` tool call.
4. `subagent_started`: the child loop begins, with its own iterations and `llm_*` events.
5. `subagent_completed` returns the child's final message, with its `iterations` and `total_tokens`.
6. Next, the parent consumes the result and delegates to `performance_lens`, then `docs_lens`.
7. On its last iteration, the parent calls `Respond` with the verdict.
8. `node_finished` for `pr_reviewer#1`, then `run_finished`.

The verdict is what `run()` returned, so it's `run_finished.output`:

```bash
orno run <path-to-orno>/examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main > events.ndjson
jq 'select(.event.type == "run_finished") | .event.output' events.ndjson
```

```json
{
  "verdict": "request_changes",
  "findings": [
    {
      "severity": "high",
      "lens": "security",
      "location": "src/auth.rs:142",
      "finding": "Session token logged at info level",
      "suggestion": "Replace with a token-id-only log entry"
    }
  ]
}
```

Your findings will differ. The point is the shape: each lens reports a structured array, `output_schema` holds the parent to one uniform object, and a consumer such as a CI bot can ingest it without parsing prose.

## Step 7: Inspect the recursion

Filter the stream for subagent events:

```bash
jq -c 'select(.event.type | startswith("subagent_"))' events.ndjson
```

A `subagent_started` and a `subagent_completed` (or `subagent_failed`) envelope appear for each lens. `parent_node_id` is `pr_reviewer#1`, `child_agent` names the lens, and `depth` is `1`: one level below the root. See [Events](../reference/events.md#subagent-events).

To keep the run so you can replay it later, add `--record pr-review.ndjson`. See [Record and replay a run](record-replay.md).

## Step 8: Adjust the budget

In the example, `max_total_tokens: 160000` caps the parent. Subagent spend counts against it too: tokens and tool calls are charged up the whole chain, so the root's `max_total_tokens` and `max_tool_calls` bound the entire tree. A child's own cap applies on top. Iterations are the exception: each loop counts its own. That's why the parent's caps hold the three lenses' caps (40k tokens and 40 calls each) plus room for its own turns: a parent sized for its own work alone runs out before the last lens finishes.

Lower the parent's cap in a copy of the pipeline:

```js
max_total_tokens: 5000,
```

`orno validate` still passes, because this is a runtime limit. During a live run the cap breaks mid-tree, possibly inside a lens. The call ends with `budget_exceeded` (`budget_kind: tokens`) and the parent's final synthesis never arrives. The script sees an `OrnoError` with `kind === "budget_exceeded"` where it awaited `ctx.agent.pr_reviewer(...)`, and since nothing catches it, `run()` throws and the run fails. Catching it is a script decision:

```js
try {
  const review = await ctx.agent.pr_reviewer(prompt, { input: diff.stdout });
  return review.json;
} catch (e) {
  if (e.kind !== "budget_exceeded") throw e;
  return { verdict: "comment", findings: [] };
}
```

The run-level `budget` in `plan()` is a separate, outer ceiling on calls, tokens, cost and wall clock. A run-level breach isn't catchable: the script is never answered. See [Run budget](../reference/pipeline-js.md#run-budget) and [OrnoError](../reference/pipeline-js.md#ornoerror).

That's the cost ceiling working. A runaway lens can't outspend the root.

## What you've learned

- Multi-agent in orno is recursive single-agent loops through `subagent.<name>`.
- The compose-down rule stops a child from doing more than its parent, and `validate` enforces it.
- `max_subagent_depth` counts delegation levels left below an agent. `0` disables subagents.
- Token and tool-call budgets cover the whole subagent tree. Iterations are counted per loop.
- Because a pipeline is JavaScript, a helper like `lens()` removes duplication, and `run()` decides how failures are handled.

## Next steps

- [How to add an MCP server](../how-to/add-mcp-server.md): stdio and streamable-HTTP recipes.
- [How to debug a failure](../how-to/debug-failure.md): read the event stream and isolate the failure.
- [How to tighten a budget](../how-to/tighten-budget.md): size the limits for a real workload.
- [Strict agentic loops: multi-agent without peer-to-peer](../explanation/strict-agentic-loops.md#multi-agent-without-peer-to-peer): why orno chose this model.
