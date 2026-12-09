# Strict agentic loops

This page explains what makes orno's runtime contract *strict*, why each dimension has the shape it has, and which trade-offs are deliberate. The [reference docs](../reference/cli.md) cover *what* every surface accepts. This page covers *why*.

## The problem

A vendor SDK gives you an LLM client. It does not give you:

- A limit on how many times the model can loop before terminating.
- A closed set of tools the model is allowed to call.
- A gate on which side-effects those tools can produce.
- A budget on tokens, tool calls, cost, or recursion depth.
- A way to replay a run exactly.

In an interactive setting (Claude Desktop, an IDE assistant) a human in the loop fills those gaps. In CI nobody is there. A pipeline that calls an agent at 3 AM has to declare its bounds *before* the model runs, not after the model has done something unexpected.

orno fills exactly those gaps with five guarantees. All are enforced at runtime, all are required, and all are observable on a wire-format event log.

## Where the bounds live

A pipeline is a JavaScript module with two functions. The split between them is the first strictness decision:

```js
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 60 },
    agents: { triage: { /* model, allowed_tools, policy: { ...the bounds } */ } },
  };
}

export async function run(ctx) {
  const r = await ctx.agent.triage("Review this change.", { input: diff });
  return { verdict: r.text };
}
```

`plan()` runs once, synchronously, and returns data: the run `budget`, each agent's `policy`, MCP servers, and commands. orno validates that data before `run()` starts, so `orno validate` and `orno plan` can show an operator the full envelope without a model call. `run()` can only call what `plan()` declared. An undeclared agent or command name is a `TypeError` that starts nothing.

Everything on this page about *the agent* is enforced by the agent loop from its `policy`. Everything about *the run* is enforced from `budget`. The script in between is bounded too: it runs in a VM with no `fetch`, no timers, no filesystem and no `process`, and its clock and random numbers are fixed. See [Determinism and VM limits](../reference/pipeline-js.md#determinism-and-vm-limits).

## The five dimensions

### 1. Bounded iteration

Every agent loop has a hard cap on turns. `policy.max_iterations: 10` means the loop runs at most ten cycles of sending context, receiving a response, running tools and appending results. An overrun ends the call with `IterationLimitExceeded`. It lands typed on `node_finished.failure` as `iteration_limit_exceeded`, and the script's `await` rejects with an `OrnoError` whose `kind` is the same, so the script can branch on it.

Why a cap and not a "soft warning"? A model that returns a tool-call turn on iteration *N* expects the loop to continue to *N+1*. Only a capped loop guarantees that a degenerate case terminates in finite time without operator intervention. Two examples: the model loops on a tool error it never resolves, or it emits a self-referential plan it can't complete.

The cap is per loop, not per run. A subagent gets its own `max_iterations`. A parent that delegates spends its own iterations on its own turns only. Subagent dispatches count against `max_subagent_depth`, `max_total_tokens` and `max_tool_calls` instead.

### 2. Bounded tool surface

`allowed_tools` is the closed set the model may call. It is enumerated explicitly: `Bash`, `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SetState`, plus optional `mcp.<server>.<tool>` and `subagent.<name>` entries. An empty list means no tools. `mcp.<server>.*` is the one wildcard, and it covers one declared server, not "everything".

Calling a tool that isn't in `allowed_tools` is **terminal**. The agent loop returns `AgentError::UnknownToolCalled` and the call ends with `ok: false`. It has no retry path and doesn't feed the error back to the model. A model that emits an unexpected tool name has a picture of the task and a picture of the tool surface that no longer match, so the right move is to stop.

Validation also checks the list before the run. An unknown name, an undeclared agent or server, or a tool whose effect the policy doesn't enable is a validation error. `orno plan` shows the same closed list the runtime enforces, so the operator approving a pipeline reads what the model will see.

### 3. Bounded effects

`allowed_tools` controls *which tools the model can call*. The effect-class system controls *what those tools can do*:

- `policy.allow_mutations: false` denies any tool with effect `Mutations` or `MutationsAndNetwork`: `Edit`, `Write`, `Bash`, and the tools of an MCP server that declares either effect.
- `policy.allow_network: false` denies any tool with effect `Network` or `MutationsAndNetwork`: `WebFetch`, and the tools of an MCP server that declares either effect.
- `policy.allow_context_writes: false` denies the `SetState` builtin specifically.
- `policy.allowed_domains` and `policy.blocked_domains` filter network-capable tools at the URL level.
- `policy.roots` jails the file tools to a set of directories.

Validation already rejects a policy that lists a tool whose effect it doesn't enable: `Bash` in `allowed_tools` needs both `allow_mutations` and `allow_network`. The runtime gate is the second line of defense, and it is where domain filtering happens.

Effect and domain denials are **non-terminal**. `tool_denied` fires, a denial string goes back to the model as the tool's result, and the loop continues. The model can recover or pick a different tool. If every denial ended the call, every agent would end up in a "permission dance." Treating denials as content lets the agent reason about them. A denial from inside a handler, such as a path outside `roots`, is terminal: the call fails with `tool_denied`.

The asymmetry between `UnknownToolCalled` (terminal) and effect denials (non-terminal) is deliberate. An unknown tool is an *integrity* failure: the model and the runtime disagree about reality. A denied effect is a *capability* mismatch: the model wanted something it isn't authorized to do, and that's recoverable.

Effect classes on MCP tools come from the pipeline, not the server. orno can't inspect a remote server's per-tool semantics, so every tool of a server has the effect the server's `effect` field declares, and the default is `MutationsAndNetwork`. A server left at the default needs both `allow_mutations` and `allow_network`, which means acknowledging the worst case explicitly. Declaring `read_only` is the author's claim about the server; the tool's own MCP annotations are not read.

Effect flags are a policy gate, not an OS sandbox. For `Bash` and for commands, an optional `sandbox` block runs the child under bubblewrap with only the listed paths mounted. See [Security](../security.md#bubblewrap-sandbox).

### 4. Bounded resources

Agent-level knobs, in `policy`:

- `max_total_tokens` is the sum of every LLM call's token usage for this agent and its subagent tree.
- `max_tool_calls` counts every attempted tool call, including blocked ones and subagent dispatches, across the tree. Blocked calls count so that a confused model can't exhaust the budget by spamming denied calls. A denied call costs the same as any other.
- `max_subagent_depth` sets how many delegation levels remain below an agent. `0` disables subagents. Validation requires a child to declare at most its parent's value minus one, so nested authorization doesn't leak.
- `max_cost_usd`, optional, caps USD across the tree. It needs a `price` on every agent involved, because orno ships no price table that could go stale.
- `max_tool_output_bytes` and `max_message_history_bytes` bound what enters the conversation: one tool result, and the history as a whole.

Run-level knobs, in `budget`:

- `max_agent_calls` and `timeout_secs` are required. `max_cmd_calls`, `max_total_tokens` and `max_cost_usd` are optional.
- `timeout_secs` is the wall clock for the whole run. A script stuck in `while (true) {}` is interrupted at the deadline.
- A single call can carry its own `timeout_secs`, and a timed-out call fails with `timed_out`.

Wall clock is deliberately not an agent-policy field. It's an executor concern, not a loop concern. Putting it on the agent policy would suggest a command can't time out, which is wrong.

A budget breach surfaces as a typed `budget_kind` (`tokens`, `tool_calls`, `cost`, and at run level `agent_calls`, `cmd_calls`, `wall_clock`) on `node_finished.failure` or `run_finished.error`. Alerting can branch on the dimension that breached without parsing a message. When an agent's own cap is breached, the script's `await` rejects, so the script can catch it. Breaching the run-level budget cancels every call in flight and **is not catchable**: the script is never answered. The run-level ceiling has to hold even against a script that tries to swallow it.

### 5. Bounded non-determinism

The first four dimensions bound what *can happen* in a run, and the fifth bounds what *did happen*. Two things make a run a function of its inputs. Randomness inside the script is fixed: `Date` returns the run's start time, `Math.random` is seeded from the run id, and `fence` draws its nonce from the same seeded generator. And every answer to a call (every model response, every command result) can be recorded and served back.

`orno run --record run.ndjson` writes one line per finished call. `orno replay run.ndjson` runs `run()` again against that file, with no live model, no process, no network and no MCP server. A call the recording can't answer ends the run with `replay_miss`: a **hard error**, never a fallback to a live call. The replay either reproduces the original run, event for event, apart from timestamps, or fails loudly.

`orno run --resume run.ndjson` is the lenient sibling: it replays calls while their id and request hash match, then goes live from the first miss and stays live. Both are the same mechanism, aimed at different goals: audit versus crash recovery. See [Record and replay a run](../tutorials/record-replay.md).

This one carries real weight, because the other four dimensions only constrain *future* runs. Without record and replay, a pipeline that misbehaved last night can't be examined today without a fresh model call, and the model is non-deterministic. Replay lets a postmortem look at the actual bytes the model emitted, the actual command results, and the actual ordering of events, without spending tokens. It also lets CI re-test a pipeline against a recording as an integration test.

Making a miss a hard error is a deliberate sharp edge. A "fall back to live on miss" implementation would silently weaken the guarantee: you'd think you were replaying when you were actually re-running. Better to fail and make the operator reconcile.

## Multi-agent without peer-to-peer

orno's multi-agent model is **recursive single-agent loops**, not peer-to-peer message passing. A parent agent calls a child via the `subagent.<name>` tool. The child runs its own bounded loop with its own policy and returns its final assistant message to the parent like any other tool result. There are no sibling channels, no shared blackboard, no broadcast.

Claude Code's `subagent` tool uses the same pattern. Three reasons it's the right model:

- **One responsibility per agent.** A "lens" pattern, with one agent per perspective (security, performance, style), is naturally tree-shaped. Sibling messaging would invite agents to coordinate, and coordinating means re-deriving each other's context, which means token cost squared.
- **Bounded composition.** A child can't relax its parent's `allow_*` flags, its roots, or its depth. A read-only parent can't delegate to a mutating child, and validation rejects the configuration. Composition can only narrow strictness, never escape it.
- **Replayable hierarchy.** A subagent runs inside its parent's call, so the recording holds the parent's call and its events, including each dispatch. Replay reconstructs the tree without modeling peer-to-peer coordination.

The cost is that emergent multi-agent patterns (debate, market mechanisms, election protocols) don't fit. orno is opinionated against them. For CI you want a tree of bounded specialists, not a swarm. A walkthrough is in [Multi-agent PR review](../tutorials/multi-agent-pr-review.md).

## Termination vs continuation

Strict-mode breaches fall into two camps:

| Breach                                 | Effect                                      | Why                                                                                                        |
| -------------------------------------- | ------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `UnknownToolCalled`                    | Terminate the call.                         | Model and runtime disagree about the tool surface. Not recoverable.                                        |
| `IterationLimitExceeded`               | Terminate the call.                         | Loop did not converge. Continuing would just hit the same wall.                                            |
| `BudgetExceeded` (tokens, calls, cost) | Terminate the call.                         | Hard resource ceiling. Pre-budgeted spend is the contract.                                                 |
| `ParseFailed` (with `fail`)            | Terminate the call.                         | Operator chose strict. Honor the choice.                                                                   |
| `OutputSchemaViolation`                | Terminate the call, after two corrections.  | The model was told what was wrong and still missed.                                                        |
| `Llm` transport error                  | Terminate the call.                         | Cannot make progress without the model.                                                                    |
| MCP connection dropped mid-call        | Terminate the call.                         | The server is gone, so no later call to it can succeed.                                                    |
| `ToolDenied` (effect or domain)        | Continue the loop, feed denial to model.    | Capability mismatch is recoverable content, not an integrity failure.                                      |
| `SubagentDepthExceeded`                | Continue the loop, feed denial to parent.   | Same: capability mismatch.                                                                                 |
| MCP call timeout                       | Continue the loop, feed the timeout to model. | Like a `Bash` timeout: the model can retry, narrow the request or move on. The message warns the call may have partly run. |
| `ParseFailed` (with `retry_once`)      | Retry once, then terminate on the second.   | One retry is the operator-approved escape hatch. Two parse failures in a run are integrity, not capability. |

The split comes down to one question: *did the model attempt something it was authorized to attempt?* If yes (denied tool, blocked domain), the loop continues. If no (unknown tool, parse failure with `fail`), it terminates.

"Terminate the call" is a second, separate decision from "end the run". A terminated agent call rejects the script's `await` with an `OrnoError`, and the script chooses what that means: retry, fall back, or let it throw and fail the run. A command that exits non-zero resolves instead, and the script checks `ok`. Only a run-level budget breach is out of the script's hands. See [OrnoError](../reference/pipeline-js.md#ornoerror).

## Concurrency vs agent loops

orno parallelizes at the **script level**, not inside the agent loop. `Promise.all([ctx.agent.a(x), ctx.agent.b(y)])` starts both calls, and at most `--max-parallel` calls (default 4) run at once. A single agent loop, on the other hand, executes its own tool calls **serially** in the order the model emitted them, even when the model emits several tool calls in one assistant turn.

Parallel tool calls inside a loop would make ordering ambiguous. If the model emits `Read` and `Bash` together, was `Bash` supposed to see the file `Read` returned? Some calls are side-effect-free (`Read`), some aren't (`Bash`), and some are subagent dispatches with their own loops. Serial execution in declaration order is the only ordering the model could unambiguously have meant. Ordering between whole calls belongs in the script, where `await` order and `Promise.all` make it explicit.

That's also why an agent's `policy.max_tool_calls` budget is enough to bound cost. There's no hidden parallelism to account for. The script's parallelism is visible too: call ids (`<name>#<n>`) are assigned in the order the script makes calls, and `Promise.all` starts them in array order, so the same script and inputs always produce the same ids.

## What strict isn't

- **Not "safe."** Strict bounds tell you what the agent *can* do. They don't make a destructive operation harmless. An agent with `Bash` and `allow_mutations: true` can `rm -rf` whatever the process can reach, because you told it it could. The contract is *honesty*, not safety. For containment, add a `sandbox` block or run orno inside a container.
- **Not "interactive."** Strict bounds are batch contracts, with no "ask the user" tool. A run completes, fails, or times out, and it never pauses for input.
- **Not "best-effort."** Every bound is enforced at runtime, with no "warning mode" or "permissive flag." The required fields have no defaults, so a bound you don't want has to be set high on purpose, in a diff a reviewer can see.
- **Not "agent autonomy."** The operator authorizes autonomy through the policy block. Strict mode is the absence of *implicit* autonomy. An empty `allowed_tools` is a perfectly legal agent, though it won't accomplish much beyond a single answer.

## See also

- [Pipeline JS](../reference/pipeline-js.md#policy): every `policy` knob and its default.
- [Tools: effect classes](../reference/tools.md#effect-classes): the gate the policy fields control.
- [Events](../reference/events.md): the wire format that makes every breach observable.
- [Errors](../reference/errors.md): the typed enums behind every termination.
- [FAQ](../faq.md): short-form answers to "why isn't there a *foo*."
