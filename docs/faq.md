# FAQ

## What is orno actually for?

CI workflows that need to invoke an LLM agent under a contract a reviewer can audit before authorizing spend. The five strictness dimensions (iteration, tool surface, effects, resources, non-determinism) are runtime guarantees, not defaults. The hero surfaces `orno plan` and `orno replay` exist so a pipeline can be reviewed and re-run without spending tokens.

## Why JavaScript?

Real pipelines need loops, conditionals and data shaping: retry a step with more context, fan out over a list of files, pick the next agent from the last one's JSON answer. In a declarative format each of those grew its own mini-language. In a script they are `for`, `if` and `Promise.all`.

What stays declarative is the part a reviewer cares about. `plan()` returns the budget, agents, tools and policies as a plain object, and `orno plan` prints it as JSON before anything runs. The script can't widen it: it has no `fetch`, timers, filesystem or `process`, and it can only call agents and commands that `plan()` declared. See [Pipeline JS](reference/pipeline-js.md).

## Can I still use YAML pipelines?

No. As of 2.0.0 `orno run`, `validate` and `plan` take a JavaScript file, and any other file, a YAML pipeline included, is refused before it is read. There is no compatibility layer. The CHANGELOG has a table that maps each YAML construct (`nodes`, `needs`, `vars`, `pass_env`, templates) to its JavaScript counterpart.

## Why does an agent need a policy block?

Because the runtime contract is enforced from it. Every effect class (mutation, network, domain reach, state writes) is gated by an explicit policy field, and every breach produces a typed event a reviewer can grep for. Defaulting to "anything goes" is exactly what orno is designed not to be.

## How is "multi-agent" different from peer-to-peer agents?

orno's multi-agent model is recursive single-agent loops. A parent calls a child via the synthetic `subagent.<name>` tool, the child runs its own bounded loop, and returns its final answer to the parent like any other tool result. There are no chat channels between siblings. The `agents` map in `plan()` defines named agents. `run()` decides which ones it calls directly. The `subagent.<name>` entry in `allowed_tools` decides which can be invoked as children.

## Why OpenRouter as the default provider?

A single API key (`OPENROUTER_API_KEY`) unlocks OpenAI, Anthropic, Google, and open-weight models behind one OpenAI-compatible endpoint. Agents pick the upstream by giving the OpenRouter route as `model` (`openai/gpt-5`, `anthropic/claude-sonnet-4.5`, etc.) without per-vendor plumbing. The `openai`, `anthropic` and `ollama` providers take their own key (Ollama needs none), and an agent's `base_url` points any of them at a proxy or gateway.

## How are secrets redacted?

A pipeline declares the credentials it uses in `export const secrets` and references them with `secret("NAME")` handles, which are accepted in credential fields only (agent and MCP `headers`, MCP `env` and `auth`, command `env`). The script never sees the value. Provider API keys (`OPENROUTER_API_KEY` and friends) are read from the process environment and redacted automatically for the providers a pipeline uses, declared or not.

Either way, values are replaced with `***` in every event body, tracing line, recording and in `run()`'s output. Putting `OPENROUTER_API_KEY=sk-...` in an `--env-file` doesn't downgrade it: when the name is declared in `secrets`, orno routes it there. See [Pass secrets](how-to/pass-secrets.md).

## Why does my command not see my environment variables?

A command starts with a cleared environment: `PATH`, `HOME`, `USER`, `TMPDIR`, `LANG`, `LC_ALL` and `TERM`, plus the `env` declared on that command. To pass a value on, declare it in `export const env` and hand it over explicitly: `env: { TICKET: ctx.env.TICKET }`. MCP stdio servers get `PATH` plus their own `env`.

## Can a child agent be more permissive than its parent?

No. A child's `allow_*` flags, roots and subagent depth can't exceed its parent's. `orno validate` enforces it. The intent is that a read-only parent cannot launder a privileged operation through a mutating child.

## Why isn't `WebSearch` a builtin?

There is no provider-neutral web search. Whether the right backend is Tavily, Brave, Bing, or a private index depends entirely on the operator. The shipped surface is what every install can rely on out of the box. MCP servers fill the gap.

## What happens if my recording is missing a call?

`orno replay` ends the run with `run_finished.error.kind: "replay_miss"` and exits `1`. That happens when the script makes a call the recording doesn't hold, or holds with a different request: a changed prompt, model, system prompt or argv is a different request. A miss is never filled by a live call. If the script itself changed, replay refuses to start because the BLAKE3 hash differs from the recorded one.

To keep the recorded prefix and run the rest live, use `orno run --resume run.ndjson` instead. See [Recording, replay and resume](reference/pipeline-js.md#recording-replay-and-resume).

## Why are stdout and stderr separate?

stdout is the user-facing event log: NDJSON envelopes meant for downstream tools. stderr is internal observability: tracing JSON for log pipelines, including the script's `console.log` output. Both timestamps are RFC 3339 UTC so the streams join trivially on wall clock. Mixing them would force every consumer to filter, and would let observability noise accidentally cross into the contract surface a reviewer audits.

## Can I run calls in parallel?

Yes. Calls start when the script makes them, so `Promise.all([ctx.agent.a(x), ctx.agent.b(y)])` fans out. At most `--max-parallel` calls (default 4) run at once and the rest queue in call order. Each call is a node with the id `<name>#<n>` (`a#1`, `b#1`), the same on every run of the same script, which is what a recording keys on. Tool calls inside one agent loop still run serially, in the order the model declared them.

## Can an agent overwrite its own state mid-loop?

`SetState` writes single-level keys on the call's own `state`, which the script reads as `result.state`. A second call with the same key overwrites the prior value wholesale. The whole state is capped by `--stderr-tail-bytes` (default 2 KB). An oversize write fails the call and is rolled back, so the buffer never holds a half-written value. Secret values are redacted before storage. `SetState` needs `policy.allow_context_writes: true`. For typed answers, `output_schema` is often the better tool: see [Pass state between calls](how-to/pass-state-between-calls.md).

## Is there a `context_trimmed` event?

No. orno has no event or field by that name. The nearest one is [`history_compacted`](reference/events.md#history_compacted), emitted when an agent's conversation went over `max_message_history_bytes` and the loop removed its oldest turns. It reports the `strategy` (`truncate` or `summarize`), `evicted_messages`, the estimated `bytes_before` and `bytes_after`, and the `cap_bytes` that fired. Sizes are a byte estimate of message content, not provider tokens.

## How do I see what a pipeline will do without running it?

Run `orno plan <pipeline.js>`. It prints the validated spec as JSON: defaults filled in, secrets as handles, no LLM calls, no network, no tool execution. Exit code is `0` iff the file loads and the spec validates. A reviewer audits the worst-case ceiling before authorizing spend. `orno validate` does the same check and prints a one-line summary instead.

Neither command calls `run()`, so they can't show which calls the script will make. They also can't see problems that only appear at run time: an unknown `provider`, file tools without `roots`, a missing secret value, a missing `bwrap`.

## How do I run a pipeline without an API key?

Two options. For deterministic smoke testing, build with `--features test-transport` and set `ORNO_TEST_LLM_TRANSPORT=dummy` (for example `cargo run -p orno --features test-transport -- run ...`). The dummy transport returns canned responses. Release binaries ignore the variable. For replay-only execution against a previously recorded run, use `orno replay <recording.ndjson>`. It never calls the live API and never touches the network.

## Does the sandbox work on macOS or Windows?

No. `sandbox` is bubblewrap, so Linux only. A run that declares a sandbox refuses to start when `bwrap` is missing or the platform isn't Linux, while `validate` and `plan` work anywhere. See [Security](security.md#bubblewrap-sandbox).

## Can I split a pipeline across files?

Yes, with relative imports. A specifier such as `./prompts.js` loads when it resolves, symlinks followed, inside the directory of the pipeline file and ends in `.js` or `.mjs`. Bare names, `node:` builtins, URLs and `.json` files are rejected. Read text and JSON next to the pipeline with `file("x.md")` and `file.json("x.json")` from the `orno` module, typically in `plan()`.

## Can I declare an agent inline in `run()`?

No. Every agent configuration lives under `agents` in the object `plan()` returns so the agent shape is reviewable in one place, before the script runs. `run()` calls an agent by name: `ctx.agent.<name>(prompt)`.

## Why is there no cost without a `price`?

Orno has no built-in price table, on purpose: provider prices change and a stale table would report wrong numbers. Cost is only known for an agent that declares `price` (`{ input_usd_per_mtok, output_usd_per_mtok }`).

Without a price, cost is omitted, not reported as zero. `llm_response_received` events and the call's `usage` carry no `cost_usd` field, so a missing field means "not priced", while a present `cost_usd` is a real figure.

A cost cap cannot be enforced on calls it cannot price, so `validate` rejects that combination instead of counting them as free:

```text
agent `review`: max_cost_usd is set but the agent has no `price`
agent `lens`: has no `price`, but it is reachable from agent `review`, which sets max_cost_usd
budget.max_cost_usd is set but agents.lens has no `price`
```

The first two come from `policy.max_cost_usd`, which covers the agent and every agent it reaches through `subagent.*`. The third comes from the run-level `budget.max_cost_usd`, which needs a price on every agent.
