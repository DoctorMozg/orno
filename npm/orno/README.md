# Orno for Node.js

Install `@doctormozg/orno` to use the Orno CLI and run pipelines from a Node.js application.

The [full SDK example](https://github.com/DoctorMozg/orno/blob/master/examples/sdk-pipelines.md) covers a disposable Git
workflow with parallel worktrees, a verified merge, command options, secrets,
events, and optional agent and MCP calls.

```sh
npm install @doctormozg/orno
npx orno --version
```

```js
import * as orno from "@doctormozg/orno";

const name = "Orno";
const { output } = await orno.run(
  () => ({
    budget: { max_agent_calls: 1, timeout_secs: 30 },
    commands: {
      greet: {
        argv: [process.execPath, "-e", "console.log('Hello, ' + process.argv[1])"],
      },
    },
  }),
  async (ctx) => {
    const greeting = await ctx.cmd.greet([name]);
    if (!greeting.ok) throw new Error(greeting.stderr);
    return { greeting: greeting.stdout.trim() };
  },
);
```

The same example works in TypeScript. Orno infers the declared command and agent
names for `ctx` and the callback's result type for `output`. The package also
exports the types for separately declared callbacks. Use `satisfies PlanSpec`
to check the plan while preserving its literal names.

```ts
import { run, type PlanContext, type PlanSpec, type RunContext } from "@doctormozg/orno";

const plan = (_ctx: PlanContext) => ({
  budget: { max_agent_calls: 1, timeout_secs: 30 },
  commands: {
    greet: {
      argv: [process.execPath, "-e", "console.log('Hello, ' + process.argv[1])"],
    },
  },
}) satisfies PlanSpec;

const greet = async (ctx: RunContext<ReturnType<typeof plan>>): Promise<{ greeting: string }> => {
  const result = await ctx.cmd.greet(["Orno"]);
  if (!result.ok) throw new Error(result.stderr);
  return { greeting: result.stdout.trim() };
};

const { output } = await run(plan, greet);
```

`plan` must return a plan object synchronously. The second callback can be
asynchronous and may return a JSON value or omit its output. Both callbacks
execute in your application with ordinary Node.js permissions. Orno validates
the plan and applies the configured policies and budgets to calls made through
`ctx`. The SDK returns your callback's value as `output`. The
`run_finished` event contains Orno's redacted copy.

The optional third argument accepts `cwd` for the worker's directory,
`env` for pipeline data available through `ctx.env`, `secrets` for secret
values, `signal` to cancel the run, `onEvent` and `onEventError` for
structured events, `record`, `replay`, and `resume` for
[portable recordings](#recording-replay-and-resume), `timeoutSecs`, and the run
limits `maxParallel`, `excerptBytes`, and `maxNodeOutputBytes`.

`secrets` maps each secret name to its value, for example
`{ OPENAI_API_KEY: key }`. Its keys are the names the plan may reference with
`orno.secret(name)`, and a provider key such as `OPENAI_API_KEY` in the map
authenticates that provider. The SDK sends the values to the worker over its
stdin pipe, so the worker does not read them from its environment. Orno
redacts every secret value: it never appears in events, recordings, logs,
error messages or `OrnoError.details`. Names must be non-empty and must not
contain `=`, and values must be strings. An array of names throws a
`TypeError`.

`maxParallel`, `excerptBytes`, and `maxNodeOutputBytes` set the limits of
`orno run --max-parallel`, `--stderr-tail-bytes`, and
`--max-node-output-bytes`. The worker checks them the same way, so
`maxParallel: 0` fails the run with an error that names the option.

`onEvent` runs synchronously for each event, so an `async` function throws a
`TypeError` at entry. When it throws, the SDK emits a process warning and the
run continues; set `onEventError: "raise"` to abort the run with the error
instead.

`ctx.agent` and `ctx.cmd` throw a `TypeError` such as
`unknown agent 'x'; declared: a, b` when code reads a name the plan does not
declare.

When a run ends, by abort, failure, or the callback returning, any `ctx` call
still pending in a callback rejects with an error named `AbortError`; its
`cause` holds the reason when there is one, such as the `worker_timeout`
error. Don't swallow it. See the `cancelled` row of
[`NodeFailure`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/events.md#nodefailure) for the worker's side.

To request cancellation of one agent call, pass a `signal` in its options
(`SdkAgentCallOptions`). This example uses an OpenRouter API key and asks the
worker to cancel the call after 60 seconds within a 90-second run budget.
The signal sends a cancellation request. Use the call's positive safe integer `timeout_secs` option
for a per-call execution limit enforced by the worker.

```ts
import { OrnoError, run } from "@doctormozg/orno";

const apiKey = process.env.OPENROUTER_API_KEY;
if (!apiKey) throw new Error("Set OPENROUTER_API_KEY.");

const { output: review } = await run(
  () => ({
    budget: { max_agent_calls: 1, timeout_secs: 90 },
    agents: {
      reviewer: {
        provider: "openrouter",
        model: "openai/gpt-5",
        policy: {
          max_iterations: 2,
          max_total_tokens: 10_000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_network: false,
          allow_mutations: false,
          max_parse_retries: 0,
        },
      },
    },
  }),
  async (ctx) => {
    try {
      const result = await ctx.agent.reviewer("Review the diff.", {
        signal: AbortSignal.timeout(60_000),
      });
      return result.text;
    } catch (error: unknown) {
      if (error instanceof OrnoError && error.kind === "cancelled") return null;
      throw error;
    }
  },
  { secrets: { OPENROUTER_API_KEY: apiKey } },
);
```

Aborting the signal sends a `cancel` request for the dispatched call. If
cancellation takes effect, the worker emits `node_finished` with failure kind
`cancelled` and reason `cancelled by the embedder`. The call then rejects with
an `OrnoError` of kind `cancelled` and `details.node_id` such as `reviewer#1`.
A worker reply already on its way can still resolve the call or reject it
with another failure. A queued call can settle as cancelled while all parallel
slots are occupied. The run and its other calls can continue. `AbortError`
signals run-level teardown. Only agent calls take a per-call `signal`.

Privacy policy also applies to the cancellation settlement. Suppose the
agent's `middleware.pii.fields` include a rule that blocks `/reason`, such as
`{ id: "private-reason", pointer: "/reason", action: "block" }`. An effective
cancel then reports failure kind `privacy_blocked` in both `node_finished` and
the worker's reply, for a queued or a running call. The call rejects with an
`OrnoError` of kind `privacy_blocked`.

- With an already-aborted signal, the call rejects at once with kind
  `cancelled` and no `node_id`. The SDK skips sending it even with an older
  worker, so it never counts toward `max_agent_calls`.
- A live signal on a worker without the `cancel` capability rejects with kind
  `protocol`, and `details.worker_version` names the worker (see the
  [error reference](https://github.com/DoctorMozg/orno/blob/master/docs/reference/errors.md#sdk-protocol)).
- Admission spends one call against `max_agent_calls`. The worker charges
  tokens when a provider response arrives with usage. An interrupted provider
  request that returns no usage adds no tokens.
- You can return as soon as you catch the worker's cancellation error. The
  event for that call has already been emitted. When `finish` or `fail`
  reaches the worker, it waits up to 2 seconds for replies to any other
  calls whose cancellation it has received. Run teardown ends calls still
  running after that. The worker writes no new callback `tool_call` once it
  handles `finish` or `fail` (see [Callback tools](#callback-tools)).

`timeoutSecs` is a backstop against a hung worker. It defaults to the plan's
`budget.timeout_secs` plus 60 seconds, since the worker enforces the budget
itself after MCP setup. When it expires the SDK throws an `OrnoError` with kind
`worker_timeout`. The worker must also open the SDK session within 30 seconds.
The error's `details` follow `WorkerTimeoutDetails`: `phase` is `handshake` or
`run`, and `elapsed_secs` counts from the worker's spawn (see the
[error reference](https://github.com/DoctorMozg/orno/blob/master/docs/reference/errors.md#sdk-worker_timeout)).
On shutdown the SDK closes the worker's stdin, waits 10 seconds, sends
`SIGTERM` (POSIX only), waits 3 more seconds, then kills it. On POSIX the
worker runs in its own process group, so terminal signals reach it only
through the SDK.

Use `workerEnv` to give the worker a specific process environment. Pass
`{}` to start without inherited application variables. Include variables
the worker needs, such as `PATH` for commands. Both maps take string values
and nonempty names without `=` or NUL. Pass credentials through
`secrets` instead. On Windows, Node may supply OS variables such as
`SystemRoot`. Your Node callbacks use the application's environment.

When Orno reports a structured run failure, the SDK throws an `OrnoError`
with `kind` and `details`. A run that exceeds its wall-clock budget has kind
`budget_exceeded` and `details.budget_kind` of `wall_clock`.
A failed `ctx.agent` or `ctx.cmd` call rejects with one too: it carries the
call's `node_id` (`review#1`) when the worker supplies it, and the node failure's fields, such as
`tool_name` and `reason_code` for kind `tool_denied`. When the run callback
throws, the `OrnoError` has kind `exception`, its `cause` is the thrown value,
and `stack_tail` holds the top frames of its stack, redacted like any other
diagnostic. Check `error.details.kind` to narrow the fields in TypeScript.
A failure kind this SDK doesn't recognize keeps its name on `error.kind`
and exposes its fields through details of kind `unknown`. Worker startup,
transport, and protocol failures also use `OrnoError`. Aborting the whole
run via its signal throws an `AbortError`.

`orno.workerInfo()` resolves to the worker `run()` would start, without
opening a session: its `path`, its `source` (`env` for `ORNO_BINARY`, or
`bundled`), its `version`, the SDK's `sdkVersion` (`orno.version`), and
whether the two are `compatible`, which means the same major.minor. `run()`
emits a process warning when they differ.

## Stream text deltas

Pass `onDelta` to an agent call to get text as the model generates it. This
run callback uses a plan that declares a `reviewer` agent.

```js
await run(plan, async (ctx) => {
  const result = await ctx.agent.reviewer("Review the diff.", {
    onDelta: ({ text }) => {
      process.stdout.write(text);
    },
  });
  return result.text;
});
```

The SDK calls `onDelta` synchronously, in order, before the agent call
settles. Each `StreamDelta` has `kind` set to `"text"`, plus `text` and
`nodeId`. Passing an async function throws `TypeError`. If the callback
throws, the SDK emits an `ORNO_ON_DELTA_ERROR` warning and the call
continues. If the worker lacks the `deltas` capability, the SDK rejects with
an `OrnoError` of kind `protocol` before sending the call.

Join the chunks to get the redacted text of the call's streamed model turns
in order. The joined text matches `result.text` only for a successful
plain-text single-turn call. With tool calls, it also includes text from
earlier turns. With `output_schema`, the worker omits the validated JSON
answer from the stream and returns it as `result.text`.

The last chunk may arrive just before the reply. The worker holds back
enough text to redact a known secret split across chunks.

Only top-level conversation turns stream. The worker skips streaming for
subagents, history-compaction summaries and calls under `pii` middleware.
Strict replay and replayed prefix calls on resume read recorded results without
streaming in both the CLI and the SDK. Streamed Anthropic turns keep the
provider blocks the provider finished streaming, the same `raw` blocks a
non-streamed turn returns, with the same privacy filtering. A turn keeps at
most 64 blocks and 4 MiB of block data per attempt; blocks past either bound,
and a block still open when the stream ends, are left out.

## Callback tools

A plan's `callback_tools` are agent tools served by your own functions. Pass
one function per declared name in the `tools` option; the keys must match the
plan's exactly, or `run()` throws an `Error` before the worker starts the run.
An agent calls the tool as `callback.<name>` once it lists that name in
`allowed_tools`.

```ts
const lookup: CallbackToolFn = async (args) => ({ name: args.q ?? null, role: "admin" });

plan.callback_tools = {
  lookup: {
    description: "Look a user up by name.",
    input_schema: { type: "object", properties: { q: { type: "string" } } },
    effect: "read_only",
    timeout_secs: 10,
  },
};
await run(() => plan, pipeline, { tools: { lookup } });
```

A function may be synchronous or `async`. Its optional second parameter
receives a frozen context with `agentNodeId`, the ID of the calling agent
node. A string result goes to the model as
is, and any other JSON value as compact JSON. A result must be plain JSON, as
for `run()`: a `BigInt`, a cycle, a non-finite number or a class instance such
as a `Date` counts as a failure. When the function throws or its result is not
JSON, the model receives `<ErrorName>: <message>` as a tool error, where
`<ErrorName>` is the error's `name` (such as `TypeError`), not the tool's, and
the SDK reports the error with its stack through `console.error`. A call that
outlives `timeout_secs` gives the model a timeout error. `orno run` cannot
serve callback tools and refuses such a plan. See
[Tools › `callback.<name>`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/tools.md#callbackname).

Once the worker processes the cancel request, it stops starting callback frames
for that agent call. A frame whose first byte reached the worker's stdout pipe
before the cutoff can finish writing. A handler already started by the SDK
can finish locally, and its result is discarded.

The same cutoff applies to the whole run once the worker handles `finish` or
`fail`. From then on it writes no new `tool_call` for any agent call. A
callback whose frame has written zero bytes fails with the terminal invocation
error `the SDK host that serves callback tools disconnected`. So does a
callback an agent starts during the cancellation wait. The worker gives earlier
cancels up to 2 seconds from handling the terminal frame, including time spent
writing queued replies. It then fails any still-pending callbacks it already
sent with the same error. A reply frame already being written may take longer
to reach a slow reader. Run teardown can end an agent call before the callback
error reaches it. A callback frame that started writing before the cutoff can
still run its handler, and the worker ignores its late result.

The run's wall-clock deadline (`budget.timeout_secs`) also limits callback
dispatch. At expiry, the worker skips queued callback frames with zero bytes
written. A frame already in progress can only continue writing before the
original deadline.

## Loop hooks

Pass the `hooks` option to let your application decide whether an agent loop
can continue. For example, add a `beforeDispatch` hook to the callback tool
example above to block the lookup before it runs. Match both the model-facing
name `callback_lookup` and the declared name `callback.lookup`.

```ts
import { HookAbort, run, type LoopHooks } from "@doctormozg/orno";

const hooks: LoopHooks = {
  beforeDispatch(_ctx, turn): void {
    if (turn.calls.some((call): boolean =>
      call.fn_name === "callback_lookup" || call.fn_name === "callback.lookup"
    )) {
      throw new HookAbort("Lookups are disabled for this run");
    }
  },
};

await run(() => plan, pipeline, { tools: { lookup }, hooks });
```

Each optional `LoopHooks` handler takes a `HookContext` and can be
synchronous or async. Object and class methods keep their original `this`
receiver.

| Hook | Arguments after the context |
| --- | --- |
| `beforeLlmCall` | `LlmCallKind` (`"turn"`, `"summary"`, or `"other"`) before a model request |
| `beforeDispatch` | `AssistantTurn` before any tool call in the turn runs |
| `afterResult` | `ChatToolCall` and `ToolResultMessage` after a tool result is ready to record |

`nodeId` identifies the root call even inside a subagent. For the agent
running the hook, use `agentName`, `depth` (0 at the root), and its zero-based
`iteration`.

Return to allow the loop to continue. Throw `new HookAbort(reason)` to stop
the agent call. When a handler throws an unexpected error, the SDK sends
`<ErrorName>: <message>` as the abort reason. For a thrown value other than
an error it uses the value's type and text when available. The reason goes
in the reply to the worker. The SDK logs a fixed `console.error` message
naming the hook. A disconnect while the worker is waiting also fails
the hook closed. A winning abort normally rejects with `OrnoError` kind
`executor_error`. The worker may redact or shorten the message, which starts
as ``hook `<kind>` aborted the agent run: <reason>``. Settlement privacy rules
can return `privacy_blocked`. The run fails if the error escapes its callback.

If you register any handlers, the worker's `ready` frame must advertise
`hooks`. Otherwise `run()` rejects with `OrnoError` kind `protocol` before
sending `start`. In the `start` frame, the SDK lists just the registered hooks
using the wire names `before_llm_call`, `before_dispatch`, and `after_result`.
An empty registry omits the list. For each invocation, the worker sends a
`hook` frame and waits for a matching `hook_result` with an optional abort
reason. Strict replay and replayed prefix calls on resume do not fire hooks;
live runs and live calls after a miss on resume do.

In `beforeDispatch`, the model's `turn.calls[].fn_arguments` and
`turn.reasoning` reach the hook unredacted. Both skip `pii` filtering and
secret redaction. When `pii` is enabled, the response privacy check covers
the turn text, tool names and IDs, and readable data in `turn.raw` provider
blocks. Opaque raw fields pass through. `afterResult` receives the call and
result prepared for core history and the transcript. The worker can apply
further protection when it settles the SDK reply. Follow your application's
data policy before storing hook inputs. Interrupted tool results are
recorded in the transcript without firing the hook.

With no separate hook timeout, the worker waits for a hung hook only up to
the run deadline. Your handler may keep running after the worker stops
waiting. While an async hook is suspended, the SDK can still read other
replies. Awaiting another call from the same run can wait for a scheduler
slot that the paused call holds, and a new agent call can enter the same
hooks again.

Aborting the agent call's `signal` requests cancellation. When the worker
observes the cancel, it drops a pending hook. At any depth, it ignores
answers it reads after the cancel. When cancellation takes effect, the call
normally rejects with `OrnoError` kind `cancelled`. See the cancellation
example above for how privacy rules can yield `privacy_blocked`. At the root,
an answer the worker reads
first takes precedence. An abort can end the call with `executor_error`.
An allow is followed by another cancel check, except for an allowed
`afterResult` after an already accepted `Respond`. For a subagent, the
parent can still cancel until root dispatch receives the child's abort.
A child failure event alone does not settle the call.

## Middleware

Set `middleware` in `PlanSpec` to configure defaults. An agent inherits any
setting it omits. Its own settings object replaces the default for that
control, and `false` disables the control for that agent.

```ts
import { isReportedUsage, run, type PlanSpec } from "@doctormozg/orno";

const plan = () => ({
  budget: { max_agent_calls: 1, timeout_secs: 30 },
  middleware: {
    pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] },
    cache_telemetry: {},
  },
}) satisfies PlanSpec;

await run(plan, () => ({ contact: "demo@example.test" }), {
  onEvent({ event }) {
    if (event.type === "run_finished" && event.ok === true) {
      console.log(event.output); // { contact: "[REDACTED:EMAIL]" }
    }
    if (event.type === "llm_response_received" && isReportedUsage(event.reported_usage)) {
      console.log(event.reported_usage.cache_read_tokens);
    }
  },
});
```

### Typed events

`onEvent` receives each envelope with an open `event`. `isEvent` narrows it to
the generated type for one event, such as `RunFinishedEvent`; `KnownEvent` is
the union of every type this SDK knows. Events from a newer engine still
reach `onEvent` and fail every `isEvent` check except a plain `event.type`
comparison.

```ts
import { isEvent } from "@doctormozg/orno";

await run(plan, () => null, {
  onEvent({ event }) {
    if (isEvent(event, "node_finished") && event.failure?.kind === "tool_denied") {
      console.log(event.node_id, event.failure.reason_code);
    }
  },
});
```

Privacy policy applies to supported Orno model, tool, command, event, and
settlement boundaries. The SDK keeps the local callback's original return
value and type in `RunResult.output`. Use `run_finished.output` when logging
the worker's protected copy. Cache telemetry appears on supported model
responses and is separate from normalized billing and budget usage.
See the [middleware reference](https://github.com/DoctorMozg/orno/blob/master/docs/reference/middleware.md)
for all controls and their boundaries.

## Recording, replay and resume

Pass `record`, `replay`, or `resume` in `RunOptions` to record a live run,
replay a recording offline, or resume from a recording and write a combined
tape:

```ts
// Record a live run (creates a mode 0600 file; fails if it already exists)
await run(plan, pipeline, { env: { STAGE: "prod" }, record: "run.ndjson" });

// Replay offline with zero live commands, LLM calls, or MCP servers
await run(plan, pipeline, { replay: "run.ndjson" });

// Resume from a prefix and write a combined recording that replays strictly offline
await run(plan, pipeline, {
  env: { STAGE: "prod" },
  resume: "run.ndjson",
  record: "combined.ndjson",
});
```

- **Recorded `env` binding on replay:** On strict `replay`, the worker sends
  the recorded `env` in its `ready` frame and the SDK binds that frozen object
  into `PlanContext.env` (before `plan(ctx)` runs) and `RunContext.env`,
  overriding any live `env` option. On `resume`, `PlanContext.env` and
  `RunContext.env` keep your live `env`.
- **Cross-host playback:** Recordings use format version 2 across the CLI,
  Node.js, and Python. Set the same `workflow` name in `PlanSpec` on both sides
  to replay or resume across hosts. To replay an SDK recording on the CLI, pass
  `--script <pipeline.js>` to `orno replay <tape> --script <pipeline.js>`.
- **Deferred MCP startup on resume:** When a resumed pipeline references MCP
  servers, Orno defers MCP startup until the first live agent call after a miss.
  An all-hit resume—or a resume with only non-agent misses when the run makes no
  subsequent live agent call—starts zero MCP processes.
- **Offline `callback_tools` on replay:** Omitting `tools` (`tools: undefined`)
  is allowed during strict `replay` because callback tools are never invoked.
  Passing `tools` explicitly (including `tools: {}`) still validates handlers
  against `callback_tools`.
- **Pre-start refusals:** Conflicting options (`replay` with `record` or
  `resume`, the same resolved path for `record` and `resume`, or empty,
  whitespace-only, or NUL-containing paths) reject with an `OrnoError` of kind
  `invalid_options` before spawning the worker (non-string values throw
  `TypeError`). Worker Stage 1 refusals (`tape_io`, `tape_format`, symlink
  `invalid_options`) fail before `plan` or the run callback runs; Stage 2
  refusals (`plan_invalid`, `tape_identity`, `tape_privacy`,
  `preflight_failed`) fail before the run callback runs. Both `RefusalKind` and
  `RefusalErrorDetails` are exported from `@doctormozg/orno` (see
  [SDK `refused`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/errors.md#sdk-refused)).
- **Cancellation while recording:** Aborting `signal` (`AbortController.abort()`)
  during a recording run closes worker stdin and allows the worker's bounded
  grace exit so the recording captures the interruption cleanly for later resume
  or replay.

## Testing offline

`@doctormozg/orno/testing` exports `FakeLlm`, a local stand-in for the
Anthropic Messages API, so a test can run a pipeline's agents without a model
or network access. Point an `anthropic` agent's `base_url` at `fake.baseUrl`,
queue replies with `fake.reply()`, and check what the agent sent through
`fake.requests`:

```js
import assert from "node:assert/strict";
import { run } from "@doctormozg/orno";
import { FakeLlm } from "@doctormozg/orno/testing";

const fake = await FakeLlm.start();
try {
  fake.reply({ text: "hello from fake" });
  const { output } = await run(
    () => ({
      budget: { max_agent_calls: 1, timeout_secs: 30 },
      agents: {
        helper: {
          provider: "anthropic",
          model: "claude-test",
          base_url: fake.baseUrl,
          policy: {
            max_iterations: 2,
            max_total_tokens: 10_000,
            max_tool_calls: 0,
            max_subagent_depth: 0,
            allow_network: false,
            allow_mutations: false,
            max_parse_retries: 0,
          },
        },
      },
    }),
    async (ctx) => (await ctx.agent.helper("Say hello.")).text,
  );
  assert.equal(output, "hello from fake");
  assert.equal(fake.requests[0]?.model, "claude-test");
  console.log(fake.requests[0]?.messages);
} finally {
  await fake.close();
}
```

No API key is needed while `base_url` is set. Replies are served in order. To
script a tool call, queue `fake.reply({ toolCalls: [{ name: "Read", input:
{ path: "notes.txt" } }] })` and then the text reply that follows it; `usage`
sets the token counts the agent reports. When the queue runs out, the fake
answers with HTTP 500 and a message naming `FakeLlm`. Orno retries a 500 a few
times, then the agent call rejects with an `OrnoError`.

`FakeLlm` only serves complete replies. Leave `onDelta` unset in tests
that use it.

The CLI continues to run standalone pipeline files, and recordings are portable
across the CLI, Node.js, and Python SDKs when both plans declare the same
`workflow`.

The package uses ES modules and supports Node.js 18.19 and later. It includes
binary dependencies for Linux x64 and ARM64 (static, for glibc and musl),
macOS ARM64, and Windows x64.
The types require TypeScript 5.4 or later. Set `ORNO_BINARY` to use a matching
local build.
