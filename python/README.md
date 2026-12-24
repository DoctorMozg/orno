# Orno for Python

Install Orno to call it from Python or use the CLI.

The [full SDK example][sdk-example] covers a disposable Git workflow with
parallel worktrees, a verified merge, command options, secrets, middleware,
events, and optional agent and MCP calls.

```sh
python -m pip install orno
orno --version
```

```python
import asyncio
import sys

import orno


def plan(ctx: orno.PlanContext) -> orno.PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "commands": {
            "greet": {
                "argv": [sys.executable, "-c", "import sys; print(f'Hello, {sys.argv[1]}')"],
            },
        },
    }


async def main() -> None:
    name = "Orno"

    async def pipeline(ctx: orno.RunContext) -> dict[str, str]:
        result = await ctx.cmd["greet"]([name])
        if not result.ok:
            raise RuntimeError(result.stderr)
        return {"greeting": result.stdout.strip()}

    result = await orno.run(plan, pipeline)
    print(result.output["greeting"])


asyncio.run(main())
```

The plan callback returns a `PlanSpec` synchronously. The second callback may
be synchronous or asynchronous and returns a JSON-compatible value.
`RunResult.output` has the callback's return type. The package ships its type
annotations for use with strict type checkers. Command and agent names are
looked up in the plan at runtime.

The callbacks run in your application with its Python permissions. The Rust
worker validates the plan and applies Orno's budgets and policies to calls made
through `ctx`. `RunResult.output` contains the original callback value.
`run_finished` events carry Orno's redacted copy.

Use the `cwd`, `env`, `secrets`, `on_event`, `record`, `replay`, and `resume`
keyword arguments to set the worker directory, pass pipeline data to `ctx.env`,
supply secrets, receive structured events, or
[record, replay, and resume runs](#recording-replay-and-resume). To cancel a
run, cancel the asyncio task awaiting it.

`secrets` maps each secret name to its value, for example
`secrets={"OPENAI_API_KEY": key}`. Its keys are the names the plan may
reference with `orno.secret(name)`, and a provider key such as
`OPENAI_API_KEY` in the map authenticates that provider. The SDK sends the
values to the worker over its stdin pipe, so the worker does not read them from
its environment. Orno redacts every secret value: it never appears in events,
recordings, logs, error messages or `OrnoError.details`. Names must be
non-empty and must not contain `=`, and values must be strings. A list of names
is rejected with `TypeError`.

`max_parallel`, `excerpt_bytes`, and `max_node_output_bytes` set the run limits
of `orno run --max-parallel`, `--stderr-tail-bytes`, and
`--max-node-output-bytes`. The worker checks them the same way, so an
out-of-range value such as `max_parallel=0` fails the run with an `OrnoError`
that names the option.

When a run ends, by cancellation, failure, or the callback returning, any
`ctx` call still pending in a callback raises `asyncio.CancelledError`. Let it
propagate: swallowing it keeps a cancelled task running. See the `cancelled`
row of [`NodeFailure`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/events.md#nodefailure) for the
worker's side.

The `timeout_secs` keyword argument is a backstop against a hung
worker. It defaults to the plan's `budget.timeout_secs` plus 60 seconds, since
the worker enforces the budget itself after MCP setup. When it expires the SDK
raises `OrnoError` with kind `worker_timeout`. The worker must also open the
SDK session within 30 seconds. The error's `details` follow
`orno.WorkerTimeoutDetails`: `phase` is `handshake` or `run`, and
`elapsed_secs` counts from the worker's spawn (see the
[error reference](https://github.com/DoctorMozg/orno/blob/master/docs/reference/errors.md#sdk-worker_timeout)).
On shutdown the SDK closes the worker's stdin,
waits 10 seconds, sends `SIGTERM` (POSIX only), waits 3 more seconds, then
kills it. The worker runs in its own session, so terminal signals reach it only
through the SDK.

Use `worker_env` to give the worker a specific process environment. When
provided, it replaces the inherited environment, including when you pass
`{}`. Include variables the worker needs, such as `PATH` for commands and
`SystemRoot` on Windows. Pass credentials through `secrets` instead. Your
Python callbacks use the application's environment.

When Orno reports a structured run failure, the SDK raises an `OrnoError`
with `kind` and a read-only `details` mapping. A run that exceeds its wall-clock budget has kind
`budget_exceeded` and a `budget_kind` of `wall_clock` in its details.
A failed `ctx.agent` or `ctx.cmd` call raises one too: its details hold the
call's `node_id` (`review#1`) and the node failure's fields, such as
`tool_name` and `reason_code` for kind `tool_denied`. When the run callback
raises, the `OrnoError` has kind `exception`, its `__cause__` is your
exception, and `details["stack_tail"]` holds the last lines of its traceback,
redacted like any other diagnostic.

`orno.worker_info()` reports the worker `run()` would start without opening a
session: its `path`, its `source` (`env` for `ORNO_BINARY`, `bundled`, or
`path`), its `version`, the SDK's `sdk_version` (`orno.__version__`), and
whether the two are `compatible`, which means the same major.minor. `run()`
issues a `RuntimeWarning` when they differ. The SDK reads its generated
version file when distribution metadata is absent. An unbuilt checkout
reports `0+unknown` and skips the warning. If the worker is missing,
`worker_info()` raises `FileNotFoundError`.

## Callback tools

A plan's `callback_tools` are agent tools served by your own functions. Pass
one function per declared name with `tools=`; the keys must match the plan's
exactly, or `run()` raises `ValueError` before the worker starts the run. An
agent calls the tool as `callback.<name>` once it lists that name in
`allowed_tools`.

```python
async def lookup(args: dict[str, orno.JsonValue]) -> orno.JsonValue:
    return {"name": args["q"], "role": "admin"}

plan_spec["callback_tools"] = {"lookup": {
    "description": "Look a user up by name.",
    "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}},
    "effect": "read_only",
    "timeout_secs": 10,
}}
result = await orno.run(plan, pipeline, tools={"lookup": lookup})
```

A function may be synchronous or a coroutine function, typed as
`orno.CallbackToolFn`. Declare a required second positional parameter of
type `orno.CallbackToolContext` to read its `agent_node_id`. Handlers that
accept a single argument are called with the tool arguments alone.
A string result goes to the model as is, and any other
JSON value as compact JSON. When the function raises, the model receives
`<ExceptionType>: <message>` as a tool error and the SDK logs the exception with
its traceback on the `orno._run` logger. A call that outlives `timeout_secs`
gives the model a timeout error. `orno run` cannot serve callback tools and
refuses such a plan. See
[Tools › `callback.<name>`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/tools.md#callbackname).

A synchronous function runs on the event loop, like `on_event`, so the whole
session waits until it returns: no events, no other calls and no other tool
results move in the meantime. Write slow or blocking handlers as `async def`, or
offload the blocking part with `await asyncio.to_thread(...)`.

Once the worker processes the cancel request (see [Python differences](#python-differences)),
it stops starting callback frames for that agent call. A frame whose first byte
reached the worker's stdout pipe before the cutoff can finish writing and run
its handler. The worker discards the late result.

The same cutoff applies to the whole run once the worker handles `finish` or
`fail`. The SDK sends one of them when the run callback returns or raises. From
then on the worker writes no new `tool_call` for any agent call. A callback
whose frame has written zero bytes fails with the terminal invocation error
`the SDK host that serves callback tools disconnected`. So does a callback an
agent starts during the cancellation wait. The worker gives earlier cancels up
to 2 seconds from handling the terminal frame, including time spent writing
queued replies. It then fails any still-pending callbacks it already sent with
the same error. A reply frame already being written may take longer to reach a
slow reader. Run teardown can end an agent call before the callback error
reaches it. A callback frame that started writing before the cutoff can still
run its handler, and the worker ignores its late result.

The run's wall-clock deadline (`budget.timeout_secs`) also limits callback
dispatch. At expiry, the worker skips queued callback frames with zero bytes
written. A frame already in progress can only continue writing before the
original deadline.

## Loop hooks

Pass `hooks=` to let your application decide whether an agent loop can
continue. For example, add a `before_dispatch` hook to the callback tool
example above to block the lookup before it runs. Match both the model-facing
name `callback_lookup` and the declared name `callback.lookup`.

```python
def block_lookup(_ctx: orno.HookContext, turn: orno.AssistantTurn) -> None:
    if any(
        call["fn_name"] in {"callback_lookup", "callback.lookup"} for call in turn.calls
    ):
        raise orno.HookAbort("Lookups are disabled for this run")


result = await orno.run(
    plan,
    pipeline,
    tools={"lookup": lookup},
    hooks={"before_dispatch": block_lookup},
)
```

Every handler takes a frozen `HookContext` and can be synchronous or async.
Register any of these `LoopHooks` entries.

| Hook | Arguments after the context |
| --- | --- |
| `before_llm_call` | `LlmCallKind` (`"turn"`, `"summary"`, or `"other"`) before a model request |
| `before_dispatch` | `AssistantTurn` before any tool call in the turn runs |
| `after_result` | `ChatToolCall` and `ToolResultMessage` after a tool result is ready to record |

`node_id` identifies the root call even inside a subagent. For the agent
running the hook, use `agent_name`, `depth` (0 at the root), and its zero-based
`iteration`.

Return to allow the loop to continue. Raise `orno.HookAbort(reason)` to stop
the agent call. For other exceptions, the SDK sends
`<ExceptionType>: <message>` as the abort reason, when available. The reply
to the worker carries the reason, and the warning reports the hook and
traceback frame locations. A disconnect while the worker is waiting also
fails the hook closed. A winning abort normally raises `OrnoError` with kind
`executor_error`. The worker may redact or shorten the message, which starts
as ``hook `<kind>` aborted the agent run: <reason>``. Settlement privacy rules
can return `privacy_blocked`. The run fails if the error escapes its callback.

If you register any handlers, the worker's `ready` frame must advertise
`hooks`. Otherwise `run()` raises `OrnoError` with kind `protocol` before
sending `start`. In the `start` frame, the SDK lists just the registered
hooks and omits the list when it is empty. For each invocation, the worker
sends a `hook` frame and waits for a matching `hook_result` with an optional
abort reason. Strict replay and replayed prefix calls on resume do not fire
hooks; live runs and live calls after a miss on resume do.

In `before_dispatch`, the model's `turn.calls[].fn_arguments` and
`turn.reasoning` reach the hook unredacted. Both skip `pii` filtering and
secret redaction. When `pii` is enabled, the response privacy check covers
the turn text, tool names and IDs, and readable data in `turn.raw` provider
blocks. Opaque raw fields pass through. `after_result` receives the call and
result prepared for core history and the transcript. The worker can apply
further protection when it settles the SDK reply. Follow your application's
data policy before storing hook inputs. Interrupted tool results are
recorded in the transcript without firing the hook.

With no separate hook timeout, the worker waits for a hung hook only up to
the run deadline. The SDK waits for async hook cleanup for at most the
time left on its run deadline. A handler may keep running after the
SDK stops waiting for it. While an async hook is suspended, the SDK can
still read other replies. Awaiting another call from the same run can wait
for a scheduler slot that the paused call holds, and a new agent call can
enter the same hooks again.

Cancelling the asyncio task awaiting an agent call raises
`asyncio.CancelledError` and requests cancellation from the worker. When
the worker observes the cancel, it drops a pending hook. At any depth, it
ignores answers it reads after the cancel. At the root, an answer it reads
first takes precedence. An abort can end the worker call with
`executor_error`. An allow is followed by another cancel check, except for
an allowed `after_result` after an already accepted `Respond`. For a
subagent, the parent can still cancel until root dispatch receives the
child's abort. A child failure event alone does not settle the call.

## Python differences

The SDK follows the JavaScript pipeline API with a few Python idioms:

- `ctx.agent` and `ctx.cmd` are read-only mappings. An unknown name raises
  `KeyError("unknown agent 'x'; declared: a, b")` (or `unknown command`), where
  the JavaScript API throws a `TypeError`. `in`, `.get()`, and iteration work as
  on any mapping.
- The run callback may be a regular function or a coroutine function. A
  coroutine is awaited, and `ctx` calls are coroutines, so fan out with
  `asyncio.gather`. The plan callback must return its `PlanSpec` synchronously.
- When a run ends with calls still pending, or the task awaiting `run()` is
  cancelled, those calls raise `asyncio.CancelledError`. Let it propagate.
- Cancelling a task awaiting `ctx.agent[...]` raises `asyncio.CancelledError`
  at the agent await. When `asyncio.timeout` or `asyncio.wait_for` reaches its
  deadline, it cancels the await and raises `TimeoutError` to its caller.
  Cancelling an `asyncio.gather` cancels every affected agent await.
- For each cancelled agent call still awaiting a reply, the SDK sends the
  worker a `cancel`. If cancellation takes effect, `node_finished` reports
  kind `cancelled` and reason `cancelled by the embedder`. A queued call can
  settle as cancelled while all parallel slots are occupied. A worker reply
  can win the race with the cancel frame.
- Privacy policy also applies to the cancellation settlement. Suppose the
  agent's `middleware.pii.fields` include a rule that blocks `/reason`, such as
  `{"id": "private-reason", "pointer": "/reason", "action": "block"}`. An
  effective cancel then reports failure kind `privacy_blocked` in
  `node_finished` and the worker's reply, for a queued or a running call. The
  await still raises `asyncio.CancelledError`, and `on_event` receives the
  worker's failure kind.
- Only agent calls are cancelled in the worker. A cancelled `ctx.cmd`,
  `ctx.worktree` or `ctx.merge` call raises `CancelledError` in your code while
  the worker keeps running it.
- Admission spends one call against `max_agent_calls`. The worker charges
  tokens when a provider response arrives with usage. An interrupted provider
  request that returns no usage adds no tokens.
- You can return from the run callback right after catching the cancellation.
  On `finish` or `fail`, the worker waits up to 2 seconds for pending replies
  to calls whose cancellation it has received. Run teardown ends calls still
  running after that with the teardown reason.
- With an older worker that lacks `cancel`, the agent await still raises
  `CancelledError`. Python logs one warning per run on `orno._run` with the
  worker version and raises no capability error. The worker call keeps
  running until it finishes or the run ends, whichever comes first. Any
  reply that arrives after the await was cancelled is dropped.
- `on_event` runs synchronously in the SDK's read loop, so it must be a regular
  function: a coroutine function raises `TypeError` before the worker starts.
  If it raises, the SDK logs the exception on the `orno._run` logger and the run
  continues. Pass `on_event_error="raise"` to abort the run with the exception
  instead.

Use this run callback with a plan that declares a `review` agent and a run
budget longer than 60 seconds. The callback returns `None` if its deadline
expires.

```python
async def pipeline(ctx: orno.RunContext) -> str | None:
    try:
        async with asyncio.timeout(60):
            return (await ctx.agent["review"]("Review the diff.")).text
    except TimeoutError:
        return None
```

## Stream text deltas

Pass `on_delta` to an agent call to get text as the model generates it. This
run callback uses a plan that declares a `review` agent.

```python
import orno


async def pipeline(ctx: orno.RunContext) -> str:
    def show(delta: orno.StreamDelta) -> None:
        print(delta["text"], end="", flush=True)

    result = await ctx.agent["review"]("Review the diff.", on_delta=show)
    return result.text
```

The SDK calls `show` synchronously, in order, before the agent call returns.
Each `StreamDelta` has `kind` set to `"text"`, plus `text` and `node_id`.
Passing a coroutine function raises `TypeError`. If the callback raises, the
SDK logs a warning on `orno._run` and the call continues. If the worker lacks
the `deltas` capability, the SDK raises an `OrnoError` of kind `protocol`
before sending the call.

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

## Middleware

Set `middleware` in the `PlanSpec` for run-wide defaults. An agent inherits
omitted controls, replaces a control's settings with an object, or disables
it with `False`. The native worker applies the same [middleware][middleware]
as a CLI pipeline.

```python
def plan(_ctx: orno.PlanContext) -> orno.PlanSpec:
    return {
        "budget": {"max_agent_calls": 1, "timeout_secs": 30},
        "middleware": {
            "pii": {
                "recognizers": [{"id": "email", "kind": "email", "action": "redact"}]
            },
            "context_budget": {"window_tokens": 16000, "completion_reserve": 2000},
            "cache_telemetry": {},
        },
    }
```

Privacy rules apply in the worker to native command and agent replies,
diagnostics, events, and run settlement. A privacy refusal of a native call
raises an `OrnoError` with kind `privacy_blocked`. Python code runs in the
application and keeps the original callback value in `RunResult.output`.
Read the protected run copy from the `run_finished` event.

With cache telemetry enabled, pass an event callback to read the optional
`reported_usage` on LLM responses. This reports provider counts separately
from the agent's normalized token usage.

```python
def on_event(envelope: orno.EventEnvelope) -> None:
    event = envelope["event"]
    if event["type"] == "llm_response_received":
        usage = event.get("reported_usage")
        if orno.is_reported_usage(usage):
            print(usage["cache_read_tokens"])
```

An envelope's `event` is an open mapping, so events from a newer engine still
type-check. `is_event` narrows it to the generated `TypedDict` for one event,
such as `RunFinishedEvent`, and `KnownEvent` is the union of every event this
SDK knows:

```python
def on_event(envelope: orno.EventEnvelope) -> None:
    event = envelope["event"]
    if orno.is_event(event, "run_finished") and not event["ok"]:
        print(event["failed_nodes"], event.get("error"))
```

## Recording, replay and resume

Pass `record`, `replay`, or `resume` (each a `str` or `os.PathLike[str]`) to
`orno.run()` to record a live run, replay a recording offline, or resume from a
recording and write a combined tape:

```python
# Record a live run (creates a mode 0600 file; fails if it already exists)
await orno.run(plan, pipeline, env={"STAGE": "prod"}, record="run.ndjson")

# Replay offline with zero live commands, LLM calls, or MCP servers
await orno.run(plan, pipeline, replay="run.ndjson")

# Resume from a prefix and write a combined recording that replays strictly offline
await orno.run(
    plan,
    pipeline,
    env={"STAGE": "prod"},
    resume="run.ndjson",
    record="combined.ndjson",
)
```

- **Recorded `env` binding on replay:** On strict `replay`, the worker sends
  the recorded `env` in its `ready` frame and the SDK binds it as a read-only
  mapping into `PlanContext.env` (before `plan(ctx)` runs) and `RunContext.env`,
  overriding any live `env` argument. On `resume`, `PlanContext.env` and
  `RunContext.env` keep your live `env`.
- **Cross-host playback:** Recordings use format version 2 across the CLI,
  Python, and Node.js. Set the same `workflow` name in `PlanSpec` on both sides
  to replay or resume across hosts. To replay an SDK recording on the CLI, pass
  `--script <pipeline.js>` to `orno replay <tape> --script <pipeline.js>`.
- **Deferred MCP startup on resume:** When a resumed pipeline references MCP
  servers, Orno defers MCP startup until the first live agent call after a miss.
  An all-hit resume—or a resume with only non-agent misses when the run makes no
  subsequent live agent call—starts zero MCP processes.
- **Offline `callback_tools` on replay:** Omitting `tools` (`tools=None`) is
  allowed during strict `replay` because callback tools are never invoked.
  Passing `tools` explicitly (including `tools={}`) still runs normal handler
  validation against `callback_tools`.
- **Pre-start refusals:** Conflicting options (`replay` with `record` or
  `resume`, the same normalized path for `record` and `resume`, or empty,
  whitespace-only, or NUL-containing paths) raise `OrnoError` with
  `kind="invalid_options"` before spawning the worker (wrong types raise
  `TypeError`). Worker Stage 1 refusals (`tape_io`, `tape_format`, symlink
  `invalid_options`) fail before `plan()` or the run callback runs; Stage 2
  refusals (`plan_invalid`, `tape_identity`, `tape_privacy`,
  `preflight_failed`) fail before the run callback runs. Both `orno.RefusalKind`
  and `orno.RefusalErrorDetails` are exported (see
  [SDK `refused`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/errors.md#sdk-refused)).
- **Cancellation while recording:** Cancelling the asyncio task awaiting a
  recording run closes worker stdin and allows the worker's bounded grace exit
  so the recording captures the interruption cleanly for later resume or replay.

## Testing offline

`orno.testing.FakeLlm` is a local stand-in for the Anthropic Messages API, so
a test can run a pipeline's agents without a model or network access. Point an
`anthropic` agent's `base_url` at `fake.base_url`, queue replies with
`fake.reply()`, and check what the agent sent through `fake.requests`:

```python
import asyncio

import orno
from orno.testing import FakeLlm


async def main() -> None:
    async with FakeLlm() as fake:
        fake.reply(text="hello from fake")
        plan: orno.PlanSpec = {
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {
                "helper": {
                    "provider": "anthropic",
                    "model": "claude-test",
                    "base_url": fake.base_url,
                    "policy": {
                        "max_iterations": 2,
                        "max_total_tokens": 10_000,
                        "max_tool_calls": 0,
                        "max_subagent_depth": 0,
                        "allow_network": False,
                        "allow_mutations": False,
                        "max_parse_retries": 0,
                    },
                },
            },
        }

        async def pipeline(ctx: orno.RunContext) -> str:
            return (await ctx.agent["helper"]("Say hello.")).text

        result = await orno.run(lambda _: plan, pipeline)
        assert result.output == "hello from fake"
        assert fake.requests[0]["model"] == "claude-test"
        print(fake.requests[0]["messages"])


asyncio.run(main())
```

No API key is needed while `base_url` is set. Replies are served in order. To
script a tool call, queue `fake.reply(tool_calls=[{"name": "Read", "input":
{"path": "notes.txt"}}])` and then the text reply that follows it; `usage`
sets the token counts the agent reports. When the queue runs out, the fake
answers with HTTP 500 and a message naming `FakeLlm`. Orno retries a 500 a few
times, then the agent call raises `OrnoError`.

`FakeLlm` only serves complete replies. Leave `on_delta` unset in tests
that use it.

Orno supports Python 3.11 and later. Wheels contain an Orno executable for
Linux x64 and ARM64 (static, for glibc and musl distributions), macOS ARM64, or
Windows x64. On other platforms pip installs a wheel without an executable,
and the SDK uses an `orno` binary found on `PATH`, such as one installed with
`cargo install orno`. Set `ORNO_BINARY` to the absolute path of a matching
local build to override both.

For release and CLI details, see the [Orno repository](https://github.com/DoctorMozg/orno).

[middleware]: https://github.com/DoctorMozg/orno/blob/master/docs/reference/middleware.md
[sdk-example]: https://github.com/DoctorMozg/orno/blob/master/examples/sdk-pipelines.md
