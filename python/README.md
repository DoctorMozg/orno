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

Use the `cwd`, `env`, `secrets`, and `on_event` keyword arguments to set the
worker directory, pass pipeline data to `ctx.env`, declare secret names, or
receive structured events. To cancel a run, cancel the asyncio task awaiting it.

When a run ends, by cancellation, failure, or the callback returning, any
`ctx` call still pending in a callback raises `asyncio.CancelledError`. Let it
propagate: swallowing it keeps a cancelled task running. See the `cancelled`
row of [`NodeFailure`](https://github.com/DoctorMozg/orno/blob/master/docs/reference/events.md#nodefailure) for the
worker's side.

The `timeout_secs` keyword argument is a backstop against a hung
worker. It defaults to the plan's `budget.timeout_secs` plus 60 seconds, since
the worker enforces the budget itself after MCP setup. When it expires the SDK
raises `OrnoError` with kind `worker_timeout`. The worker must also open the
SDK session within 30 seconds. On shutdown the SDK closes the worker's stdin,
waits 10 seconds, sends `SIGTERM` (POSIX only), waits 3 more seconds, then
kills it. The worker runs in its own session, so terminal signals reach it only
through the SDK.

Use `worker_env` to give the worker a specific process environment. When
provided, it replaces the inherited environment, including when you pass
`{}`. Include variables the worker needs, such as `PATH` for commands,
`SystemRoot` on Windows, and credentials for the selected provider.
Orno resolves `orno.secret(name)` against the worker environment. Your
Python callbacks use the application's environment.

When Orno reports a structured run failure, the SDK raises an `OrnoError`
with `kind` and `details`. A run that exceeds its wall-clock budget has kind
`budget_exceeded` and a `budget_kind` of `wall_clock` in its details.
A failed `ctx.agent` or `ctx.cmd` call raises one too: its details hold the
call's `node_id` (`review#1`) and the node failure's fields, such as
`tool_name` and `reason_code` for kind `tool_denied`.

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

Orno supports Python 3.11 and later. Wheels contain an Orno executable for
Linux x64 and ARM64 (static, for glibc and musl distributions), macOS ARM64, or
Windows x64. On other platforms pip installs a wheel without an executable,
and the SDK uses an `orno` binary found on `PATH`, such as one installed with
`cargo install orno`. Set `ORNO_BINARY` to the absolute path of a matching
local build to override both.

For release and CLI details, see the [Orno repository](https://github.com/DoctorMozg/orno).

[middleware]: https://github.com/DoctorMozg/orno/blob/master/docs/reference/middleware.md
[sdk-example]: https://github.com/DoctorMozg/orno/blob/master/examples/sdk-pipelines.md
