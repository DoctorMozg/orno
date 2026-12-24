# Run an Orno pipeline from Python or Node.js

The [Python examples](../python/examples/) and
[TypeScript examples](../npm/orno/examples/) call Orno with a plan function and
a run callback:

- **`pipeline.py` / `pipeline.ts`**: starts with a temporary Git repository,
  writes two files in parallel worktrees, merges their branches after
  verification, redacts secrets and PII, and supports optional live `--agent`,
  `--mcp-url`, `--cancel`, and `--timeout` modes.
- **`full_features.py` / `full-features.ts`**: offline-runnable tour using
  `FakeLlm` covering `worker_info` / `workerInfo`, format-2 `record` / `replay`
  / `resume` with `workflow` identity, `callback_tools`, `LoopHooks` (including
  `HookAbort`), `on_delta` / `onDelta` streaming, multi-turn `history` /
  `transcript`, per-call cancellation, middleware, and typed pre-start refusals.

| Feature | Python | npm |
| --- | --- | --- |
| Inspect SDK and worker versions | `orno.__version__`, `await orno.worker_info()` | `version`, `await workerInfo()` |
| Run a plan and callback | `await orno.run(plan, callback)` | `await run(plan, callback)` |
| Record, replay, and resume | `record=`, `replay=`, `resume=` | `record`, `replay`, `resume` |
| Read pipeline inputs | `ctx.env["NAME"]` | `ctx.env.NAME` |
| Set the worker environment | `worker_env=` | `workerEnv` |
| Reference a worker secret in a plan | `orno.secret("NAME")` | `secret("NAME")` |
| Call named commands and agents | `ctx.cmd["write"](...)`, `ctx.agent["summarize"](...)` | `ctx.cmd.write(...)`, `ctx.agent.summarize(...)` |
| Expose host callbacks as tools | `callback_tools` + `tools=` | `callback_tools` + `tools` |
| Gate the agent loop with hooks | `hooks=` (`LoopHooks`, `HookAbort`) | `hooks` (`LoopHooks`, `HookAbort`) |
| Stream text deltas | `on_delta=` | `onDelta` |
| Continue a conversation across turns | `history=turn1.transcript` | `history: turn1.transcript` |
| Schedule parallel work | `asyncio.gather(...)` | `Promise.all(...)` |
| Create a worktree and merge it | `ctx.worktree.create(...)`, `ctx.merge(...)` | `ctx.worktree.create({...})`, `ctx.merge({...})` |
| Receive structured events | `on_event=`, `on_event_error=` | `onEvent`, `onEventError` |
| Cancel a run or a single call | Cancel the asyncio task | Abort the run or per-call `signal` |
| Offline testing without an API key | `orno.testing.FakeLlm` | `@doctormozg/orno/testing` `FakeLlm` |

## Run from this checkout

Run the following from the repository root using Python 3.11 or later,
Node.js 18.19 or later, and Git. Build the worker and point both SDKs at it.

```bash
cargo build --locked -p orno
export ORNO_BINARY="$PWD/target/debug/orno"
```

Run the Python examples from source (both work completely offline).

```bash
PYTHONPATH=python/src python python/examples/pipeline.py --events python-run.ndjson
PYTHONPATH=python/src python python/examples/full_features.py
```

Build the TypeScript examples and run their emitted JavaScript.

```bash
npm --prefix npm/orno ci --omit=optional
npm --prefix npm/orno run build:examples
node npm/orno/examples/dist/pipeline.js --events npm-run.ndjson
node npm/orno/examples/dist/full-features.js
```

Each command prints a JSON result with both file contents and the merge outcome.
The Python example prints the callback output directly. The npm example also
prints the SDK's run ID alongside `output`. The event file shows call phases,
labels, worktree and merge events, and the final result. Choose a fresh filename
for each run. The examples check that Orno redacts a synthetic secret. In a real
application, pass declared secrets and provider credentials by value in the
`secrets` map; Orno redacts them from events, recordings and logs. Use `env`
for pipeline inputs you want to expose through `ctx.env`.

## Run with installed packages

Use a package version that includes the SDK features shown here. Leave
`ORNO_BINARY` unset to use the bundled worker on Linux x64 or ARM64, macOS
ARM64, or Windows x64. Copy the Python example into a project with `orno`
installed and run it from that environment.

```bash
python -m pip install orno
python pipeline.py
```

Copy the TypeScript example into a Node.js ES module project and compile it in
strict mode. The generated `dist/pipeline.js` imports the same npm SDK and can
also run in a JavaScript project with `"type": "module"`.

```bash
npm install @doctormozg/orno
npm install --save-dev typescript @types/node
npx tsc --strict --module NodeNext --target ES2022 --outDir dist pipeline.ts
node dist/pipeline.js
```

## Configure middleware

Return the same `middleware` policy from a Python or Node.js plan callback.
Both examples configure `pii` to mask a synthetic email address in command
output. With `--agent`, both demonstrate context budgets and cache telemetry.
The Python example also enables compression. A pipeline policy sets defaults
for all agents. Each agent can replace individual controls in its own
`middleware` object or disable a control with `False` in Python or `false`
in JavaScript.

The worker applies its privacy rules to host-call replies and events. The
SDK's `result.output` keeps the value returned locally by your callback.
Read the worker's `run_finished` event for its protected version before
logging or sharing the result. Callback code runs in your application
process and is responsible for its own logs and side effects.
[Middleware reference](../docs/reference/middleware.md).

## Call a model and an MCP tool

Set `OPENROUTER_API_KEY` in your application environment. Each example passes
that credential to the worker through its `secrets` map in agent mode, not
through the worker environment.
The reviewer puts its answer through an output schema and returns usage
with the result. Use `--model` to select an available OpenRouter model.

```bash
PYTHONPATH=python/src python python/examples/pipeline.py --agent
node npm/orno/examples/dist/pipeline.js --agent
```

Add `--mcp-url` and `--mcp-tool` to give the reviewer access to one named tool
on an unauthenticated Streamable HTTP MCP server. Substitute your own server
URL and the exact tool name it advertises. The example enables the network
and mutation policies that Orno requires for MCP and allowlists that one tool.

```bash
PYTHONPATH=python/src python python/examples/pipeline.py --agent \
  --mcp-url http://127.0.0.1:8000/mcp --mcp-tool search_docs
node npm/orno/examples/dist/pipeline.js --agent \
  --mcp-url http://127.0.0.1:8000/mcp --mcp-tool search_docs
```

Use `--base-url http://127.0.0.1:9000/v1` to test the model path against a local
OpenAI-compatible mock. Set a synthetic `OPENROUTER_API_KEY` for that run.

## Observe failure and cancellation

Run either example with `--timeout` to exercise the run-level wall-clock budget.
It exits with status `1` and reports `OrnoError.kind` as `budget_exceeded` and
`details.budget_kind` as `wall_clock`. The `--cancel` mode exits with status `130`
after cancelling the run. In the main pipeline, the callback checks each
command's `ok` field and each branch's merge status before returning the result.

For more plan settings and tools, see the [pipeline reference](../docs/reference/pipeline-js.md)
and the [tool reference](../docs/reference/tools.md).
