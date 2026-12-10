# Run an Orno pipeline from Python or Node.js

The [Python example](../python/examples/pipeline.py) and
[TypeScript example](../npm/orno/examples/pipeline.ts) call Orno with a plan
function and a run callback. Each starts with a temporary Git repository,
writes two files in parallel worktrees, and merges their branches after
verification. The default run works offline with Git and a matching Orno worker.

| Feature | Python | npm |
| --- | --- | --- |
| Run a plan and callback | `await orno.run(plan, callback)` | `await run(plan, callback)` |
| Read pipeline inputs | `ctx.env["NAME"]` | `ctx.env.NAME` |
| Set the worker environment | `worker_env=` | `workerEnv` |
| Reference a worker secret in a plan | `orno.secret("NAME")` | `secret("NAME")` |
| Call named commands and agents | `ctx.cmd["write"](...)`, `ctx.agent["summarize"](...)` | `ctx.cmd.write(...)`, `ctx.agent.summarize(...)` |
| Schedule parallel work | `asyncio.gather(...)` | `Promise.all(...)` |
| Create a worktree and merge it | `ctx.worktree.create(...)`, `ctx.merge(...)` | `ctx.worktree.create({...})`, `ctx.merge({...})` |
| Receive structured events | `on_event=` | `onEvent` |
| Cancel an active run | Cancel the asyncio task | Abort the signal passed to `run` |

## Run from this checkout

Run the following from the repository root using Python 3.11 or later,
Node.js 18.19 or later, and Git. Build the worker and point both SDKs at it.

```bash
cargo build --locked -p orno
export ORNO_BINARY="$PWD/target/debug/orno"
```

Run the Python example from source.

```bash
PYTHONPATH=python/src python python/examples/pipeline.py --events python-run.ndjson
```

Build the TypeScript example and run its emitted JavaScript.

```bash
npm --prefix npm/orno ci --omit=optional
npm --prefix npm/orno run build:examples
node npm/orno/examples/dist/pipeline.js --events npm-run.ndjson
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
