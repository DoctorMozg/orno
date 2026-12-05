# `hello`: minimum viable pipeline

The smallest pipeline that exercises a real agent loop. One command call, one agent with `max_iterations: 1`, no tools, no MCP, no network.

## Surface exercised

- `plan()` returning the spec: a run budget, one agent, one command.
- `run(ctx)` calling `ctx.cmd.today()` and `ctx.agent.greeter(...)`, then returning a value.
- Strict policy with every effect denied.
- The greeter requests `effort: "NONE"`. GPT-5 requires reasoning, so Orno uses the lowest level the route offers. See [Reasoning effort](../../docs/reference/pipeline-js.md#effort).
- Provider key discovery: the pipeline declares no `secrets`, so `OPENROUTER_API_KEY` is read from the process environment. A `--secrets-file` can't carry it, because every key in that file must be declared in `export const secrets`.

## Inputs

None. The pipeline declares no `env` and no `secrets`. Live runs need `OPENROUTER_API_KEY` in the environment.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/hello/pipeline.js
```

Stdout is the NDJSON event stream. The last `run_finished` event carries what `run()` returned in `output`: `{ greeting, tokens }`. The two calls show up as nodes `today#1` and `greeter#1`.

## Run without a key

The dummy transport returns a deterministic canned response. It needs a build with `--features test-transport`. Release binaries ignore `ORNO_TEST_LLM_TRANSPORT`:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy \
  cargo run -p orno --features test-transport -- run examples/hello/pipeline.js
```

## Inspect without spending tokens

```bash
cargo run -p orno -- plan examples/hello/pipeline.js
cargo run -p orno -- validate examples/hello/pipeline.js
```

## Record and replay

```bash
cargo run -p orno -- run examples/hello/pipeline.js --record run.ndjson
cargo run -p orno -- replay run.ndjson
```

Replay answers both calls from the file: no key, no network, and `date` isn't run again. `--record` refuses to overwrite an existing file.

See [Pipeline JS](../../docs/reference/pipeline-js.md) for the full API.
