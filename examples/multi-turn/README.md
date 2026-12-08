# `multi-turn`: continue a conversation

Two calls of the same agent. The second passes the first call's `transcript` as its `history`, so the model sees the earlier question and answer before the new prompt.

## Surface exercised

- `ctx.agent.<name>(prompt, { history })` with the `transcript` of an earlier result. See [Multi-turn calls](../../docs/reference/pipeline-js.md#multi-turn-calls).
- `history` is part of the second call's request hash, so changing it makes that call miss a recording.
- Strict policy with every effect denied, no tools.

## Inputs

None. The pipeline declares no `env` and no `secrets`. Live runs need `OPENROUTER_API_KEY` in the environment.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/multi-turn/pipeline.js
```

The last `run_finished` event carries `output`: `{ first, answer }`, the text of each call. The calls show up as nodes `chat#1` and `chat#2`.

## Run without a key

The test transports need a build with `--features test-transport`. Release binaries ignore `ORNO_TEST_LLM_TRANSPORT`. The dummy transport answers every call with a canned response:

```bash
ORNO_TEST_LLM_TRANSPORT=dummy \
  cargo run -p orno --features test-transport -- run examples/multi-turn/pipeline.js
```

The scripted transport plays back the replies in a JSON file, one per model turn:

```bash
echo '[{"content":"first reply","finish_reason":"stop"},{"content":"second reply","finish_reason":"stop"}]' > replies.json
ORNO_TEST_LLM_TRANSPORT=scripted ORNO_TEST_SCRIPTED_TAPE=replies.json \
  cargo run -p orno --features test-transport -- run examples/multi-turn/pipeline.js --record run.ndjson
cargo run -p orno -- replay run.ndjson
```

Replay answers both calls from the recording, the second one with its history, without a model.
