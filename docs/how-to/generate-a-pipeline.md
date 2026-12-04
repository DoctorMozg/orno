# How to generate a pipeline

Say you want a model to write `pipeline.js` for you. Let it draft the file and fix what `orno validate` rejects. Then review the result yourself, in a fixed order, before anything runs. orno does not enforce that review. The order below is the only gate.

```
orno validate  ->  orno plan  ->  read the whole script  ->  orno run
 (shape ok?)       (what is        (what does run() do?)     (you decided)
                    declared?)
```

## Draft the file

The [`pipeline-writer`](../../examples/pipeline-writer/README.md) example does the drafting. From the root of the orno repository:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
orno run examples/pipeline-writer/pipeline.js \
  -e GOAL="Review the last commit and write a one-paragraph summary to SUMMARY.md" \
  -e REFERENCE=docs/reference/pipeline-js.md
```

It prints `{ path, valid, rounds, validation }` as the run's output. The draft is `generated/pipeline.js`. When `valid` is `false` after three rounds, `validation` holds the last errors and the file is the last attempt, so fix it by hand or run again with a clearer goal.

The example works because of three limits. Copy them if you build your own:

- The writer's file tools are jailed to `generated/`. It can't read your code or write anywhere else.
- It gets the TypeScript API from `orno types` and the user reference as input, so it sees the API of the binary that checks its work. Both are read at run time, not bundled.
- Errors from `orno validate` go back to it, for a fixed number of rounds. `max_agent_calls` and `max_cmd_calls` in the run budget match that number, so a model that never converges stops.

The writer is told not to declare `env` or `secrets`. `orno validate` needs a value for every declared name, and a person adds the wiring after reading the script.

## Review it

With `valid: true`, `orno validate generated/pipeline.js` has already passed. It checks that the spec has the right shape. It says nothing about whether the pipeline is a good idea.

### Read the spec with `orno plan`

```bash
orno plan generated/pipeline.js
```

This prints the spec `plan()` returned, with defaults filled in. It does not show what `run()` does, because `run()` is never called. Treat it as the declared surface, and check that nothing is wider than the goal needs:

- Each agent's `allowed_tools`, and `allow_mutations`, `allow_network`, `roots`, `unconfined_shell` and `sandbox` in its `policy`.
- Each command's `argv`. That is only the fixed start of the command line: `ctx.cmd.<name>(args)` appends whatever the script passes, so `argv: ["sh", "-c"]` lets `run()` run any shell line.
- `mcp_servers`, the `git` block (`merge_into` especially), and the run `budget`.

### Read the whole script

Open the file and read all of it. Only the source shows:

- Which commands run, with which arguments, and in what order.
- What goes into each prompt and each `input`, and which agent receives it.
- Loops and their exits. The budget caps calls, but a loop that spends all of it is still a bug.
- Where a result is acted on, and what `run()` returns.

A generated script is code that can run commands and write files. If you can't say what a line does, don't run it.

### Run it

Add the `export const env` and `export const secrets` names you decided on, then run it with their values:

```bash
orno run generated/pipeline.js --record run.ndjson \
  -e TICKET=482 --secrets-file .env.secrets > events.ndjson
```

Record the first run, so you can replay it offline and read what it did. See [Record and replay](../tutorials/record-replay.md) and [Debug a failed run](debug-failure.md).

## See also

- [`examples/pipeline-writer`](../../examples/pipeline-writer/README.md): the draft-and-validate pipeline and its prompts.
- [CLI › `orno validate`](../reference/cli.md#orno-validate) and [`orno plan`](../reference/cli.md#orno-plan).
- [Pipeline JS](../reference/pipeline-js.md): what the writer reads, and what you check the draft against.
- [Security](../security.md): sandboxing a pipeline you did not write.
