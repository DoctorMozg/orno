# How to generate a pipeline

Draft a pipeline that summarizes the latest commit in a Git checkout. Review the generated code, record a run, then replay it offline.

## Draft the file

From a Git checkout with at least one commit, set [`OPENROUTER_API_KEY`](../reference/env-vars.md#provider-credentials) and set `ORNO_DRAFT_MODEL` to an OpenRouter model ID available to you. Run [`orno draft`](../reference/cli.md#orno-draft) with a new output path.

```bash
orno draft 'Summarize the last commit. Declare a command named commit_summary
that runs git show --stat --oneline HEAD. Call it once with phase Collect and
label Last commit, and stop if it fails. Pass stdout as input to one tool-free
agent call with phase Summarize and label Last commit. Return the summary as
JSON without writing any files.' \
  --provider openrouter --model "$ORNO_DRAFT_MODEL" --output pipeline.js
```

The command reports a masked plan preview and how many drafting attempts it took. Review the generated file before running it.

## Review it

A successful `orno draft` has already validated the spec. Review the declared capabilities and what the script does with them.

### Read the spec with `orno plan`

```bash
orno plan pipeline.js
```

For this task, look for the Git command, a summarizer with no tools, and a budget that caps the run at one command and one agent call. `orno plan` prints the spec with defaults filled in. It does not show what `run()` does, because `run()` is never called. Treat it as the declared surface, and check that nothing is wider than the goal needs:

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

Check that `run()` stops if the Git command fails and passes its output to the summarizer as `input`. If the draft omitted the progress metadata, add it to the existing calls. The Git call, for example, should look like this.

```js
const commit = await ctx.cmd.commit_summary([], {
  phase: "Collect",
  label: "Last commit",
});
```

## Record and replay the run

```bash
orno run pipeline.js --progress --record run.ndjson > events.ndjson
```

`--progress` writes human-readable lines to stderr. For the Git call, `Collect` is the phase and `Last commit` is the label.

```text
progress [Collect] started Last commit
progress [Collect] finished Last commit
```

Stdout stays NDJSON in `events.ndjson`. Look for the summary in the `run_finished` event's `output` field. Keep `pipeline.js` and `run.ndjson` so you can replay the same run.

```bash
orno replay run.ndjson --progress > replay-events.ndjson
```

Replay uses the recorded command and model responses, so it needs neither Git access nor a provider credential. Compare the summaries in the two `run_finished` events. See [Record and replay](../tutorials/record-replay.md) and [Debug a failed run](debug-failure.md).

## Build a drafting pipeline

For an example of implementing a draft-and-repair loop as a pipeline, run [`pipeline-writer`](../../examples/pipeline-writer/README.md) from the repository root:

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

## See also

- [`examples/pipeline-writer`](../../examples/pipeline-writer/README.md): the draft-and-validate pipeline and its prompts.
- [CLI › `orno validate`](../reference/cli.md#orno-validate) and [`orno plan`](../reference/cli.md#orno-plan).
- [Pipeline JS](../reference/pipeline-js.md): what the writer reads, and what you check the draft against.
- [Security](../security.md): sandboxing a pipeline you did not write.
