# `pipeline-writer`: an agent drafts a pipeline, `orno validate` checks it

A planner agent gets a goal, the orno API and the user reference. It writes `generated/pipeline.js`. A command runs `orno validate` on the file. When validation fails, the error text goes back to the agent for a fix, for up to three rounds. The output is the path and the validation result.

The pipeline never runs what it writes. A person does that, after the review below.

## Surface exercised

- Commands feeding an agent: `orno types` prints the TypeScript API, and `cat` prints the reference. Both go to the agent as `input`.
- A write-only jail: `roots: ["generated"]` is the only place the agent's file tools reach. It cannot read your code or write outside that directory.
- A command's `ok: false` as data, not an exception. `run()` loops on it and feeds `stderr` back.
- A bounded repair loop. `max_agent_calls` and `max_cmd_calls` in the run budget match the three rounds, so a model that never converges stops.

`orno types` runs as a command rather than a bundled copy of `orno.d.ts`, so the agent always sees the API of the binary that validates its work. The reference is read with `cat` because `file()` cannot leave this directory.

## Inputs

| Name        | Purpose                                                                  |
| ----------- | ------------------------------------------------------------------------ |
| `GOAL`      | What the generated pipeline should do, in plain words                    |
| `REFERENCE` | Path to `docs/reference/pipeline-js.md`, relative to where you run orno |

`orno` must be on `PATH`, because two commands call it. Live runs need `OPENROUTER_API_KEY` in the environment. The agent is told not to declare `env` or `secrets`, since `orno validate` fails on a declared name that has no value. You wire inputs in yourself during review.

## Run it

From the root of the orno repository:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
orno run examples/pipeline-writer/pipeline.js \
  -e GOAL="Review the last commit and write a one-paragraph summary to SUMMARY.md" \
  -e REFERENCE=docs/reference/pipeline-js.md
```

The last `run_finished` event carries `{ path, valid, rounds, validation }`. When `valid` is `false`, `validation` holds the final errors and `generated/pipeline.js` is the last draft.

## Review before you run it

A generated pipeline is code that can run commands and write files. Go through these steps in order. No step is skipped by orno, and none is enforced by it:

```
orno validate  ->  orno plan  ->  read the whole script  ->  orno run
 (shape ok?)       (what is        (what does run() do?)     (you decided)
                    declared?)
```

1. `orno validate generated/pipeline.js` checks the spec's shape. The pipeline above already ran it.
2. `orno plan generated/pipeline.js` prints the spec `plan()` returns: agents, their tools and policies, commands, the `git` block and the budget. Check that nothing is broader than the goal needs.
3. Read the whole script. `orno plan` does not show what `run()` does. It does not show which commands run with which arguments, what goes into a prompt, or what is returned. Only the source does.
4. `orno run generated/pipeline.js`, with the `-e` and `--secrets-file` values you decide to give it.

Both `validate` and `plan` run `plan()` in the script sandbox. They never call `run()` and never touch the network.
