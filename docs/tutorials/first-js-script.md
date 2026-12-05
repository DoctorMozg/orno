# Write a JavaScript pipeline

Build a pipeline that passes a declared input to a local command, returns a JSON value, and replays the run from a recording. You need [orno](../install.md), a shell, `printf` on `PATH`, and `jq` to read the output. This pipeline needs no API key.

## Write the script

Save this as `pipeline.js` in a new directory and run the examples from that directory.

```js
export const env = ["TARGET"];

/** @returns {PlanSpec} */
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 10 },
    commands: {
      greet: { argv: ["printf", "Hello, %s!\n"], timeout_secs: 2 },
    },
  };
}

/** @param {RunContext} ctx */
export async function run(ctx) {
  const result = await ctx.cmd.greet([ctx.env.TARGET], {
    phase: "Greet",
    label: "Print greeting",
  });
  if (!result.ok) {
    const reason = result.timed_out ? "timed out" : `exit=${result.exit_code}, signal=${result.signal}`;
    throw new Error(`greet failed (${reason}): ${result.stderr.trim()}`);
  }
  return { greeting: result.stdout.trimEnd() };
}
```

`plan()` declares the command and budget. The schema requires a positive `max_agent_calls` even for a command-only pipeline. `run()` appends `TARGET` as a single argument to the declared `argv`. Orno starts `printf` directly, so spaces and shell characters in `TARGET` stay inside that argument.

The command promise resolves with a `CmdResult` when the process exits with a non-zero status or times out. The `ok` check turns either outcome into a pipeline failure. A host failure such as a missing executable rejects the promise directly. [Command calls and errors](../reference/pipeline-js.md#command-calls)

## Validate, preview and run

```bash
orno validate pipeline.js -e 'TARGET=demo project'
orno plan pipeline.js -e 'TARGET=demo project' | jq '{budget, commands}'
orno run pipeline.js -e 'TARGET=demo project' --progress --record greeting.ndjson \
  | jq -c 'select(.event.type == "run_finished") | .event.output'
```

`validate` and `plan` load the module and evaluate `plan()`. `run` also executes the script's `run()` function. Supply `TARGET` on all three commands because declared inputs must resolve before `plan()` starts. You can also supply it from the process environment or an env file. [Environment inputs](../reference/pipeline-js.md#env)

The last command prints `{"greeting":"Hello, demo project!"}`. Progress and `console.*` go to stderr, so `jq` receives only the NDJSON event stream. If you're using a shell pipeline in CI, enable `pipefail` so an `orno` failure propagates through `jq`. [CLI streams](../reference/cli.md#streams)

## Replay the run

```bash
orno replay greeting.ndjson \
  | jq -c 'select(.event.type == "run_finished") | .event.output'
```

Replay reads `TARGET` and the command result from the recording, so `printf` is never started. Keep the original `pipeline.js` beside `greeting.ndjson` for this example. Pick a fresh recording filename for another live run because `--record` refuses to overwrite an existing file. [Recording, replay and resume](../reference/pipeline-js.md#recording-replay-and-resume)

## Grow the script

- Use `await` when a call needs the previous result. Use `Promise.all` for independent calls and `--max-parallel` to cap the host calls in flight. Size the call budget for the total number of calls. [Concurrency and call IDs](../reference/pipeline-js.md#concurrency-and-call-ids)
- Move reusable JS into relative `.js` or `.mjs` modules under the pipeline directory. Use `file()` or `file.json()` from `orno` for adjacent prompts and configuration. Both file helpers resolve paths from the entry script's directory, including when called from an imported helper. Commands start from the working directory unless explicitly bound to a worktree. [File format](../reference/pipeline-js.md#file-format) · [The `orno` module](../reference/pipeline-js.md#orno-module)
- Generate `orno.d.ts` to enable editor checks on the JSDoc annotations above. Orno executes the `.js` file directly. [Editor support](../reference/pipeline-js.md#editor-support)
- To add a model call, declare an agent and its policy in `plan()`, then `await ctx.agent.<name>(prompt, { input })` in `run()`. [Your first agent pipeline](first-pipeline.md)
