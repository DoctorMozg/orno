# Record and replay a run

This tutorial records a run into one file, replays it offline with no model, network or commands, and resumes a half-finished run from it. By the end you'll have a `rec.ndjson` you can replay on any machine without an API key. The same recording format works across the CLI, Python, and Node.js SDKs.

**Time:** 15 minutes. **Prerequisites:** [Your first pipeline](first-pipeline.md) and a source checkout of orno. Every step below runs offline with the dummy LLM transport, so you need no API key. Against a real model the commands are identical, minus the `ORNO_TEST_LLM_TRANSPORT` variable.

## Why record and replay

A live run depends on the model answering the same way, on commands behaving the same way, and on tokens being available. A model won't answer the same way twice.

A replayed run depends on none of that. The recording holds the answer to every call the script made, so replay reproduces the run's event stream and output exactly, apart from timestamps. Use it for:

- **Postmortems.** See what an agent saw and did without re-spending tokens.
- **Regression tests.** Re-run a known-good pipeline in CI and assert on its events.
- **Crash recovery.** Pick a killed run up where it stopped instead of paying for the finished calls again.

## Step 1: Write a pipeline with something worth recording

A pipeline with no calls gives you nothing to capture. This one has a command whose output changes on every run (a nanosecond timestamp) and an agent that sees it. Save it as `record-demo.js` in the root of your orno checkout:

```js
export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 120 },
    agents: {
      summarizer: {
        model: "openai/gpt-5",
        provider: "openrouter",
        system: "You write one-line summaries.",
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 1000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
        },
      },
    },
    commands: {
      stamp: { argv: ["date", "+%s%N"], timeout_secs: 5 },
    },
  };
}

export async function run(ctx) {
  const stamp = await ctx.cmd.stamp();
  const reply = await ctx.agent.summarizer(
    `Summarize in one line: orno records every call. Run stamp ${stamp.stdout.trim()}.`,
  );
  return { stamp: stamp.stdout.trim(), summary: reply.text };
}
```

```bash
orno validate record-demo.js
```

```text
ok: agents=1 mcp_servers=0 commands=1
```

## Step 2: Record a run

Add `--record <file>`. The shell variable below selects the dummy transport, which only a build with `--features test-transport` honors:

```bash
export ORNO_TEST_LLM_TRANSPORT=dummy
alias orno='cargo run -q -p orno --features test-transport --'

orno run record-demo.js --record rec.ndjson > live.ndjson
jq -c 'select(.event.type == "run_finished").event.output' live.ndjson
```

```json
{"stamp":"1796386949745642932","summary":"[dummy] model=openai/gpt-5 prompt=\"Summarize in one line: orno records ever\""}
```

Your `stamp` will differ. Look at what was written:

```bash
wc -l rec.ndjson
jq -c '[.type, .node_id]' rec.ndjson
```

```text
3 rec.ndjson
["header",null]
["call","stamp#1"]
["call","summarizer#1"]
```

The tape writer appends one NDJSON line per terminal call. Killed runs can leave a usable prefix. A successful `orno run --record` waits for the tape to be synced to disk. Its header holds the format version, the host that made the recording (`cli`), the plan's `workflow` if it declares one, the script's path (relative to the recording, so the two can move together), the BLAKE3 hash of the entry bytes the VM loaded, the run id, the clock the script saw, and the declared `env`. Each `call` line records the request hash, its outcome and usage, and the positions of its events in the published stream. In the usage, `total_tokens` is what the call charged to the token budget, with cache reads at the agent's cache price, and replay charges the same amount. Alongside it, a `raw_total_tokens` field appears only when the provider's raw total is larger than both that charge and the input plus output split.

`orno run` creates the file with mode `0600` and refuses to overwrite one:

```text
error: creating recording `rec.ndjson`: recording `rec.ndjson`: File exists (os error 17)
```

No secret value is in the file. Events are redacted as they're emitted, and results and `env` pass the redactor before they're written. See [Recording, replay and resume](../reference/pipeline-js.md#recording-replay-and-resume).

## Step 3: Replay offline

```bash
sleep 1
orno replay rec.ndjson > replay.ndjson
jq -c 'select(.event.type == "run_finished").event.output' replay.ndjson
```

```json
{"stamp":"1796386949745642932","summary":"[dummy] model=openai/gpt-5 prompt=\"Summarize in one line: orno records ever\""}
```

The `stamp` is the one from the recording, even though `date` would now print a later value. Replay did not run the command, call the model, or start any MCP server, and it needed no credentials. It ran `run()` again and answered each call from the file.

Replay also reuses the recorded run id and the recorded clock, so `Date`, `Math.random()` and the `fence` nonce come out the same as in the original run.

## Step 4: Verify the determinism

Compare the two event streams, ignoring timestamps:

```bash
diff <(jq -c 'del(.timestamp)' live.ndjson) <(jq -c 'del(.timestamp)' replay.ndjson) && echo identical
```

```text
identical
```

Timestamps are the only difference: replay stamps its own wall clock. The run id, `seq`, prompts, excerpts and output all match.

## Step 5: Edit the script, then replay

A recording is tied to the script that made it. Change the prompt in a copy and try to replay the original recording against it:

```bash
sed 's/one line/two lines/' record-demo.js > record-demo2.js
orno replay rec.ndjson --script record-demo2.js
```

```text
error: `record-demo2.js` changed since it was recorded (recorded fb623abe..., found 78d392ca...); replay the recording with the script it was made from, or use `orno run --resume`
```

Replay refuses before it runs anything. The hash check is the guard: a replay that quietly accepted a different script would answer new questions with old answers. `--script` is also how you point at the right file when it moved. The recording stores the path it was made from, which is rarely the same on another machine.

Replay fails differently when the recording lacks a call the script makes. Cut the last line off a copy:

```bash
head -2 rec.ndjson > rec-trunc.ndjson
orno replay rec-trunc.ndjson
```

```text
error: run failed: replay cannot answer call `summarizer#1`: the recording has no such call
```

The `run_finished` event on stdout says the same, with `"error":{"kind":"replay_miss","node_id":"summarizer#1",...}`, and the exit code is `1`. Replay never falls back to a live call. A silent fallback would turn an audit replay into a fresh run and erase the guarantee.

Cutting off the end leaves a contiguous prefix of the recorded stream positions, so replay can answer what is left. In a longer recording, removing a call from the middle leaves a gap in the positions instead. Strict replay refuses that file before it runs anything, with `cannot be replayed in its recorded order: position N is missing`. Killing a run while an earlier call is still in flight leaves the same kind of gap. Resume such a recording, or record the run again.

## Step 6: Resume a run

`rec-trunc.ndjson` looks exactly like the recording of a run that was killed after its first call. Resume it:

```bash
orno run record-demo.js --resume rec-trunc.ndjson --record rec-full.ndjson \
  | jq -c 'select(.event.type == "run_finished").event.output'
```

```json
{"stamp":"1796386949745642932","summary":"[dummy] model=openai/gpt-5 prompt=\"Summarize in one line: orno records ever\""}
```

`stamp#1` was answered from the file: the stamp is the old one. `summarizer#1` was not in the file, so it ran live. `rec-full.ndjson` holds the replayed call followed by the live one, so the combined run can be replayed or resumed again.

Resume also accepts a recording with a gap in its positions: it reuses the matching prefix and goes live from the first miss, the gap's call included. A resumed run publishes the lifecycle events of its own live MCP servers. The ones in the recording are not published.

When a resumed pipeline references MCP servers, Orno defers MCP startup until the first live agent call after a miss. An all-hit resume—or a resume whose only misses are non-agent calls when the run makes no subsequent live agent call—starts zero MCP processes and emits no MCP lifecycle events.

A missing call ID is a miss on resume, even if another call has the same request. Resume goes live from the first miss, and **every call after the first miss runs live as well**, even one that still matches. A later call may read what the live call changed, such as a test command that runs after a rewritten fix. The request hash changes when the prompt or a declaration the call depends on changes, including declarations used through subagents. Editing the script can therefore force a call to run live:

```bash
orno run record-demo2.js --resume rec.ndjson --record rec-edit.ndjson \
  | jq -c 'select(.event.type == "run_finished").event.output'
```

```json
{"stamp":"1796386949745642932","summary":"[dummy] model=openai/gpt-5 prompt=\"Summarize in two lines: orno records eve\""}
```

The old stamp, replayed, and a summary of the edited prompt, live. Under `Promise.all`, if a killed run finished calls 1 and 3 but not 2, resuming runs 2 and 3 again.

Replayed calls spend their recorded tokens and cost against the run's budget, so a resumed run is bounded the same way as a fresh one.

Strict replay handles run-level events more carefully. When it cannot prove where a recorded shutdown event belongs, for example after a torn last line, it still answers every complete call but withholds those events and logs a warning.

## Step 7: Use a recording in CI

Replay makes a cheap integration test for an agent pipeline:

```yaml
# .github/workflows/agent-test.yml (sketch)
- name: Replay the recorded run
  run: |
    orno replay tests/fixtures/run.ndjson --script pipeline.js > /tmp/replay-events.ndjson
    jq -e 'select(.event.type == "run_finished") | .event.ok' /tmp/replay-events.ndjson
```

Commit the recording next to the pipeline. A change to the script fails the hash check and tells you to re-record, and a change that doesn't touch the script leaves the test green.

## Record, replay, and resume from Python and Node.js

The Python and Node.js SDKs use the same recording format (`format_version: 2`) and cross-host matching rules as the CLI.

In Python, pass `record`, `replay`, or `resume` to `orno.run()`:

```python
# Record a live run
await orno.run(plan, pipeline, env={"STAGE": "prod"}, record="rec.ndjson")

# Replay offline (Ready.env binds the recorded env into PlanContext.env and RunContext.env)
await orno.run(plan, pipeline, replay="rec.ndjson")

# Resume from a prefix and write a combined tape that replays strictly offline
await orno.run(plan, pipeline, env={"STAGE": "prod"}, resume="rec.ndjson", record="combined.ndjson")
```

In Node.js, pass `record`, `replay`, or `resume` in `RunOptions`:

```ts
// Record a live run
await run(plan, pipeline, { env: { STAGE: "prod" }, record: "rec.ndjson" });

// Replay offline (Ready.env binds the recorded env into PlanContext.env and RunContext.env)
await run(plan, pipeline, { replay: "rec.ndjson" });

// Resume from a prefix and write a combined tape that replays strictly offline
await run(plan, pipeline, { env: { STAGE: "prod" }, resume: "rec.ndjson", record: "combined.ndjson" });
```

- **Cross-host playback:** Declare the same `workflow` string in `plan()` on both sides to replay or resume a recording made by any host (`cli`, `python`, or `node`) from any other host.
- **Replaying an SDK recording on the CLI:** SDK recordings name no script, so pass `--script <pipeline.js>` to `orno replay <tape> --script <pipeline.js>`.
- **Recorded environment binding:** On SDK strict replay, the worker sends the recorded `env` in its `ready` frame and the SDK binds it into `PlanContext.env` (before `plan(ctx)` runs) and `RunContext.env`.
- **Deferred MCP startup on resume:** Just like `orno run --resume`, SDK resume defers MCP server startup until the first live agent call after a miss.

## What a recording is tied to

- **The script.** A BLAKE3 hash of the file is in the header for CLI recordings. Replay fails if it differs. Resume doesn't check it, and instead compares each call. SDK recordings name no script.
- **The workflow and host.** A recording replays on the same host (`cli`, `python`, or `node`) when both plans declare the same `workflow` or neither declares one. Replaying or resuming across different hosts requires the same `workflow` on both sides.
- **The request.** The hash covers the call's payload and its `agents` or `commands` entry from `plan()`, with secrets as handles. An agent's `input` counts by value. The fence tag normally drops out of the hash. If privacy rules change the fenced prompt, the final redacted prompt also has to match. Change a prompt, a model, a system prompt, a tool list or a command's `argv`, and that call no longer matches. A call first takes the entry with its own node id. If that entry's hash differs, it takes the earliest unused entry with the same hash, because ids count calls in start order and a call started after an `await` inside `Promise.all` is numbered by which sibling finished first.
- **The orno version.** The header carries a `format_version`, currently `2`. Recordings from earlier builds are refused and must be recorded again.

Re-record after changing the script, the agent configuration or crossing a format boundary.

## What you've learned

- `orno run --record <file>` writes one line per finished call, with mode `0600`, and refuses to overwrite.
- `orno replay <file>` runs `run()` again against the recording, with no model, command or network.
- A script that changed since recording fails the hash check. A call the recording lacks fails with `replay_miss`. Neither falls back to a live call.
- `orno run --resume <file>` replays the matching prefix and goes live from the first miss, for that call and every call after it.
- Replay and live runs differ only in timestamps.

## Next steps

- [Multi-agent PR review](multi-agent-pr-review.md): delegation with `subagent.<name>`.
- [`examples/mcp-http-demo`](../../examples/mcp-http-demo/README.md): a live, record and replay walkthrough against an MCP server.
- [CLI reference](../reference/cli.md#orno-run): every flag of `orno run` and `orno replay`.
- [Strict agentic loops: bounded non-determinism](../explanation/strict-agentic-loops.md#5-bounded-non-determinism): why replay is load-bearing for the contract.
