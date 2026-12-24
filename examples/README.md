# Example pipelines

The [Python and npm SDK examples](sdk-pipelines.md) run pipelines from
application callbacks. The CLI examples below use one `pipeline.js` per
subdirectory.

| Example                                              | Surface exercised                                                                                                            | LLM-key required to run live |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- | ---------------------------- |
| [`hello/`](hello/)                                   | Smallest working pipeline. One command call, one agent call, no tools. Suitable for dummy-transport smoke tests.            | yes (or dummy transport)     |
| [`full-features/`](full-features/)                   | Full 3.0.0 surface tour: portable `workflow`, `schema as s`, `retry`, `mcp_defaults`, read-only HTTP MCP, all 6 middleware controls, `cmd.<name>`, `roots`/`search`/`bash_env`/sandbox, recovery policies, `price`, `effort`, `SetState`, subagent delegation, and multi-turn `history`/`transcript`. | yes (validates offline) |
| [`multi-turn/`](multi-turn/)                         | Two calls as one conversation: the second passes the first call's `transcript` as `history`. A scripted-model test records and replays it. | yes (or dummy transport)     |
| [`pr-review/`](pr-review/)                           | Multi-agent: parent reviewer delegates to three read-only lens subagents and synthesizes a single verdict.                   | yes                          |
| [`staged-review/`](staged-review/)                   | Two workers review files and verify findings independently, with phase labels and offline replay. | yes |
| [`flaky-test-triage/`](flaky-test-triage/)           | Single agent with a broad tool surface (Bash, Read, Edit, Write, WebFetch, MCP filesystem + GitHub) and full effect grants.   | yes                          |
| [`release-notes/`](release-notes/)                   | Command collector, then a networked enricher (WebFetch, allow-listed domains), then a mutating synthesizer, chained in `run()`.           | yes                          |
| [`commit-digest/`](commit-digest/)                   | Exercises the `Bash`, `Read`, `WebFetch`, `Edit` and `Write` builtins, plus a `subagent.contributor_vibes` delegation. Commands gather evidence in parallel with `Promise.all`. | yes                          |
| [`scoped-state/`](scoped-state/)                     | Demonstrates `SetState` + `policy.allow_context_writes` + reading the agent's `state` from the call result.                  | yes                          |
| [`branch-review/`](branch-review/)                   | The review-branch skill as a pipeline: six lenses, a blind wave on three model families with no tools, and a design-question round, consolidated by plain JS into one report. Every middleware control on. Backs `dogfood-self-review`. | yes                          |
| [`command-tools/`](command-tools/)                   | A declared command offered to an agent as the tool `cmd.git_log`: sandboxed, `effect: "read_only"`, `allow_args` on, so the agent needs no mutation or network grant. | yes                          |
| [`self-review/`](self-review/)                       | Single-agent review: command steps around a reviewer agent jailed with `policy.roots`. A command's `env` carries `secret("GH_TOKEN")`. | yes                          |
| [`parallel-worktrees/`](parallel-worktrees/)         | `git` block, `ctx.worktree.create`, `{ workspace }` on agent calls and `ctx.merge`: three coders in parallel worktrees merged into one branch, with a verify command. A scripted-model integration test runs it in CI. | yes (or the scripted transport in `tests/worktree.rs`) |
| [`pipeline-writer/`](pipeline-writer/)               | An agent writes a pipeline into a jailed `generated/` directory, `orno validate` runs as a command, and its errors feed a bounded repair loop. README covers the review flow before `orno run`. | yes                          |
| [`mcp-http-demo/`](mcp-http-demo/)                   | Streamable-HTTP MCP transport via the public, no-auth GitMCP server. Record/replay walkthrough script included.               | yes (live and record phases, while replay needs none) |

## Running an example

Most examples need `OPENROUTER_API_KEY` set in the environment. Only `mcp-http-demo/`, `self-review/` and `branch-review/` declare it in `export const secrets`, so only those can also take it from `--secrets-file`. For the rest it must be in the process environment, because every key in a secrets file must be declared.


```
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/hello/pipeline.js
```

To smoke-test without a key, build with the `test-transport` feature and use the dummy transport. Release binaries ignore `ORNO_TEST_LLM_TRANSPORT`:

```
ORNO_TEST_LLM_TRANSPORT=dummy cargo run -p orno --features test-transport -- run examples/hello/pipeline.js
```

Several examples read environment inputs declared in `export const env`. `pr-review/` wants `PR_NUMBER` and `BASE_REF`, `flaky-test-triage/` wants `TEST_PATH`, `CI_LOG_URL`, and `GITHUB_REPO`, `pipeline-writer/` wants `GOAL` and `REFERENCE`, and so on. Each example's own README lists its inputs. Set them in the environment, in an `--env-file`, or with `-e KEY=VAL`.

To check an example without a key or a run, use `validate` or `plan`. Both run `plan()`, so every name in `export const env` needs a value there too. Secrets don't:

```
cargo run -p orno -- validate examples/pr-review/pipeline.js -e PR_NUMBER=482 -e BASE_REF=origin/main
cargo run -p orno -- plan examples/hello/pipeline.js
```

## Layout convention

```
examples/
  hello/
    pipeline.js
    README.md
  pr-review/
    pipeline.js
    prompts/          # reviewer.md, task.md, ... with ${name} placeholders
    README.md
  mcp-http-demo/
    pipeline.js
    README.md
    record-replay.sh
```

To add an example, create a folder here and name the pipeline `pipeline.js`. Prompts longer than a line or two go in `prompts/*.md`, read with `file()` and filled in JS. See [Prompts in files](../docs/reference/pipeline-js.md#prompts-in-files). Write a short README covering the surface exercised and the inputs needed, then add a row to the table above.
