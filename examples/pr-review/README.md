# `pr-review`: multi-agent review with subagent delegation

A parent reviewer agent delegates to three read-only lens subagents (security, performance, docs), each running its own bounded loop, and synthesizes their findings into a single verdict object.

## Surface exercised

- Subagent delegation via `subagent.<agent-name>` in `allowed_tools`.
- Multi-agent compose-down rule: a child cannot relax `allow_mutations` / `allow_network` past its parent.
- `ctx.cmd.collect_diff` feeds the reviewer, and the diff goes in through `{ input }`, which fences it as untrusted data.
- Read-only lenses: each lens has only the builtin `Read`, confined to `roots`.
- The reviewer requests `HIGH` reasoning effort and each lens requests `MEDIUM` on the same Claude Sonnet 4.6 route. See [Reasoning effort](../../docs/reference/pipeline-js.md#effort).
- `export const env` for the `PR_NUMBER` and `BASE_REF` inputs.
- Prompts in `prompts/*.md`, read with `file()` and filled by a small `prompt(path, vars)` helper (`${name}` placeholders, a missing name throws).
- `output_schema` on the parent: the verdict comes back validated as `review.json`, so `run()` never parses model text.

## Inputs

- `PR_NUMBER`: the pull-request number to review (`export const env`).
- `BASE_REF`: the branch the PR targets, such as `origin/main` (`export const env`). The diff is `BASE_REF...HEAD`.
- Run from the root of the checkout under review: the lenses read files under `.`.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
export PR_NUMBER=482 BASE_REF=origin/main
cargo run -p orno -- run examples/pr-review/pipeline.js
```

## Output

The parent answers through `Respond`, and `run()` returns the validated verdict object, so it appears as `output` on `run_finished`. A review of a four-file diff spends about 100k tokens across the tree.

## Notes

- The parent has `max_subagent_depth: 1`, so each lens runs at depth 1 and cannot recurse further (each lens has its own `max_subagent_depth: 0`).
- Token and tool-call budgets cover the whole subagent tree, so the parent's `max_total_tokens` (160k) and `max_tool_calls` (130) hold the three lenses' caps plus its own turns.
- The parent has no `roots` and only `subagent.*` tools, so it can't read files itself. Because it has none, the compose-down check has no parent root to compare the lenses' `roots` against.
- The lenses use no MCP tools. MCP tools take their server's declared `effect`. A server left at the default needs both `allow_mutations` and `allow_network`, which the compose-down rule forbids under a read-only parent; a `read_only` server would not. For MCP, see `mcp-http-demo/` and `flaky-test-triage/`.
