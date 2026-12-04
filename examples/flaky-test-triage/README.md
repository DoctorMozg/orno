# `flaky-test-triage`: broad tool surface with full effect grants

A single agent equipped with the full builtin set plus two MCP servers. Demonstrates `allow_mutations: true` + `allow_network: true` + an explicit `allowed_domains` allowlist on a single agent.

## Surface exercised

- Every effect class in one agent: `Read`, `Edit`, `Write`, `Bash`, `WebFetch`, plus `mcp.filesystem.*` and selected `mcp.github.*` tools.
- Domain allowlist on `WebFetch` and on URLs in MCP tool arguments. The MCP servers themselves run outside `roots` and `allowed_domains`. `orno validate` prints a warning saying so.
- Stdio MCP server whose `env` takes a secret handle (`GITHUB_TOKEN: secret("GITHUB_TOKEN")`).
- `export const env` for visible inputs and `export const secrets` for credential routing.
- A command fetching the failing CI log, then an agent call consuming it.
- System and task prompts in `prompts/*.md`, filled with `MAX_RERUNS`, the report path and the env inputs by a small `prompt(path, vars)` helper.

## Inputs

- `TEST_PATH`: path to the failing test (`export const env`).
- `CI_LOG_URL`: URL of the failing CI log (`export const env`). Fetched with `curl` by the `fetch_ci_log` command.
- `GITHUB_REPO`: `owner/repo` slug put in the agent's prompt (`export const env`).
- `GITHUB_TOKEN`: repo-scoped token, declared in `export const secrets`. Routed into the GitHub MCP server's env with `secret()`, and redacted from every event and recording.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
export TEST_PATH=tests/integration/test_payments.py::test_refund_idempotent
export CI_LOG_URL=https://ci.example.com/builds/12345/log
export GITHUB_REPO=acme/widgets
echo 'GITHUB_TOKEN=ghp_...' > .env.secrets
cargo run -p orno -- run examples/flaky-test-triage/pipeline.js \
  --secrets-file .env.secrets
```

## Check without running

`validate` and `plan` run `plan()`, so every name in `export const env` needs a value:

```bash
cargo run -p orno -- validate examples/flaky-test-triage/pipeline.js \
  -e TEST_PATH=tests/a.py -e CI_LOG_URL=https://ci.example.com/log -e GITHUB_REPO=acme/widgets
```

It prints `ok` plus the MCP warning, without a key or a `GITHUB_TOKEN` value.

## Notes

- The prompt asks the agent to keep mutations small (a report under `reports/`, a log line in the test), but the policy doesn't enforce that. `Bash` is on the surface with `unconfined_shell: true`, so the shell can reach any path and host the process can. Run this in a container, or add a `sandbox` to the policy and drop `unconfined_shell` (see [Security](../../docs/security.md#bubblewrap-sandbox)).
- Run from the root of the checkout that holds the test. The filesystem MCP server and `roots` both use `.`, and the prompt tells the agent not to clone the repository.
- Every turn re-sends the conversation, so a triage spends a few hundred thousand tokens. `max_total_tokens` is 600k, and `max_message_history_bytes` drops the oldest turns past 100 KB. The prompt asks for the report by turn 20, with low confidence if the test never fails locally.
- `@modelcontextprotocol/server-github` is archived upstream. It still runs, but GitHub's own [github-mcp-server](https://github.com/github/github-mcp-server) is the maintained replacement.
