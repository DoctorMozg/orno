# `mcp-http-demo`: streamable-HTTP MCP, plus a record/replay walkthrough

One agent that talks to a public, no-auth MCP HTTP server (GitMCP) and produces a one-paragraph summary of a public documentation surface. The folder also ships a three-phase shell script that exercises **live**, **record**, and **replay** in order.

## Surface exercised

- `mcp_servers.*.transport: "http"` with `auth: { kind: "none" }`: the streamable-HTTP transport path.
- Wildcard-form `allowed_tools: ["mcp.gitmcp.*"]` expanded against the server's advertised tool list at run start.
- Record-and-replay loop: live, then a `--record` recording, then offline `orno replay`.
- `--secrets-file` integration with the per-run redactor (the OpenRouter key is stripped from the recording).
- `orno validate` prints a warning for this pipeline: the MCP server runs outside orno's `allowed_domains` check, which only sees URLs in tool arguments.

## Inputs

- `OPENROUTER_API_KEY`: provider credential, declared in `export const secrets`, so it can come from the process environment or from `--secrets-file`. The script expects it in `.env.secrets` (`chmod 600`). Required for phases 1 and 2 (live, record). Not required for phase 3 (replay).
- No `env` is declared.

## Run live

```bash
echo 'OPENROUTER_API_KEY=sk-or-v1-...' > .env.secrets
cargo run -p orno -- run examples/mcp-http-demo/pipeline.js \
  --secrets-file .env.secrets
```

## Record + replay

The shipped script chains all three phases:

```bash
bash examples/mcp-http-demo/record-replay.sh
```

It runs:

1. Live (real OpenRouter LLM call + real GitMCP HTTP traffic).
2. Record (same execution, plus a recording at `target/mcp-http-demo/recording.ndjson`). The script deletes an earlier one first, since `--record` refuses to overwrite.
3. Replay (serves every call from the recording: no LLM cost, no network).

After the walkthrough, replay the recording by itself any time:

```bash
cargo run -p orno -- replay target/mcp-http-demo/recording.ndjson
```

## Files in this folder

- `pipeline.js`: the agent and MCP server config.
- `record-replay.sh`: three-phase walkthrough.
- `README.md`: this file.

## Notes

- The agent's `allow_mutations: true` is required because `mcp_servers.gitmcp` declares no `effect`, so its tools keep the default, mutations plus network (orno cannot introspect a remote server's per-tool semantics). GitMCP is read-only by construction, so this grant is safe for this demo; declaring `effect: "network"` on the server would let the agent drop `allow_mutations`.
- To swap servers, change `url` in `mcp_servers.gitmcp` to a different `https://gitmcp.io/<owner>/<repo>` and update `allowed_tools` if the new repo's tool surface is materially different. Authenticated servers can replace `auth` with `{ kind: "bearer", token: secret("NAME") }` and list `NAME` in `export const secrets`.
