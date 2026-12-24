# Full 3.0.0 Feature Tour (`examples/full-features/`)

Exercises the declarative and runtime features introduced through Orno 3.0.0 in one pipeline:

- **Portable format-2 recordings**: `workflow: "orno-3.0-feature-tour"` enables strict replay and live resume across CLI, Python, and Node.js.
- **JS helpers**: `schema as s`, `fence`, and `secret` from `"orno"`.
- **Budgets & retries**: `budget` (`max_agent_calls`, `max_cmd_calls`, `max_total_tokens`, `max_cost_usd`, `timeout_secs`) and `retry` (`max_attempts`, `base_delay_ms`, `max_delay_ms`).
- **MCP & command tools**: `mcp_defaults`, read-only Streamable HTTP MCP server (`effect: "read_only"`), and a sandboxed `cmd.git_log` tool with `allow_args: true`.
- **All 6 middleware controls**: `command_filter`, `compression`, `context_budget`, `pii`, `cache_telemetry`, and `prompt_cache`, plus per-agent overrides (`false` on `checker`).
- **Agent controls**: `policy.roots` (`ro` + `rw`), `policy.search`, `policy.bash_env`, `sandbox`, `effort`, `price` (including cache tiers), `SetState`, subagent delegation (`subagent.checker`), recovery controls (`on_tool_denied`, `on_unknown_tool`, `on_iteration_limit`, `max_output_corrections`, `max_output_tokens`, `max_parse_retries`), and multi-turn `history` / `transcript` continuation.

## Offline validation & inspection

No API key or network access is needed to validate or inspect the plan:

```bash
orno validate examples/full-features/pipeline.js
orno plan examples/full-features/pipeline.js
```

## Live run, record, replay, and resume

Create `.env.secrets` (`chmod 600`) with `ANTHROPIC_API_KEY=sk-ant-...`:

```bash
# Record a live run
orno run examples/full-features/pipeline.js \
  --secrets-file .env.secrets \
  --record target/feature-tour.ndjson

# Strict offline replay (zero LLM/MCP/command effects, no API key needed)
orno replay target/feature-tour.ndjson

# Resume (defers MCP startup until the first live agent call after a miss)
orno run examples/full-features/pipeline.js \
  --secrets-file .env.secrets \
  --resume target/feature-tour.ndjson \
  --record target/feature-tour-combined.ndjson
```
