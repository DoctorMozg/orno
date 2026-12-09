# `scoped-state`: `SetState` and `AgentResult.state`

An agent triages a bug report and publishes structured fields via `SetState`. `run()` reads them from the call's `state` and a command renders them into a triage summary file, without re-parsing the assistant's free-form reply.

## Surface exercised

- The `SetState` builtin tool, which records one key on the agent's own state.
- `policy.allow_context_writes: true`: the opt-in policy gate that lets the agent call `SetState` at all.
- `AgentResult.state`: the keys the agent wrote, read in `run()` next to `text`.

## Inputs

- `OPENROUTER_API_KEY`: provider credential, read from the process environment.
- No `env` is declared. The bug report is a constant in `pipeline.js`, passed with `{ input }` so it is fenced as data.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/scoped-state/pipeline.js
```

## Output

- `target/orno-scoped-state/triage-summary.md`: the rendered summary, with `severity`, `category`, `next_action` taken directly from the agent's published state plus the agent's one-sentence summary.

## Notes

- The agent has a one-tool surface: only `SetState`. It can publish state but cannot edit or write any file. The `write_summary` command is what persists the triage to disk.
- `run()` returns `triage.state`, so the same three fields are the run's `output`.
- Each field is the exact JSON value the agent handed to `SetState`, not a regex over its final message.
- This example exercises the happy path. Oversize-payload and malformed-key rejection, which `SetState` returns to the model as recoverable `invalid_input` errors, are covered by unit tests rather than here.
