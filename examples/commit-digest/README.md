# `commit-digest`: every builtin tool, end to end

A weekly commit digest pipeline that exercises every builtin tool handler at least once. Useful as an integration smoke test of the tool surface.

## Surface exercised

- Builtins: `Bash`, `Read`, `WebFetch`, `Edit`, `Write`, each invoked at least once in a fixed-order recipe.
- Subagent delegation: parent calls `subagent.contributor_vibes` (depth 1, then no recursion).
- Three commands gather evidence in parallel (`Promise.all`): `recent_commits`, `working_tree` and `current_date`, next to `seed_tracker`. The status writer then runs, then the `next_steps` agent, and the `write_next_steps` command persists its output through `stdin`.
- `roots: ["."]` for the file tools, with `unconfined_shell: true` acknowledging that `Bash` escapes both `roots` and `allowed_domains`.
- Prompts in `prompts/*.md`, read with `file()` and filled by a small `prompt(path, vars)` helper.
- A `seed_tracker` command that prepares the tracker file with a sentinel line so the agent's `Edit` has a unique `old_string` to match.

## Inputs

- `OPENROUTER_API_KEY`: provider credential, read from the process environment. The pipeline declares no `secrets`, so a `--secrets-file` can't carry it.
- No `env` is declared.
- A git repo at the working directory with at least one commit (so `git log` and `git shortlog` return content).
- Network access to `api.github.com`, `github.com`, and `raw.githubusercontent.com` for `WebFetch`.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
cargo run -p orno -- run examples/commit-digest/pipeline.js
```

## Output

- `target/orno-digest/digest.md`: the digest paragraph + top contributors + vibe line.
- `target/orno-digest/tracker.md`: single-line tracker stamped with today's UTC date.
- `target/orno-digest/next-steps.md`: three numbered next steps from the `next_steps` agent. `run()` also returns them as its `output`.

## Notes

- The parent's `max_subagent_depth: 1` is deliberate. The child agent (`contributor_vibes`) sets `max_subagent_depth: 0` for itself, so a child-of-child call would trip the depth gate and feed back a denial, and the parent handles that by inlining the vibe line itself.
- If the recent commit log lacks a GitHub PR URL, the agent falls back to `https://api.github.com/zen` so `WebFetch` is still exercised.
