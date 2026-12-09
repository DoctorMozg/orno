# `release-notes`: command, enricher, synthesizer

Writes release notes for the commits between two git tags in three steps: a command collects the commit range, a networked enricher fetches PR metadata, and a mutating synthesizer writes the file.

## Surface exercised

- `ctx.cmd` and `ctx.agent` in one `run()`: `collect_commits` and `tag_date` in parallel, then `issue_enricher`, then `notes_synthesizer`.
- A synthesizer jailed to `roots: ["."]` with `Read` and `Write` only.
- Per-agent policy separation: `issue_enricher` is networked and read-only, and `notes_synthesizer` is mutating and offline.
- A tight `allowed_domains: ["api.github.com"]` on the enricher.
- Passing one step's output to the next through `{ input }`, which fences it as untrusted data.
- Four prompts in `prompts/*.md` with `${name}` placeholders, read with `file()` in both `plan()` and `run()`.

## Inputs

All three are declared in `export const env`:

- `PREV_TAG`: start of the changelog range.
- `CURR_TAG`: end of the range.
- `GITHUB_REPO`: `owner/repo` slug for `api.github.com/repos/<repo>/pulls/<NNN>` lookups.

`validate` and `plan` run `plan()`, so they need a value for each, for example with `-e`. `OPENROUTER_API_KEY` comes from the process environment.

## Run live

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
export PREV_TAG=v0.4.0
export CURR_TAG=v0.5.0
export GITHUB_REPO=acme/widgets
cargo run -p orno -- run examples/release-notes/pipeline.js
```

## Output

The synthesizer writes `target/orno-release-notes/<CURR_TAG>.md`, so the repo's own `CHANGELOG.md` is never overwritten. Change `OUTPUT_DIR` at the top of `pipeline.js` for a different destination.

## Notes

- The commit log keeps merge commits, because their subjects (`Merge pull request #NNN`) carry the PR numbers. Squash merges carry them as `(#NNN)` in the title.
- The enricher has a generous `max_tool_calls: 150` budget because each PR in the range costs one `WebFetch`. Bring the cap down for small ranges.
- The synthesizer leaves `max_parse_retries` at its default of 0, so a malformed intermediate terminates the run loudly rather than producing half-written notes.
