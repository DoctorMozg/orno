# `self-review`: pipeline that reviews its own pull requests

A single-agent pipeline that reads a trusted rubric, runs `git diff` against
the PR's base commit, asks Claude Sonnet 4.5 (via OpenRouter) to produce a
markdown review, and posts the review as a PR comment via `gh`.

The diff body skips `Cargo.lock` and `*.ndjson` recordings and is cut
at `MAX_DIFF_BYTES` (60 000) so the prompt fits the agent's token
budget. A truncated diff ends with a `[diff truncated: ...]` line, and the
agent `Read`s the files it could not see and marks the review as partial.
When the PR has no changes against its base, the workflow skips the review.

The `dogfood-self-review` workflow used to run this pipeline and now runs
[`branch-review/`](../branch-review/), its multi-lens successor. This example
stays as the smallest working shape of a trusted-checkout review.

## Surface exercised

- **Read-only agent** with `allow_mutations: false`, `allow_network: false`,
  `roots: [PR_REPO]`, and `allowed_tools: ["Read"]`. Demonstrates
  the strictness dimensions on the lowest-privilege agent shape.
- **Trusted vs. untrusted input separation**: the pipeline and rubric come
  from a trusted-master checkout. The PR head being reviewed sits at
  `PR_REPO`, which is also the agent's `roots`. The prompts in `prompts/*.md`
  and the rubric in `guidelines.md` are read with `file()` from the directory
  of the trusted pipeline, and the rubric fills the system prompt's `${RUBRIC}`
  placeholder.
- **`stdin`** on a command call to persist agent output without shell
  expansion over LLM-generated content.
- **`export const env`** to pull workflow inputs into `plan()` and `run()`.
- **`export const secrets`** declaring `OPENROUTER_API_KEY` and `GH_TOKEN`. Values
  come from the process environment or `--secrets-file`. The LLM transport uses
  the OpenRouter key from there, and both are redacted from every event and log.
- **A secret scoped to one command**: the command executor clears the
  inherited env, so `GH_TOKEN` reaches only `post_comment`, through that
  command's `env` as `secret("GH_TOKEN")`. Declaring it in `secrets` also
  redacts it from every event and log.

## Inputs

Set on the calling workflow step (`env:`):

| Name           | Purpose                                                      |
| -------------- | ------------------------------------------------------------ |
| `PR_NUMBER`    | Pull-request number, used for comment posting                |
| `PR_REPO`      | Absolute path to the PR-head checkout (agent's `roots[0]`)   |
| `PR_BASE_SHA`  | The PR's base commit. The diff is `PR_BASE_SHA...HEAD`       |
| `GH_REPO`      | `owner/name` for `gh pr comment --repo`                      |

Secrets, read from the process env or from `--secrets-file`:

| Name                 | Purpose                                                        |
| -------------------- | -------------------------------------------------------------- |
| `OPENROUTER_API_KEY` | Auto-discovered by the LLM transport                           |
| `GH_TOKEN`           | Token for `gh`, passed only to `post_comment` via its `env` |

`plan()` reads `PR_REPO`, so `validate` and `plan` need `-e` bindings for the four
inputs.

## Run live

```bash
export PR_NUMBER=482
export PR_REPO=$(pwd)
export PR_BASE_SHA=$(git merge-base origin/master HEAD)
export GH_REPO=DoctorMozg/orno
export GH_TOKEN="$(gh auth token)"

echo "OPENROUTER_API_KEY=$OPENROUTER_API_KEY" > .env.secrets
chmod 600 .env.secrets

cargo run -p orno -- run examples/self-review/pipeline.js \
  --secrets-file .env.secrets

rm .env.secrets
```

For local runs you can point the pipeline and `PR_REPO` at the same
checkout. Nothing enforces that they differ. The CI workflow keeps them
separate because that's where the trust boundary actually lives.

To skip the comment posting locally (e.g. when `gh` is not authenticated),
remove the `post_comment` call from `run()` or run on a branch where you
genuinely want the comment.

## Trust model

Run it the way the dogfood workflow runs `branch-review`: on
`pull_request` events, with the pipeline file and rubric taken from a
trusted-master clone, never from the PR head, and the orno
binary installed from a pinned action release, never built from the PR
commit. Tools for the reviewer agent are limited to `Read`, with mutations
and network denied.

A malicious PR therefore cannot:

- patch the rubric or pipeline (loaded from trusted master),
- patch the orno runtime (installed from a pinned tag),
- write to the filesystem or call the network (policy denies both),
- exfiltrate secrets through the agent (the trusted pipeline never puts a
  secret into a prompt, the OpenRouter key is consumed at the transport
  boundary, and `GH_TOKEN` only reaches the `post_comment` command's env),
- break out of the read-jail (`roots` is the PR-head checkout).

Forks are excluded by the workflow's `if:` guard. Secrets are not exposed
to fork PRs anyway, but the explicit guard makes the boundary visible.

## See also

- [`docs/how-to/pass-secrets.md`](../../docs/how-to/pass-secrets.md): the
  secret lifecycle this example builds on.
- [`examples/pr-review/`](../pr-review/): the larger multi-agent variant
  with security/performance/docs lens subagents.
- [`examples/branch-review/`](../branch-review/): six lenses, a blind wave on
  three model families and design questions; the pipeline the dogfood workflow
  runs.
