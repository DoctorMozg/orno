# `branch-review`: the review-branch skill as one orno pipeline

Reviews every change between a base commit and `HEAD` with three independent groups of reviewers, then decides the verdict in plain JavaScript instead of in a model's head. It reimplements the Claude Code `review-branch` skill (agent `branch-reviewer`): six context-aware lenses, a blind adversarial wave, and a design-question round. The `dogfood-self-review` workflow runs it on every internal pull request.

```text
Collect (5 commands: diff, file list, branch meta, description,
   |         full HEAD text of the changed files)
   |
   +--> Wave A: 6 lenses, DeepSeek v4.1 flash
   |      bugs, security, architecture, performance,
   |      maintainability, over-engineering
   |      changed files in the task, Read/Grep/Glob jailed to PR_REPO
   |
   +--> Wave B: 3 blind roles x 3 model families = 9 calls
   |      roles:    production, security, ops
   |      families: GLM 5.4, Gemini 3.8 flash, DeepSeek v4.1 flash
   |      no tools, diff only
   |
   +--> Design questions
          questioner (GLM, asks blind)
            -> anchor git-history command
            -> answerer (DeepSeek, never sees the rubric)
            -> grader (GLM, fresh context)
   |
   v
JS consolidation (dedup, two-signal gate, blind cross-reference)
   -> report written to $PR_REPO/.orno-branch-review.md
   -> VERDICT: PASS | FAIL | INCOMPLETE
```

The diagram shows OpenRouter mode. Wave A, Wave B and the questioner start together, with up to 16 calls in flight. Anthropic-only mode starts 10.

## Run it locally

```bash
export OPENROUTER_API_KEY=sk-or-...        # or put it in a dotenv file, see below

PR_REPO=/path/to/checkout \
PR_BASE_SHA=$(git -C /path/to/checkout merge-base origin/master HEAD) \
PR_BODY_FILE=/dev/null \
REVIEW_MODE=openrouter \
ANTHROPIC_REVIEW_MAX_COST_USD=5 \
orno run examples/branch-review/pipeline.js \
  --max-parallel 16 --progress --record review.ndjson
```

| Input | Kind | Meaning |
| --- | --- | --- |
| `PR_REPO` | env | Absolute path to the checkout under review. `HEAD` is reviewed, and the lenses and question agents can read only inside this path. |
| `PR_BASE_SHA` | env | The base. The diff is `PR_BASE_SHA...HEAD`. |
| `PR_BODY_FILE` | env | File holding the PR description. Use `/dev/null` for none. |
| `REVIEW_MODE` | env | `openrouter`, `anthropic`, or `mixed`. |
| `ANTHROPIC_REVIEW_MAX_COST_USD` | env | Positive run-cost cap for `anthropic` and `mixed`. Use `5` to match CI's default. OpenRouter mode always caps runs at $5. |
| `ANTHROPIC_API_KEY` | secret | Read from the process environment or from `--secrets-file`. |
| `OPENROUTER_API_KEY` | secret | Read from the process environment or from `--secrets-file`. |

Set `REVIEW_MODE` to `anthropic` for a run with only the Anthropic key or to `mixed` for a run with both keys. Use a mode-600 dotenv file with `--secrets-file <path>` to supply keys without exporting them. You can bind non-secret inputs with `-e KEY=VAL`.

`--max-parallel 16` matters: the default is 4, which serializes the first wave. `--record` fails if the file already exists.

The run prints nothing but events on stdout. The report lands at `$PR_REPO/.orno-branch-review.md` and `run()` returns:

```js
{ verdict: "FAIL", report: "/path/to/checkout/.orno-branch-review.md", telemetry: { /* lenses_completed, blind_audit, ... */ } }
```

The report's last line is always `VERDICT: PASS`, `VERDICT: FAIL` or `VERDICT: INCOMPLETE`. It is capped at 60,000 characters so it fits a GitHub comment. A capped report points at the file for the full text.

### Replay

```bash
orno replay review.ndjson --progress
```

Replay reads the mode and budget from the recording and serves every call from that recording. Use the same pipeline, prompts and schemas as the original run to match its recorded requests.

## How it maps to the skill

| Skill (`branch-reviewer`) | Pipeline | Enforced by |
| --- | --- | --- |
| `branch-info-collector` (Haiku) | `collect_meta`, `collect_diff`, `git diff --name-status`, `read_task`, `show_files` commands | No model involved |
| Six `code-lens-*` agents | `lens_bugs` to `lens_over_engineering`, with `Read`/`Grep`/`Glob` | `roots: [PR_REPO]`, `allow_mutations: false`, 30 tool calls |
| Five-field rule (file, severity, tldr, description, suggested_fix) | `LENS` schema in `lib/schemas.js` | `output_schema`: a finding missing a field fails validation |
| Three `pipeline-blind-reviewer` agents, raw diff only | `blind_<role>_<tier>`, one or three agents per role | `allowed_tools: []`, so the diff is all they can see |
| Questioner asks blind, and the answerer never sees `rubric.md` or `grades.md` | `questioner`, `answerer` | `rubric` is stripped in JS before the answerer prompt is built |
| Grading is a fresh questioner dispatch | `grader`, a separate agent with its own history | Separate `ctx.agent` call |
| Two-signal Critical gate, dedup, contested flag | `consolidate()` in `lib/consolidate.js` | Deterministic JS: same inputs, same verdict |
| Blind cross-reference, role-to-lens mapping | `BLIND_CORROBORATES` in `lib/consolidate.js` | Deterministic JS |
| Report format | `lib/report.js` | Deterministic JS |
| `lenses_completed`, `wave_b_completed`, `blind_audit`, `question_review` | `telemetry` block in the report and the return value | Deterministic JS |

### Where the pipeline differs from the skill

- **No File-by-File table.** The Findings Found section carries the same fields.
- **No Validated Prior Concerns or Known Concerns Map.** The pipeline starts every run without prior reports.
- **Test analysis and consistency phases are folded into the lens checklists.** They live in the bugs, maintainability and architecture prompts rather than running as their own phases.
- **No single-pass fallback when lenses drop.** With fewer than four lenses the telemetry says `path: degraded` and the verdict is `INCOMPLETE`.
- **Blind matching is line-based only.** A blind finding matches a row when its line is within 3 lines of the row's range. There is no "same behavior" semantic match.
- **Cross-lens rows merge on overlap.** Findings in the same file whose ranges overlap, with 3 lines of slack, become one row. `replication_count` counts distinct lenses.
- **`contested` means one thing here.** Maintainability and over-engineering both flagged the row. The skill's "different category on the same line" rule does not apply.
- **Question-review Critical is not verified by opening the alternative.** A `not optimal` grade is Critical when `better_alternative` contains a `path:line`, `cost` is non-empty and the anchor sits on a changed hunk. The pipeline does not open that `path:line` to check it.
- **Waves overlap.** Wave B and the design questions run concurrently with Wave A, not after it.
- **The blind wave has three or nine calls.** A role counts as returned when any of its configured models returns.
- **No retries in the pipeline.** `attempt()` runs each call once and records a failure as not returned. The transport already retries transient HTTP errors. From orno 2.3.0 the agent loop also charges an empty reply and sends the usual "call Respond" correction. Anything else (no credits, HTTP 402, budget, schema) would fail the same way again. The agent policy also sets `on_parse_error: "retry_once"`.

## Severity and verdict

Findings from the lenses pass through these rules in `lib/consolidate.js`:

- **Critical needs two signals.** Confidence of at least 80 and at least two distinct signals. A signal is a distinct lens, or one lens plus a corroborating blind role per `BLIND_CORROBORATES` (production corroborates bugs, security corroborates security, ops corroborates performance and bugs). A row gets at most one blind boost, however many roles or models agree.
- **Only a lens can propose Critical.** A finding no lens proposed as Critical keeps its proposed severity. A proposed Critical that misses the gate is capped to Optional.
- **Confidence below 60** moves the finding to the Low confidence list as `FYI`. It skips dedup and the gate.
- **Blind spots** are blind findings that match no lens row. They are Optional when the finding has a line, FYI with line 0 ("line unknown"), and never Critical.
- **Question review** is exempt from the two-signal gate, but needs evidence (see the deviations above). A finding anchored outside the changed lines is FYI. A `sound` grade raises nothing. An `unclear` grade, or a `not optimal` grade missing evidence, is Optional.

The verdict:

```text
FAIL         any Critical finding
INCOMPLETE   no Critical, but fewer than 4 lenses returned,
             or fewer than 3 blind roles returned,
             or question_review is not "full"
PASS         otherwise
```

`question_review` is `full`, `unavailable` (the questioner failed), `unanswered` (the answerer failed) or `ungraded` (the grader failed).

## Models and cost

| Tier | Model | Used for | Effort | Price in / out / cache read, USD per Mtok |
| --- | --- | --- | --- | --- |
| `deepseek` | `deepseek/deepseek-v4.1-flash` | Six lenses, answerer, one blind family | `NONE` for lenses and answerer, MEDIUM for blind reviewers | 0.05 / 0.48 / 0.05 |
| `glm` | `z-ai/glm-5.4` | Questioner, grader, one blind family | HIGH for questioner and grader, MEDIUM for blind reviewers | 1.4 / 4.4 / 1.4 |
| `gemini` | `google/gemini-3.8-flash` | Blind reviewers only | LOW (MEDIUM wrote about 31k reasoning tokens per review) | 0.825 / 4.125 / 0.825 |
| `haiku` | `claude-haiku-4-5-20251001` | Six lenses and answerer in Anthropic and mixed modes | NONE | 1 / 5 / 0.10 |
| `sonnet` | `claude-sonnet-4-6` | Questioner and grader in Anthropic and mixed modes, all three blind roles in Anthropic-only mode | HIGH for questioner and grader, MEDIUM for blind reviewers | 3 / 15 / 0.30 |

With an OpenRouter key, the blind wave uses GLM, Gemini and DeepSeek for each role. Anthropic-only mode runs a separate Sonnet session for each blind role, giving all three roles coverage with one model family. The report labels the configured blind-review coverage so readers can account for the reduced diversity. If any of those three sessions fails, the verdict becomes `INCOMPLETE` unless a Critical finding already makes it `FAIL`.

The six lenses and answerer use effort `NONE` in each mode. This keeps DeepSeek's existing tool-turn settings and reserves Claude's thinking budget for the Sonnet design and blind roles.

The list prices in `MODELS` drive Orno's cost estimate. OpenRouter cache reads count at the full input rate. Each explorer gets `max_total_tokens: 4000000`, and there is one call per agent, up to nine command calls and a 2,700-second timeout. Claude routes can reach $5 on large reviews. If the run hits its overall cost cap, Orno can stop before writing a report. A missing required review yields `INCOMPLETE` when consolidation can finish and there are no Critical findings.

## Middleware

The pipeline sets these defaults and a per-agent output cap:

```js
middleware: {
  command_filter: {},
  compression: {},
  context_budget: { window_tokens: 160000, completion_reserve: 32000 },
  cache_telemetry: {},
  pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] },
},
// on every agent
policy: { max_tool_output_bytes: 65536 }
```

`context_budget` evicts old turns once a request would pass about 128k tokens (window minus reserve). The diff, the changed files and the instructions are protected and always stay. The reserve leaves reasoning models room to think: at 8k, a long think used it up and the reply came back empty. Orno calibrates its token estimate from provider-reported usage and evicts in batches down to three quarters of the input budget, keeping the cut so the provider's cached prefix survives. Details are in the [context fitting](../../docs/reference/middleware.md#context-fitting) section. `pii` redacts email addresses, which diffs often carry, before three providers see them. See [`docs/reference/middleware.md`](../../docs/reference/middleware.md) for each control.

Anthropic and mixed modes enable `prompt_cache: {}` for the Claude lenses and design agents, whose tool turns can reuse the cache. See [prompt caching](../../docs/reference/middleware.md#prompt-caching).

### Measured

Measured with the previous Opus/Sonnet lineup on orno 2.2.0, before the model switch above. Numbers from local runs on orno merge commit `6536e32` (6 files, +354/-67), 2026-12-07. They are partial: both comparison runs were cut short when the OpenRouter account ran out of credit (HTTP 402), so the questioner, answerer and grader path has no end-to-end measurement with the final settings.

- **First full run** (`context_budget` window 128k, so effectively off): 3 m 54 s wall, 864,174 prompt tokens, $3.57 total. The questioner alone cost $2.69. Its history grew on every turn, from 13.9k to 61.4k prompt tokens over 12 turns, until it hit its 600k token cap and failed.
- **Window 48k:** the questioner's per-turn prompt plateaued at about 57k real tokens (13.9k, 20.6k, 30.4k, 45.0k, 48.1k, 55.1k, 57.5k). Over the same first 7 turns it sent 270,636 prompt tokens against 295,837 without the budget, 8.5% fewer. The plateau sits above the 40k target because `context_budget` estimates 4 UTF-8 bytes per token and Claude tokenizes code denser than that.
- **Lenses, middleware on versus all off** (same commit, run concurrently): 196,119 against 196,984 prompt tokens, 0.4% fewer, which is noise. The lenses made only 4 to 6 `Read`/`Grep` calls in total. They have no `Bash`, so `command_filter` never applies, and `Read` output is source code, which compression does not shrink.
- **Blind reviewers** are single-turn with no tools. No middleware can shrink them.
- **Caching:** `cache_telemetry` showed zero cache reads on every Anthropic call. That was true on 2.2.0, which did not send Anthropic `cache_control`. The `prompt_cache` middleware now covers it for Anthropic models. GPT calls reported automatic cache writes.

The current lineup (DeepSeek, GLM, Gemini) was measured on 2026-12-07 against a 57-file change of about 2,800 added lines, using orno built from the 2.3.0 branch:

- **Explorer token cap at 900k:** every lens and the answerer hit `max_total_tokens` before answering. Each turn re-sends a prompt of 56k to 128k tokens, and the cap counted cached tokens at full weight.
- **Cap at 4M, 30 tool calls stated:** five of six lenses ran out of tool calls before `Respond`. The change had more files than the 120 KB source cap holds, and the lenses read the rest one by one.
- **22 calls stated, 30 enforced:** three of six lenses answered and the blind wave returned 8 of 9. The run took 7 minutes and sent 11.8M input tokens, 85% of them cache reads. It cost about $0.93 at OpenRouter list prices with cache reads at the cache rate; orno 2.2.0 reports $1.59 because it prices cache reads at the input rate.

Two lenses and the answerer still spent all 30 calls without answering. A stated budget does not bind every model, so a large change can still come back `INCOMPLETE`.

For that workload the middleware was a guardrail, not a large saver: it bounds history growth, bounds tool output and redacts PII.

## Known limitations

- **Lens coverage is guaranteed only under the size cap.** The lens task carries the full HEAD text of the changed files up to `MAX_SOURCE_BYTES` (120,000). Deleted files, `Cargo.lock`, `package-lock.json` and `*.ndjson` are skipped. Files the cap leaves out are named in the task, and a lens has to `Read` them. The report shows coverage per lens as `read N/M changed files`, computed from the `files_read` field each lens returns. It counts files reviewed from the task or opened with `Read`, so it records what the lens says it reviewed.
- **An empty reply failed a reviewer on orno 2.2.0.** Some DeepSeek calls returned no text content because a long think used up the 8,000-token `completion_reserve`. The reserve is now 32,000, and orno 2.3.0, the pinned version, handles any remaining empty reply inside the agent loop.

## CI

`.github/workflows/dogfood-self-review.yml` runs this pipeline on every non-fork pull request. The job id stays `self-review` so branch protection still matches it.

- **Trusted checkout.** The pipeline, `lib/` and prompts come from a `master` checkout. The PR head is checked out separately and is only `PR_REPO`, so a PR cannot rewrite reviewer policy.
- **Pinned binary.** `DoctorMozg/orno@v2.3.0` installs orno, and it is never built from the PR commit. Core fixes reach CI only when the pin moves, so a new orno release needs a pin bump here.
- **Parallelism.** `--max-parallel 16`, matching the busiest mode.
- **PR body via env, then file.** The description goes through an env var into `${RUNNER_TEMP}/pr-body.md` and reaches the pipeline as `PR_BODY_FILE`. It is never interpolated into a shell line.
- **Provider selection.** With both GitHub secrets, CI selects mixed mode. With only `ANTHROPIC_API_KEY` it selects Anthropic mode, and with only `OPENROUTER_API_KEY` it selects OpenRouter mode. With neither, setup fails.
- **Data sent to providers.** Setting `ANTHROPIC_API_KEY` enables direct requests to `api.anthropic.com`. Context-aware reviewers can receive the diff, changed-file text, PR description and repository snippets. Blind reviewers receive only the diff. OpenRouter requests go to `openrouter.ai`.
- **Secrets.** The setup step writes the selected credentials to a mode-600 file in the runner temp directory. Orno gets the file through `--secrets-file` and the workflow removes it immediately after the run. The workflow passes the mode as a non-secret env value. A separate step uses `GH_TOKEN` to post the saved report. This setup assumes people allowed to modify and run workflows in the repository are trusted with access to repository Actions secrets.
- **Claude cost cap.** Set the GitHub repository variable `ANTHROPIC_REVIEW_MAX_COST_USD` to change the $5 default for Anthropic and mixed runs.
- **Verdict gate.** A final step reads the report's last line. `PASS` passes. `FAIL`, `INCOMPLETE` and a malformed line fail the check. Re-run the job on `INCOMPLETE`.
- **Skips.** The job skips with a notice when the pipeline is not on `master` yet (the bootstrap PR that introduces it), and when the PR has no diff against its base.

## Customizing

| To change | Edit |
| --- | --- |
| Models and prices | `MODELS` in `pipeline.js` |
| Which families run the blind wave | `ROUTES` in `pipeline.js` |
| Critical confidence (80), low-confidence cutoff (60), line slack (3), blind-to-lens mapping | Constants and `BLIND_CORROBORATES` at the top of `lib/consolidate.js` |
| Diff size cap (80,000 bytes) | `MAX_DIFF_BYTES` in `pipeline.js` |
| Changed-file text cap for lenses (120,000 bytes) | `MAX_SOURCE_BYTES` in `pipeline.js` |
| Question count (8), tool calls per explorer (30 hard cap, 22 stated in the prompts) | `MAX_QUESTIONS`, `EXPLORE_TOOL_CALLS`, `STATED_TOOL_CALLS` in `pipeline.js` |
| What a reviewer is told | Files under `prompts/` |

CI checks all three provider plans offline. Run the same check locally with `bash examples/branch-review/test-routing.sh /path/to/orno`.

Prompts are Markdown with `${name}` placeholders, filled by `lib/template.js`. A placeholder with no value throws, so a typo fails the run instead of sending the text `undefined`. Inserted values are not scanned again, so a diff that contains `${...}` reaches the model unchanged. Changing a prompt invalidates existing recordings.

## Layout

```text
examples/branch-review/
  pipeline.js              plan() and run(): agents, commands, middleware, flow
  lib/
    consolidate.js         dedup, two-signal gate, blind cross-reference, verdict
    report.js              Markdown report
    schemas.js             output schemas for every agent
    template.js            ${name} prompt rendering
  prompts/
    lens/                  one file per lens, plus shared.md and task.md
    blind/                 production.md, security.md, ops.md, shared.md
    questions/             questioner.md, ask.md, answerer.md, answer.md, grade.md
```
