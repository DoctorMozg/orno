// Branch review: the review-branch skill's waves as an orno pipeline.
//
//   Wave A  six context-aware lenses (Read/Grep/Glob, jailed to the checkout)
//   Wave B  three blind roles, diff only
//   Design  questioner asks blind → answerer replies → questioner grades
//
// All three run concurrently. lib/consolidate.js then dedups the findings,
// applies the two-signal Critical gate and turns unmatched blind findings into
// Blind Spots. lib/report.js renders the Markdown report, which ends with
// `VERDICT: PASS`, `VERDICT: FAIL` or `VERDICT: INCOMPLETE`.
//
// Inputs (env):
//   PR_REPO       absolute path to the checkout under review (HEAD is reviewed)
//   PR_BASE_SHA   the base; the diff is `PR_BASE_SHA...HEAD`
//   PR_BODY_FILE  file holding the pull-request description (`/dev/null` for none)
//   REVIEW_MODE  openrouter, anthropic, or mixed
//   ANTHROPIC_REVIEW_MAX_COST_USD  run cap for anthropic and mixed
import { fence } from "orno";
import { render, system } from "./lib/template.js";
import * as schemas from "./lib/schemas.js";
import { BLIND_CORROBORATES, LENSES, consolidate, parseAnchor } from "./lib/consolidate.js";
import { renderReport } from "./lib/report.js";

export const env = ["PR_REPO", "PR_BASE_SHA", "PR_BODY_FILE", "REVIEW_MODE", "ANTHROPIC_REVIEW_MAX_COST_USD"];
export const secrets = ["ANTHROPIC_API_KEY", "OPENROUTER_API_KEY"];

// orno-self-review-capability: anthropic-routing-v1
// Direct Anthropic and OpenRouter list prices on 2026-12-08
// in USD per million tokens: input, output, and cache reads where set.
const MODELS = {
  deepseek: { provider: "openrouter", model: "deepseek/deepseek-v4.1-flash", price: [0.05, 0.48] },
  glm: { provider: "openrouter", model: "z-ai/glm-5.4", price: [1.4, 4.4] },
  gemini: { provider: "openrouter", model: "google/gemini-3.8-flash", price: [0.825, 4.125] },
  haiku: { provider: "anthropic", model: "claude-haiku-4-5-20251001", price: [1, 5, 0.10] },
  sonnet: { provider: "anthropic", model: "claude-sonnet-4-6", price: [3, 15, 0.30] },
};
const OPENROUTER_BLIND = ["glm", "gemini", "deepseek"];
const CLAUDE_TIERS = { lens: "haiku", answerer: "haiku", questioner: "sonnet" };
const ROUTES = {
  openrouter: { tiers: { lens: "deepseek", answerer: "deepseek", questioner: "glm" }, blind: OPENROUTER_BLIND },
  anthropic: { tiers: CLAUDE_TIERS, blind: ["sonnet"] },
  mixed: { tiers: CLAUDE_TIERS, blind: OPENROUTER_BLIND },
};
// Gemini's MEDIUM wrote about 31k reasoning tokens per blind review.
const BLIND_EFFORT = { gemini: "LOW" };
// DeepSeek keeps the existing no-thinking setting for repository tool turns.
// Haiku handles wide exploratory prompts without a thinking-token budget.
const EXPLORER_EFFORT = "NONE";
const MAX_QUESTIONS = 8;
// Agents that explore the repository. The prompts state a smaller budget than
// the hard cap: models miscount their calls and batch several per turn, and at
// 30 stated five of six lenses ran into the cap before answering.
const EXPLORE_TOOL_CALLS = 30;
const STATED_TOOL_CALLS = 22;
// OpenRouter tiers omit a cache-read price, so cached tokens count at full
// weight. Claude tiers use the cache-read to input price ratio.
const EXPLORE_TOKENS = 4000000;
// Diffs above this are cut so ten agents don't each pay for a huge prompt;
// the lenses can still Read what the cut leaves out.
const MAX_DIFF_BYTES = "80000";
// Lenses get the changed files' full text up front, so none of them can skip
// reading it, and every later turn pays for it at the cached-input rate.
const MAX_SOURCE_BYTES = 120000;
// Same exclusions as the diff: generated files nobody reviews by hand.
const SKIPPED_SOURCE = /(^|\/)(Cargo\.lock|package-lock\.json)$|\.ndjson$/;
// GitHub rejects comments over 65536 characters.
const MAX_REPORT_CHARS = 60000;
const REPORT_FILE = ".orno-branch-review.md";

const COLLECT_DIFF = `set -eu
diff=$(git -C "$1" diff --unified=3 "$2...HEAD" -- . \\
  ':(exclude)Cargo.lock' ':(exclude)package-lock.json' ':(exclude)*.ndjson')
total=$(printf '%s' "$diff" | wc -c)
if [ "$total" -le "$3" ]; then
  printf '%s\\n' "$diff"
else
  printf '%s' "$diff" | head -c "$3"
  printf '\\n[diff truncated: first %s of %s bytes shown]\\n' "$3" "$total"
fi`;

const COLLECT_META = `set -eu
repo=$1 base=$2
echo "branch=$(git -C "$repo" rev-parse --abbrev-ref HEAD)"
echo "head_sha=$(git -C "$repo" rev-parse HEAD)"
echo "base_sha=$(git -C "$repo" merge-base "$base" HEAD)"
echo "commits=$(git -C "$repo" rev-list --count "$base..HEAD")"
git -C "$repo" diff --numstat "$base...HEAD" | awk '
  { files++; if ($1 != "-") add += $1; if ($2 != "-") del += $2 }
  END { printf "files=%d\\nadditions=%d\\ndeletions=%d\\n", files, add, del }'`;

// Committed file contents for the report's code snippets. Each record is
// path NUL content NUL; the END marker proves the output was not cut short.
const SHOW_FILES = `repo=$1; shift
for f; do
  printf '%s\\0' "$f"
  git -C "$repo" show "HEAD:$f" 2>/dev/null
  printf '\\0'
done
printf 'END\\0'`;

const ANCHOR_HISTORY = `repo=$1; shift
for a; do
  path=\${a%:*} line=\${a##*:}
  echo "### $a"
  git -C "$repo" log -n 3 --format='commit %h%n%B' -L "$line,+1:$path" 2>&1 \\
    | grep -v '^diff --git\\|^[-+@ ]' | head -c 3000
  echo
done`;

function agent(tier, { effort, systemPrompt, schema, tools, policy, cache = false }) {
  const { provider, model, price: [input, output, cacheRead] } = MODELS[tier];
  return {
    provider,
    model,
    effort,
    system: systemPrompt,
    allowed_tools: tools,
    output_schema: schema,
    ...(cache && provider === "anthropic" && { middleware: { prompt_cache: {} } }),
    price: {
      input_usd_per_mtok: input,
      output_usd_per_mtok: output,
      ...(cacheRead !== undefined && { cache_read_usd_per_mtok: cacheRead }),
    },
    policy: {
      max_subagent_depth: 0,
      allow_mutations: false,
      allow_network: false,
      on_parse_error: "retry_once",
      // A single huge Read result costs again on every later turn.
      max_tool_output_bytes: 65536,
      ...policy,
    },
  };
}

const READ_TOOLS = ["Read", "Grep", "Glob"];
const lensKey = (lens) => `lens_${lens.replace("-", "_")}`;
const blindKey = (role, tier) => `blind_${role}_${tier}`;

function reviewRoute(mode) {
  if (!Object.hasOwn(ROUTES, mode)) {
    throw new Error("Invalid branch review mode. Use openrouter, anthropic, or mixed.");
  }
  return ROUTES[mode];
}

export function plan(ctx) {
  const { PR_REPO, REVIEW_MODE, ANTHROPIC_REVIEW_MAX_COST_USD } = ctx.env;
  const { tiers, blind } = reviewRoute(REVIEW_MODE);
  const maxCost = REVIEW_MODE === "openrouter" ? 5 : Number(ANTHROPIC_REVIEW_MAX_COST_USD);
  if (!Number.isFinite(maxCost) || maxCost <= 0) {
    throw new Error("ANTHROPIC_REVIEW_MAX_COST_USD must be a positive finite number.");
  }
  const agents = {};
  const explorer = {
    roots: [PR_REPO],
    max_iterations: EXPLORE_TOOL_CALLS + 5,
    max_total_tokens: EXPLORE_TOKENS,
    max_tool_calls: EXPLORE_TOOL_CALLS,
  };
  const exploreVars = { REPO: PR_REPO, MAX_TOOL_CALLS: STATED_TOOL_CALLS };

  for (const lens of LENSES) {
    agents[lensKey(lens)] = agent(tiers.lens, {
      effort: EXPLORER_EFFORT,
      systemPrompt: system(`prompts/lens/${lens}.md`, "prompts/lens/shared.md", exploreVars),
      schema: schemas.LENS,
      tools: READ_TOOLS,
      policy: explorer,
      cache: true,
    });
  }
  // Blind reviewers get no tools, so the diff is all they can ever see.
  for (const role of Object.keys(BLIND_CORROBORATES))
    for (const tier of blind)
      agents[blindKey(role, tier)] = agent(tier, {
        effort: BLIND_EFFORT[tier] ?? "MEDIUM",
        systemPrompt: render("prompts/blind/shared.md"),
        schema: schemas.BLIND,
        tools: [],
        policy: { max_iterations: 3, max_total_tokens: 150000, max_tool_calls: 3 },
      });
  // Ask and grade share one role and prompt, as in the skill. The grader is a
  // fresh context that only knows its rubric through the grading request.
  const questioner = {
    effort: "HIGH",
    systemPrompt: render("prompts/questions/questioner.md", { ...exploreVars, MAX_QUESTIONS }),
    tools: READ_TOOLS,
    policy: explorer,
    cache: true,
  };
  agents.questioner = agent(tiers.questioner, { ...questioner, schema: schemas.QUESTIONS });
  agents.grader = agent(tiers.questioner, { ...questioner, schema: schemas.GRADES });
  agents.answerer = agent(tiers.answerer, {
    effort: EXPLORER_EFFORT,
    systemPrompt: render("prompts/questions/answerer.md", exploreVars),
    schema: schemas.ANSWERS,
    tools: READ_TOOLS,
    policy: explorer,
    cache: true,
  });

  return {
    budget: {
      max_agent_calls: Object.keys(agents).length,
      max_cmd_calls: 9,
      timeout_secs: 2700,
      max_cost_usd: maxCost,
    },
    // Every token-saving control orno ships. Read output is not a recognized
    // command transcript, so command_filter only matters if a lens ever gets
    // Bash; it costs nothing to keep on.
    middleware: {
      command_filter: {},
      compression: {},
      // Caps what an explorer re-sends each turn. Once a request would pass
      // ~128k tokens, old turns are evicted; the diff, the changed files and
      // the instructions are protected and always stay. The reserve leaves
      // reasoning models room to think before they answer: at 8k, a long
      // think used it all up and came back empty.
      context_budget: { window_tokens: 160000, completion_reserve: 32000 },
      cache_telemetry: {},
      // Reviewers don't need author email addresses from diffs.
      pii: { recognizers: [{ id: "email", kind: "email", action: "redact" }] },
    },
    agents,
    commands: {
      collect_diff: { argv: ["sh", "-c", COLLECT_DIFF, "collect_diff"] },
      collect_meta: { argv: ["sh", "-c", COLLECT_META, "collect_meta"] },
      git: { argv: ["git", "-C", PR_REPO] },
      read_task: { argv: ["sh", "-c", 'cat -- "$1"', "read_task"] },
      anchor_history: { argv: ["sh", "-c", ANCHOR_HISTORY, "anchor_history"] },
      show_files: { argv: ["sh", "-c", SHOW_FILES, "show_files"] },
      // The report arrives on stdin, so no shell expansion runs over it.
      save_report: { argv: ["sh", "-c", 'cat > "$1"', "save_report"] },
    },
  };
}

function checked(step, what) {
  if (!step.ok) throw new Error(`${what} failed: ${step.stderr || `exit ${step.exit_code}`}`);
  return step.stdout;
}

// A reviewer that fails is recorded as not returned; it never sinks the run.
// Nothing is retried here: the transport already retries transient HTTP
// errors, the agent loop corrects empty replies, and anything else (credits,
// budget, schema) would fail the same way again.
async function attempt(name, tier, call) {
  const model = MODELS[tier].model;
  try {
    return { name, model, ok: true, result: await call() };
  } catch (e) {
    console.warn(`${name} failed`, e.kind ?? "", e.message);
    return { name, model, ok: false, error: e.kind ? `${e.kind}${e.budget_kind ? ` (${e.budget_kind})` : ""}` : e.message };
  }
}

async function questionReview(ctx, { DIFF, TASK, BASE, REPO }, tiers) {
  const asked = await attempt(
    "questioner (ask)",
    tiers.questioner,
    () => ctx.agent.questioner(render("prompts/questions/ask.md", { DIFF, TASK, BASE, MAX_QUESTIONS }), {
      phase: "Design questions",
      label: "ask",
    }),
  );
  const calls = [asked];
  const questions = asked.ok ? asked.result.json.questions?.slice(0, MAX_QUESTIONS) : undefined;
  if (!questions) return { status: "unavailable", calls };
  if (questions.length === 0) return { status: "full", questions, answers: [], grades: [], calls };

  const anchors = questions.map((q) => parseAnchor(q.anchor)).filter(Boolean);
  const history = anchors.length
    ? await ctx.cmd.anchor_history(
        [REPO, ...anchors.map((a) => `${a.file}:${a.line}`)],
        { phase: "Design questions", label: "anchor history" },
      )
    : { ok: true, stdout: "" };
  const historyText = history.ok
    ? history.stdout || "No history collected."
    : `History unavailable: ${history.stderr}`;
  // The answerer never sees the rubric: only id, anchor, category and question.
  const asking = questions.map(({ rubric, ...q }) => q);
  const answered = await attempt(
    "answerer",
    tiers.answerer,
    () => ctx.agent.answerer(
      render("prompts/questions/answer.md", {
        QUESTIONS: fence(JSON.stringify(asking, null, 2)),
        TASK,
        HISTORY: fence(historyText),
        BASE,
        DIFF,
      }),
      { phase: "Design questions", label: "answer" },
    ),
  );
  calls.push(answered);
  if (!answered.ok) return { status: "unanswered", questions, calls };
  const answers = answered.result.json.answers;

  const grading = questions.map((q) => ({ ...q, answer: answers.find((a) => a.id === q.id) ?? null }));
  const graded = await attempt(
    "questioner (grade)",
    tiers.questioner,
    () => ctx.agent.grader(
      render("prompts/questions/grade.md", { GRADING: fence(JSON.stringify(grading, null, 2)) }),
      { phase: "Design questions", label: "grade" },
    ),
  );
  calls.push(graded);
  const grades = graded.ok ? graded.result.json.grades : undefined;
  if (!grades) return { status: "ungraded", questions, answers, calls };
  return { status: "full", questions, answers, grades, calls };
}

// path NUL content NUL ... END NUL → { path: lines[] }
function parseSources(stdout) {
  if (!stdout.endsWith("END\0")) throw new Error("show_files output was cut short");
  const parts = stdout.slice(0, -4).split("\0");
  const sources = {};
  for (let i = 0; i + 1 < parts.length; i += 2) sources[parts[i]] = parts[i + 1].split("\n");
  return sources;
}

// `git diff --name-status` lines → paths that still exist at HEAD.
function changedPaths(nameStatus) {
  return nameStatus
    .split("\n")
    .map((line) => line.split("\t"))
    .filter(([status]) => status && !status.startsWith("D"))
    .map((cols) => cols[cols.length - 1])
    .filter((path) => !SKIPPED_SOURCE.test(path));
}

// Whole files in order until the cap; the rest are named so a lens can Read them.
function sourcesText(sources) {
  const parts = [];
  const omitted = [];
  let used = 0;
  for (const [path, lines] of Object.entries(sources)) {
    const text = lines.join("\n");
    if (used + text.length > MAX_SOURCE_BYTES) {
      omitted.push(path);
      continue;
    }
    used += text.length;
    parts.push(`### ${path}\n${text}`);
  }
  if (omitted.length) parts.push(`[left out by the size cap; Read them if your lens needs them: ${omitted.join(", ")}]`);
  return parts.join("\n\n");
}

function capReport(report, verdict) {
  if (report.length <= MAX_REPORT_CHARS) return report;
  const tail = `\n\n[report truncated at ${MAX_REPORT_CHARS} characters; the full report is in ${REPORT_FILE}]\n\nVERDICT: ${verdict}`;
  return report.slice(0, MAX_REPORT_CHARS - tail.length) + tail;
}

export async function run(ctx) {
  const { PR_REPO: REPO, PR_BASE_SHA: BASE, PR_BODY_FILE, REVIEW_MODE } = ctx.env;
  const { tiers, blind } = reviewRoute(REVIEW_MODE);
  const collect = { phase: "Collect" };
  const [diffStep, filesStep, metaStep, taskStep] = await Promise.all([
    ctx.cmd.collect_diff([REPO, BASE, MAX_DIFF_BYTES], { ...collect, label: "diff" }),
    ctx.cmd.git(["diff", "--name-status", `${BASE}...HEAD`], { ...collect, label: "files" }),
    ctx.cmd.collect_meta([REPO, BASE], { ...collect, label: "meta" }),
    ctx.cmd.read_task([PR_BODY_FILE], { ...collect, label: "description" }),
  ]);
  const diff = checked(diffStep, "collecting the diff");
  if (!diff.trim()) throw new Error(`no changes between ${BASE} and HEAD in ${REPO}`);
  const meta = Object.fromEntries(
    checked(metaStep, "collecting branch metadata").trim().split("\n").map((l) => l.split(/=(.*)/s).slice(0, 2)),
  );
  const task = checked(taskStep, "reading the description").trim();
  const nameStatus = checked(filesStep, "listing changed files");
  const paths = changedPaths(nameStatus);
  const changedSources = paths.length
    ? parseSources(checked(await ctx.cmd.show_files([REPO, ...paths], { ...collect, label: "sources" }), "reading changed files"))
    : {};

  // Fences are drawn here, in a fixed order, so replay keys don't depend on
  // which concurrent call finishes first.
  const vars = {
    REPO,
    BASE,
    DIFF: fence(diff),
    FILES: fence(nameStatus),
    TASK: task ? fence(task) : "No description was provided.",
    SOURCES: paths.length ? fence(sourcesText(changedSources)) : "No changed file exists at HEAD.",
  };

  const lensTask = render("prompts/lens/task.md", vars);
  const lensCalls = LENSES.map((lens) =>
    attempt(lensKey(lens), tiers.lens, () => ctx.agent[lensKey(lens)](lensTask, { phase: "Wave A", label: lens })),
  );
  const blindCalls = Object.keys(BLIND_CORROBORATES).flatMap((role) => {
    const prompt = render(`prompts/blind/${role}.md`, vars);
    return blind.map((tier) =>
      attempt(blindKey(role, tier), tier, () => ctx.agent[blindKey(role, tier)](prompt, {
        phase: "Wave B",
        label: `${role}@${tier}`,
      })).then((r) => ({ ...r, role, tier })),
    );
  });
  const [lensDone, blindDone, qr] = await Promise.all([
    Promise.all(lensCalls),
    Promise.all(blindCalls),
    questionReview(ctx, vars, tiers),
  ]);

  const lensResults = lensDone.map((r, i) => ({
    lens: LENSES[i],
    ok: r.ok,
    findings: r.ok ? r.result.json.findings : [],
  }));
  const blindResults = blindDone.map((r) => ({
    role: r.role,
    model: r.tier,
    ok: r.ok,
    findings: r.ok ? r.result.json.findings : [],
  }));
  const result = consolidate({ lensResults, blindResults, questionReview: qr, diff });

  const files = [...new Set([...result.findings, ...result.blindSpots].map((f) => f.file).filter(Boolean))];
  const sources = files.length
    ? parseSources(checked(await ctx.cmd.show_files([REPO, ...files], { phase: "Report", label: "snippets" }), "reading files"))
    : {};

  const all = [...lensDone, ...blindDone, ...qr.calls];
  const changed = Object.keys(result.ranges);
  const coverage = (json) =>
    json.files_read && `read ${changed.filter((f) => json.files_read.includes(f)).length}/${changed.length} changed files`;
  const statuses = all.map((r) => ({
    name: r.name,
    model: r.model,
    ok: r.ok,
    error: r.error,
    status: r.ok ? (r.result.json.status ?? "DONE") : undefined,
    coverage: r.ok ? coverage(r.result.json) : undefined,
    concerns: r.ok ? r.result.json.concerns : undefined,
  }));
  const usage = all.filter((r) => r.ok).map((r) => ({ name: r.name, model: r.model, ...r.result.usage }));
  const architecture = lensDone[LENSES.indexOf("architecture")];
  const summary = architecture.ok ? architecture.result.json.summary : lensDone.find((r) => r.ok)?.result.json.summary;

  const report = capReport(
    renderReport({ meta, result, sources, summary, statuses, questionReview: qr, usage, reviewMode: REVIEW_MODE, blindModels: blind }),
    result.verdict,
  );
  const reportPath = `${REPO}/${REPORT_FILE}`;
  checked(await ctx.cmd.save_report([reportPath], { stdin: report, phase: "Report", label: "save" }), "saving the report");

  return { verdict: result.verdict, report: reportPath, telemetry: result.telemetry };
}
