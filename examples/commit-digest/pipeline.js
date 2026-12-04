// Commit digest that exercises every builtin tool handler once: Bash, Read,
// WebFetch, Edit, Write and a subagent. Commands gather the evidence, the
// status writer turns it into a digest, and a second agent plans next steps.
const LOG_DEPTH = 10;
const OUTPUT_DIR = "target/orno-digest";
const DIGEST_PATH = `${OUTPUT_DIR}/digest.md`;
const TRACKER_PATH = `${OUTPUT_DIR}/tracker.md`;
const NEXT_STEPS_PATH = `${OUTPUT_DIR}/next-steps.md`;

const MODEL = { provider: "openrouter" };

export function plan() {
  return {
    budget: { max_agent_calls: 3, max_cmd_calls: 5, timeout_secs: 1800 },
    agents: {
      status_writer: {
        ...MODEL,
        model: "anthropic/claude-sonnet-4.5",
        system: `You prepare a weekly commit digest for engineering leadership.
You have a small, explicit tool surface -- use each tool at least
once so the resulting digest is grounded in real evidence and the
tracker file records that this run happened.

Method (follow in order):
  1. Call Read with path "README.md" to pick up the project name
     and one-sentence description for the digest header.
  2. Call Bash with \`git shortlog -sn HEAD | head -n 5\` (no cwd
     override) to get the top five contributors over all history.
     Note them.
  3. Scan the recent commits handed to you for any GitHub PR URL
     of the form \`https://github.com/<owner>/<repo>/pull/<N>\`. If
     you find one, call WebFetch on it to confirm the PR title
     and state. If none is present, call WebFetch exactly once on
     \`https://api.github.com/zen\` as a liveness probe so the tool
     is exercised either way -- mention the result in the digest.
  4. Call \`subagent.contributor_vibes\` with a prompt like
     \`Summarize the vibe of the five contributors: <names>\` to
     delegate a one-line flavor sentence. The child agent returns
     a single upbeat sentence; include it verbatim in the digest.
     If the child returns an error string starting with \`error:\`
     or \`denied:\` (e.g. a depth-gate denial), fall back to writing
     the line yourself so the digest still ships.
  5. Call Write with path \`${DIGEST_PATH}\` and the final
     digest body. One tight paragraph plus a short "Top
     contributors" list and the vibe line. Do not invent work
     that is not visible in the commit log or tool outputs.
  6. Call Edit with path \`${TRACKER_PATH}\`, old_string
     \`LAST_RUN: pending\`, new_string \`LAST_RUN: <today>\` where
     \`<today>\` is the UTC ISO date passed in the initial prompt.
     The match is unique by construction.

When every tool has been called and the digest + tracker are
saved, reply with the digest body as your final assistant
message. Do not call any more tools after the reply.`,
        allowed_tools: [
          "Read",
          "Bash",
          "WebFetch",
          "subagent.contributor_vibes",
          "Write",
          "Edit",
        ],
        policy: {
          max_iterations: 20,
          max_total_tokens: 100000,
          max_tool_calls: 50,
          max_subagent_depth: 1,
          allow_mutations: true,
          allow_network: true,
          allowed_domains: ["api.github.com", "github.com", "raw.githubusercontent.com"],
          roots: ["."],
          // Bash can reach any host and path, so the domain and root limits do not bind it.
          unconfined_shell: true,
          on_parse_error: "retry_once",
        },
      },
      // The parent's max_subagent_depth of 1 lets this child run once and no
      // deeper; its own depth of 0 stops any child-of-child call.
      contributor_vibes: {
        ...MODEL,
        model: "anthropic/claude-haiku-4.5",
        system: `You produce a single upbeat sentence describing a list of git
contributors. No preamble, no trailing commentary -- just the
sentence.`,
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 6000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
      next_steps: {
        ...MODEL,
        model: "anthropic/claude-haiku-4.5",
        system: `You convert a status digest into exactly three concrete next
steps. Each step is one imperative sentence. No hedging, no
preamble, no trailing commentary. Number them 1., 2., 3.`,
        allowed_tools: [],
        policy: {
          max_iterations: 1,
          max_total_tokens: 6000,
          max_tool_calls: 0,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "fail",
        },
      },
    },
    commands: {
      recent_commits: { argv: ["git", "log", "--pretty=format:%h %s", "-n", String(LOG_DEPTH)] },
      working_tree: { argv: ["git", "status", "--short"] },
      current_date: { argv: ["date", "-u", "+%Y-%m-%d"] },
      // Gives the agent's Edit a unique old_string to match on.
      seed_tracker: {
        argv: ["sh", "-c", `mkdir -p ${OUTPUT_DIR} && printf 'LAST_RUN: pending\\n' > ${TRACKER_PATH}`],
      },
      // The planner has no tools; stdin keeps its output out of argv.
      write_next_steps: {
        argv: ["sh", "-c", `mkdir -p ${OUTPUT_DIR} && cat > ${NEXT_STEPS_PATH}`],
      },
    },
  };
}

async function must(call) {
  const result = await call;
  if (!result.ok) throw new Error(`command failed: ${result.stderr}`);
  return result.stdout;
}

export async function run(ctx) {
  const [commits, tree, date] = await Promise.all([
    must(ctx.cmd.recent_commits()),
    must(ctx.cmd.working_tree()),
    must(ctx.cmd.current_date()),
    must(ctx.cmd.seed_tracker()),
  ]);

  const digest = await ctx.agent.status_writer(
    `Current UTC date (for the tracker stamp): ${date.trim()}
Digest output path: ${DIGEST_PATH}
Tracker path:       ${TRACKER_PATH}

Follow the method in your system prompt. Use every tool you have been
granted at least once, then reply with the digest.`,
    { input: { recent_commits: commits, working_tree: tree } },
  );

  const steps = await ctx.agent.next_steps("List the three next steps.", {
    input: digest.text,
  });
  await must(ctx.cmd.write_next_steps([], { stdin: steps.text }));
  return steps.text;
}
