// Multi-agent PR review. A parent reviewer delegates to three read-only
// lens subagents (security, performance, docs) and synthesizes their
// findings into a single verdict object.
// Run from the root of the checkout under review; BASE_REF is the branch the
// PR targets, e.g. `origin/main`.
export const env = ["PR_NUMBER", "BASE_REF"];

const REPO_ROOT = ".";

const LENS_REPLY = `Return findings as a JSON array of
  { severity, file, line_range, finding, suggestion }.
Return [] if nothing found. No prose outside the array.`;

const VERDICT_SCHEMA = {
  type: "object",
  required: ["verdict", "findings"],
  additionalProperties: false,
  properties: {
    verdict: { enum: ["approve", "request_changes", "comment"] },
    findings: {
      type: "array",
      items: {
        type: "object",
        required: ["severity", "lens", "location", "finding", "suggestion"],
        additionalProperties: false,
        properties: {
          severity: { enum: ["high", "medium", "low"] },
          lens: { enum: ["security", "performance", "docs"] },
          location: { type: "string" },
          finding: { type: "string" },
          suggestion: { type: "string" },
        },
      },
    },
  },
};

// Lenses are read-only and jailed to the checkout; the parent only delegates.
const lens = (system, limits) => ({
  model: "anthropic/claude-sonnet-4.5",
  provider: "openrouter",
  system: `${system}\n\n${LENS_REPLY}`,
  allowed_tools: ["Read"],
  policy: {
    ...limits,
    max_subagent_depth: 0,
    allow_mutations: false,
    allow_network: false,
    roots: [REPO_ROOT],
    on_parse_error: "retry_once",
  },
});

export function plan() {
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 1800 },
    agents: {
      pr_reviewer: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: `You are a lead PR reviewer. You do not read code directly — you
delegate to specialist lens subagents (security, performance, docs)
and synthesize their findings.

For each lens, call its subagent with a prompt that lists the changed
files by their repo-relative paths, exactly as the diff names them, and
says what to focus on. Do not paste the diff into the prompt: the lens
reads the files itself. After all three return, produce a
single verdict by calling \`Respond\` with a verdict and the findings
sorted by severity.`,
        // The verdict arrives validated in `result.json`, so run() never
        // parses model text.
        output_schema: VERDICT_SCHEMA,
        allowed_tools: [
          "subagent.security_lens",
          "subagent.performance_lens",
          "subagent.docs_lens",
        ],
        // Tokens and tool calls cover the whole subagent tree, so these hold
        // the three lenses' caps (120k tokens, 120 calls) plus the parent's own.
        policy: {
          max_iterations: 10,
          max_total_tokens: 160000,
          max_tool_calls: 130,
          max_subagent_depth: 1,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "retry_once",
        },
      },
      security_lens: lens(
        `You are a security reviewer. Read the files mentioned in the prompt
and look for: injection (SQL, command, XSS), auth bypass, secret
exposure in logs/responses, unsafe deserialization, SSRF, IDOR,
path traversal, open redirects, weak crypto, rate-limit gaps.`,
        { max_iterations: 12, max_total_tokens: 40000, max_tool_calls: 40 },
      ),
      performance_lens: lens(
        `You are a performance reviewer. Read the files mentioned in the
prompt and look for: N+1 queries, blocking I/O in async contexts,
missing DB indexes on new queries, O(n^2) where O(n) is achievable,
unnecessary allocations in hot paths, inefficient serialization.`,
        { max_iterations: 12, max_total_tokens: 40000, max_tool_calls: 40 },
      ),
      docs_lens: lens(
        `You are a documentation reviewer. Check whether public API changes
update docstrings, README entries, and inline comments for non-obvious
decisions. Missing docs on newly public items is a finding.`,
        { max_iterations: 12, max_total_tokens: 40000, max_tool_calls: 40 },
      ),
    },
    commands: {
      collect_diff: { argv: ["git", "diff", "--unified=3"] },
    },
  };
}

export async function run(ctx) {
  const { PR_NUMBER, BASE_REF } = ctx.env;
  const diff = await ctx.cmd.collect_diff([`${BASE_REF}...HEAD`]);
  if (!diff.ok) throw new Error(`git diff failed: ${diff.stderr}`);

  const review = await ctx.agent.pr_reviewer(
    `Review PR #${PR_NUMBER} against ${BASE_REF}.

Delegate one call each to security_lens, performance_lens, and
docs_lens. Scope each subagent's prompt to the files that appear in
the diff. Collect their JSON arrays and synthesize them into the
verdict through \`Respond\`.`,
    { input: diff.stdout },
  );
  return review.json;
}
