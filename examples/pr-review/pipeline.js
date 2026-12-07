// Multi-agent PR review. A parent reviewer delegates to three read-only
// lens subagents (security, performance, docs) and synthesizes their
// findings into a single verdict object.
// Run from the root of the checkout under review; BASE_REF is the branch the
// PR targets, e.g. `origin/main`.
import { file } from "orno";

export const env = ["PR_NUMBER", "BASE_REF"];

const REPO_ROOT = ".";

// Prompts live in prompts/*.md with `${name}` placeholders; a name with no
// value throws, so a typo fails the run instead of sending "undefined".
function prompt(path, vars = {}) {
  return file(path)
    .trimEnd()
    .replace(/\$\{(\w+)\}/g, (_, name) => {
      if (!(name in vars)) throw new Error(`${path}: no value for \${${name}}`);
      return String(vars[name]);
    });
}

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
const lens = (name, limits) => ({
  model: "anthropic/claude-sonnet-4.6",
  provider: "openrouter",
  effort: "MEDIUM",
  system: `${prompt(`prompts/${name}.md`)}\n\n${prompt("prompts/lens-reply.md")}`,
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
        model: "anthropic/claude-sonnet-4.6",
        provider: "openrouter",
        effort: "HIGH",
        system: prompt("prompts/reviewer.md"),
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
      security_lens: lens("security", {
        max_iterations: 12,
        max_total_tokens: 40000,
        max_tool_calls: 40,
      }),
      performance_lens: lens("performance", {
        max_iterations: 12,
        max_total_tokens: 40000,
        max_tool_calls: 40,
      }),
      docs_lens: lens("docs", {
        max_iterations: 12,
        max_total_tokens: 40000,
        max_tool_calls: 40,
      }),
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
    prompt("prompts/task.md", { PR_NUMBER, BASE_REF }),
    { input: diff.stdout },
  );
  return review.json;
}
