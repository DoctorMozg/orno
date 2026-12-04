// Single-agent flaky-test triager with a broad tool surface: filesystem
// reads and edits, local test runs through Bash, GitHub search over MCP,
// and WebFetch limited to an allowlist. Shows the full effect model
// (allow_mutations + allow_network + domain allowlist) on one agent.
import { secret } from "orno";

export const env = ["TEST_PATH", "CI_LOG_URL", "GITHUB_REPO"];
export const secrets = ["GITHUB_TOKEN"];

const MAX_RERUNS = 5;
const MAX_ITERATIONS = 25;
// Run from the root of the checkout that holds the test.
const REPO_ROOT = ".";

export function plan(ctx) {
  const reportPath = `reports/triage-${ctx.env.TEST_PATH.replaceAll("/", "_")}.json`;
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 1, timeout_secs: 1800 },
    mcp_servers: {
      filesystem: {
        transport: "stdio",
        command: ["npx", "@modelcontextprotocol/server-filesystem", REPO_ROOT],
      },
      github: {
        transport: "stdio",
        command: ["npx", "@modelcontextprotocol/server-github"],
        env: { GITHUB_TOKEN: secret("GITHUB_TOKEN") },
      },
    },
    agents: {
      triager: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: `You are a flaky-test triager. Given a failing test path and a CI log,
diagnose the failure and write a triage report. Your working directory
is the root of the checkout that holds the test: read, run and edit it
there, and never clone the repository.

Method:
1. Read the test file and the code it exercises.
2. Run the test locally up to ${MAX_RERUNS} times via Bash to
   confirm flakiness. Note pass/fail ratio.
3. Search the repo's issue tracker for prior reports of the same test
   or similar symptoms via mcp.github.search_issues.
4. If a stack frame or error message references an external doc, fetch
   it via WebFetch.
5. If adding one or two targeted log lines to the test would narrow
   the cause, do so via Edit. Keep edits minimal and reversible.

Each step is one pass, not a loop. You have ${MAX_ITERATIONS} turns in all, so
write the report once the five steps are done, by turn ${MAX_ITERATIONS - 5} at
the latest. If the test never fails locally, report that with
\`confidence: "low"\` rather than digging further.

Produce a triage report as JSON:
  { "root_cause_category": "race|env|ordering|timing|assertion|other",
    "confidence": "high|medium|low",
    "pass_fail_observed": "P/N",
    "reproduction_steps": [ ... ],
    "prior_issues": [ { "url": ..., "relevance": ... } ],
    "suggested_fix": "..." }

When the JSON is final, save it to ${reportPath} using Write.`,
        allowed_tools: [
          "Read",
          "Edit",
          "Write",
          "Bash",
          "WebFetch",
          "mcp.filesystem.*",
          "mcp.github.search_issues",
          "mcp.github.get_issue",
        ],
        policy: {
          max_iterations: MAX_ITERATIONS,
          // Every turn re-sends the history (~20k tokens here), so 25 turns
          // need a few hundred thousand.
          max_total_tokens: 600000,
          max_tool_calls: 80,
          max_subagent_depth: 0,
          allow_mutations: true,
          allow_network: true,
          // These bound the builtins. MCP servers run out of process, so only
          // URLs in their arguments are checked (`orno validate` warns about this).
          allowed_domains: [
            "api.github.com",
            "raw.githubusercontent.com",
            "docs.python.org",
            "doc.rust-lang.org",
          ],
          blocked_domains: [],
          roots: [REPO_ROOT],
          // Bash can reach any host and path, so the domain and root limits do not bind it.
          unconfined_shell: true,
          on_parse_error: "retry_once",
          // Drops the oldest turns once file reads and test output pile up.
          max_message_history_bytes: 100000,
        },
      },
    },
    commands: {
      fetch_ci_log: { argv: ["curl", "-sSL", "--fail"] },
    },
  };
}

export async function run(ctx) {
  const { TEST_PATH, CI_LOG_URL, GITHUB_REPO } = ctx.env;

  const log = await ctx.cmd.fetch_ci_log([CI_LOG_URL]);
  if (!log.ok) throw new Error(`fetching the CI log failed: ${log.stderr}`);

  const report = await ctx.agent.triager(
    `Triage the flaky test \`${TEST_PATH}\` in repo \`${GITHUB_REPO}\`.

The CI log is attached (truncated to the failing run). Follow the method
in your system prompt and save the triage JSON to the reports directory.`,
    { input: log.stdout },
  );
  return report.text;
}
