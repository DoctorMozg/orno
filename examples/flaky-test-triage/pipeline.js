// Single-agent flaky-test triager with a broad tool surface: filesystem
// reads and edits, local test runs through Bash, GitHub search over MCP,
// and WebFetch limited to an allowlist. Shows the full effect model
// (allow_mutations + allow_network + domain allowlist) on one agent.
import { file, secret } from "orno";

export const env = ["TEST_PATH", "CI_LOG_URL", "GITHUB_REPO"];
export const secrets = ["GITHUB_TOKEN"];

const MAX_RERUNS = 5;
const MAX_ITERATIONS = 25;
// Run from the root of the checkout that holds the test.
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
        system: prompt("prompts/system.md", {
          MAX_RERUNS,
          MAX_ITERATIONS,
          REPORT_BY: MAX_ITERATIONS - 5,
          REPORT_PATH: reportPath,
        }),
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
    prompt("prompts/task.md", { TEST_PATH, GITHUB_REPO }),
    { input: log.stdout },
  );
  return report.text;
}
