// Commit digest that exercises every builtin tool handler once: Bash, Read,
// WebFetch, Edit, Write and a subagent. Commands gather the evidence, the
// status writer turns it into a digest, and a second agent plans next steps.
import { file } from "orno";

const LOG_DEPTH = 10;
const OUTPUT_DIR = "target/orno-digest";
const DIGEST_PATH = `${OUTPUT_DIR}/digest.md`;
const TRACKER_PATH = `${OUTPUT_DIR}/tracker.md`;
const NEXT_STEPS_PATH = `${OUTPUT_DIR}/next-steps.md`;

const MODEL = { provider: "openrouter" };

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

export function plan() {
  return {
    budget: { max_agent_calls: 3, max_cmd_calls: 5, timeout_secs: 1800 },
    agents: {
      status_writer: {
        ...MODEL,
        model: "anthropic/claude-sonnet-4.5",
        system: prompt("prompts/status-writer.md", {
          DIGEST_PATH,
          TRACKER_PATH,
        }),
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
        system: prompt("prompts/contributor-vibes.md"),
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
        system: prompt("prompts/next-steps.md"),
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
    prompt("prompts/task.md", { DATE: date.trim(), DIGEST_PATH, TRACKER_PATH }),
    { input: { recent_commits: commits, working_tree: tree } },
  );

  const steps = await ctx.agent.next_steps("List the three next steps.", {
    input: digest.text,
  });
  await must(ctx.cmd.write_next_steps([], { stdin: steps.text }));
  return steps.text;
}
