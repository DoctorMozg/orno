// Release notes in three steps: a command collects the commit range, a
// networked enricher fetches PR metadata, and a mutating synthesizer writes
// the notes for the new tag. Each agent gets only the tools its step needs.
import { file } from "orno";

export const env = ["PREV_TAG", "CURR_TAG", "GITHUB_REPO"];

const OUTPUT_DIR = "target/orno-release-notes";
const outputPath = (tag) => `${OUTPUT_DIR}/${tag}.md`;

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
  const { CURR_TAG, GITHUB_REPO } = ctx.env;
  return {
    budget: { max_agent_calls: 2, max_cmd_calls: 2, timeout_secs: 1800 },
    agents: {
      issue_enricher: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: prompt("prompts/enricher.md", { GITHUB_REPO }),
        allowed_tools: ["WebFetch"],
        policy: {
          max_iterations: 30,
          max_total_tokens: 80000,
          max_tool_calls: 150,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: true,
          allowed_domains: ["api.github.com"],
          on_parse_error: "retry_once",
        },
      },
      notes_synthesizer: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: prompt("prompts/synthesizer.md", {
          CURR_TAG,
          OUTPUT_PATH: outputPath(CURR_TAG),
        }),
        allowed_tools: ["Read", "Write"],
        policy: {
          max_iterations: 6,
          max_total_tokens: 40000,
          max_tool_calls: 10,
          max_subagent_depth: 0,
          allow_mutations: true,
          allow_network: false,
          roots: ["."],
          on_parse_error: "fail",
        },
      },
    },
    commands: {
      collect_commits: {
        // Merge commits stay in: their subjects carry the PR numbers.
        argv: ["git", "log", "--pretty=format:%h %s"],
      },
      tag_date: { argv: ["git", "log", "-1", "--format=%cs"] },
    },
  };
}

export async function run(ctx) {
  const { PREV_TAG, CURR_TAG, GITHUB_REPO } = ctx.env;

  const [log, date] = await Promise.all([
    ctx.cmd.collect_commits([`${PREV_TAG}..${CURR_TAG}`]),
    ctx.cmd.tag_date([CURR_TAG]),
  ]);
  for (const step of [log, date]) {
    if (!step.ok) throw new Error(`git log failed: ${step.stderr}`);
  }

  const enriched = await ctx.agent.issue_enricher(
    prompt("prompts/enrich-task.md", { GITHUB_REPO, PREV_TAG, CURR_TAG }),
    { input: log.stdout },
  );

  const notes = await ctx.agent.notes_synthesizer(
    prompt("prompts/notes-task.md", {
      CURR_TAG,
      DATE: date.stdout.trim(),
      OUTPUT_PATH: outputPath(CURR_TAG),
    }),
    { input: enriched.text },
  );
  return notes.text;
}
