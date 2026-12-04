// Release notes in three steps: a command collects the commit range, a
// networked enricher fetches PR metadata, and a mutating synthesizer writes
// the notes for the new tag. Each agent gets only the tools its step needs.
export const env = ["PREV_TAG", "CURR_TAG", "GITHUB_REPO"];

const OUTPUT_DIR = "target/orno-release-notes";

export function plan(ctx) {
  const { CURR_TAG, GITHUB_REPO } = ctx.env;
  const outputPath = `${OUTPUT_DIR}/${CURR_TAG}.md`;
  return {
    budget: { max_agent_calls: 2, max_cmd_calls: 2, timeout_secs: 1800 },
    agents: {
      issue_enricher: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: `You are an issue enricher. You receive a raw git log and produce a
structured list of merged PRs.

Method:
1. Extract every PR number from the log (patterns: \`#NNNN\`, \`(#NNNN)\`,
   trailing \`Merge pull request #NNNN\`).
2. For each unique PR number, fetch
   https://api.github.com/repos/${GITHUB_REPO}/pulls/NNNN via WebFetch.
3. Emit a single JSON array of
     { pr_number, title, author, labels, merged_at }.

Do not categorize or comment. The next stage handles that.`,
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
        system: `You are a release-notes synthesizer. You receive an enriched PR list
and produce a user-facing changelog.

Format:
  ## ${CURR_TAG} ({date})

  ### Features
  - <title> (#NNNN, @author)

  ### Fixes
  - ...

  ### Breaking changes
  - ...

  ### Internal
  - ...

Categorize by the PR's labels when present (\`feat\`/\`feature\` -> Features,
\`fix\`/\`bug\` -> Fixes, \`breaking\` -> Breaking changes, else Internal).
Preserve author attribution. Use a factual tone. Skip empty sections.

When the markdown is final, write it to ${outputPath} using Write.`,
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
    `Enrich the git log for repo ${GITHUB_REPO}, range ${PREV_TAG}..${CURR_TAG}.
Follow the method in your system prompt and return the JSON array.`,
    { input: log.stdout },
  );

  const notes = await ctx.agent.notes_synthesizer(
    `Version: ${CURR_TAG}
Date: ${date.stdout.trim()}
Produce the changelog in the format defined in your system prompt and
write it to ${OUTPUT_DIR}/${CURR_TAG}.md.`,
    { input: enriched.text },
  );
  return notes.text;
}
