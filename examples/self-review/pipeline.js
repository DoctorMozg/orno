// Self-review: one bounded, read-only agent reviews a PR diff against a
// trusted rubric, the verdict is saved, and `gh` posts it as a PR comment.
//
// Load this file from a trusted checkout (e.g. master), never from the PR
// head being reviewed. The dogfood workflow does that with two checkouts: a
// trusted clone holds the pipeline and rubric, a separate PR-head clone
// holds the code under review. The orno binary comes from a pinned action
// version, so a malicious PR cannot patch the runtime or this file.
//
// The agent can only `Read`, with mutations and network denied and `roots`
// jailed to the PR head. GH_TOKEN reaches only the `post_comment` command's
// env; no agent output ever reaches it.
//
// Inputs (env, set by the workflow):
//   PR_NUMBER    pull-request number being reviewed
//   PR_REPO      absolute path to the PR-head checkout (`roots` for Read)
//   PR_BASE_SHA  the PR's base commit; the diff is `PR_BASE_SHA...HEAD`
//   GH_REPO      owner/name for `gh pr comment --repo`
// Secrets: OPENROUTER_API_KEY (found by the transport), GH_TOKEN (for `gh`).
import { file, secret } from "orno";

export const env = ["PR_NUMBER", "PR_REPO", "PR_BASE_SHA", "GH_REPO"];
export const secrets = ["OPENROUTER_API_KEY", "GH_TOKEN"];

// Diffs above this many bytes are cut so the prompt fits the token budget,
// which every agent turn re-spends on the full history.
const MAX_DIFF_BYTES = "60000";

// Inputs reach the script as positional args, never spliced into it.
// Generated files stay in the file list but out of the capped diff body.
const COLLECT_DIFF = `set -eu
diff=$(git -C "$1" diff --unified=3 "$2...HEAD" -- . \\
  ':(exclude)Cargo.lock' ':(exclude)*.ndjson')
total=$(printf '%s' "$diff" | wc -c)
if [ "$total" -le "$3" ]; then
  printf '%s\\n' "$diff"
else
  printf '%s' "$diff" | head -c "$3"
  printf '\\n[diff truncated: first %s of %s bytes shown]\\n' "$3" "$total"
fi`;

export function plan(ctx) {
  const { PR_REPO } = ctx.env;
  // The rubric sits next to this file, so it comes from the trusted checkout.
  const rubric = file("guidelines.md");
  return {
    budget: { max_agent_calls: 1, max_cmd_calls: 4, timeout_secs: 1800 },
    agents: {
      reviewer: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: `You are a senior code reviewer. Follow the rubric below exactly. The
user message contains the list of changed files and the unified diff.
Apply the rubric, write the markdown report, and end with a single
\`VERDICT: PASS\` or \`VERDICT: FAIL\` line -- nothing after it.

You may call \`Read\` on any file under ${PR_REPO} to confirm a
finding (e.g. read 30 lines around a flagged hunk). Never browse
beyond what the diff touches. Network and filesystem mutations are
denied at the policy level -- your tool surface is \`Read\` only.

If the diff ends with a \`[diff truncated: ...]\` line, review the part
shown, \`Read\` the most important files from the list that it leaves
out, and state in the report that the review is partial.

Be concise. Skip files with no issues. Do not invent context the
diff does not show.

## Review rubric (FOLLOW EXACTLY)

${rubric}`,
        allowed_tools: ["Read"],
        policy: {
          max_iterations: 30,
          max_total_tokens: 200000,
          max_tool_calls: 60,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          roots: [PR_REPO],
          on_parse_error: "retry_once",
          // About 40k tokens of tool history per request, on top of the diff in
          // the prompt, so 30 iterations of re-sent history stay inside the
          // token budget.
          max_message_history_bytes: 150000,
        },
      },
    },
    commands: {
      collect_diff: { argv: ["sh", "-c", COLLECT_DIFF, "collect_diff"] },
      collect_files: { argv: ["git", "-C"] },
      // The agent's output arrives on stdin, so no shell expansion runs over it.
      save_verdict: { argv: ["sh", "-c", 'cat > "$1"', "save_verdict"] },
      // The command env is cleared, so GH_TOKEN is delivered explicitly here.
      post_comment: {
        argv: ["gh", "pr", "comment"],
        env: { GH_TOKEN: secret("GH_TOKEN") },
      },
    },
  };
}

export async function run(ctx) {
  const { PR_NUMBER, PR_REPO, PR_BASE_SHA, GH_REPO } = ctx.env;
  const verdictPath = `${PR_REPO}/.orno-self-review.md`;

  const [diff, files] = await Promise.all([
    ctx.cmd.collect_diff([PR_REPO, PR_BASE_SHA, MAX_DIFF_BYTES]),
    ctx.cmd.collect_files([PR_REPO, "diff", "--name-status", `${PR_BASE_SHA}...HEAD`]),
  ]);
  for (const step of [diff, files]) {
    if (!step.ok) throw new Error(`collecting the diff failed: ${step.stderr}`);
  }

  const review = await ctx.agent.reviewer(
    `Review the change against the rubric in your system prompt.

Reply with the report as your final assistant message -- no extra text.
The last line must be \`VERDICT: PASS\` or \`VERDICT: FAIL\`.`,
    { input: { files_changed: files.stdout, diff: diff.stdout } },
  );

  const saved = await ctx.cmd.save_verdict([verdictPath], { stdin: review.text });
  if (!saved.ok) throw new Error(`saving the verdict failed: ${saved.stderr}`);

  const posted = await ctx.cmd.post_comment([
    PR_NUMBER,
    "--repo",
    GH_REPO,
    "--body-file",
    verdictPath,
  ]);
  if (!posted.ok) throw new Error(`posting the comment failed: ${posted.stderr}`);
  return review.text;
}
