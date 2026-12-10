// A declared command offered to an agent as the tool `cmd.git_log`. The command
// runs in a read-only, offline sandbox, so `effect: "read_only"` holds and the
// agent needs neither `allow_mutations` nor `allow_network`.
// Run from the root of a git checkout; `.` is mounted read-only for `git`. A linked
// worktree keeps its git directory outside `.`, so `git log` fails there.
export function plan() {
  return {
    budget: { max_agent_calls: 1, timeout_secs: 300 },
    commands: {
      git_log: {
        argv: ["git", "log", "--oneline", "--no-decorate", "-n", "20"],
        timeout_secs: 30,
        sandbox: { ro: ["."], network: false },
        tool: {
          description:
            "Recent commits of this repository, newest first, one per line. " +
            "Optional args are extra `git log` arguments, such as a path to limit the history to.",
          effect: "read_only",
          allow_args: true,
        },
      },
    },
    agents: {
      historian: {
        model: "openai/gpt-5",
        provider: "openrouter",
        system:
          "You summarize a repository's recent history. Read it with cmd_git_log; never guess commits.",
        allowed_tools: ["cmd.git_log"],
        policy: {
          max_iterations: 4,
          max_total_tokens: 20000,
          max_tool_calls: 3,
          max_subagent_depth: 0,
          allow_mutations: false,
          allow_network: false,
          on_parse_error: "retry_once",
        },
      },
    },
  };
}

export async function run(ctx) {
  const reply = await ctx.agent.historian(
    "Summarize the last 20 commits in three to five bullets, grouped by theme.",
  );
  return { summary: reply.text, tokens: reply.usage };
}
