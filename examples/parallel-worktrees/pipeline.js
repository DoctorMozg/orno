// Parallel coders: one worktree per task, one agent per worktree, then every
// branch merged into a single integration branch. The checkout you run this
// from is never touched.
import { file } from "orno";

// Constants so the example runs as-is; swap in your own tasks.
const TASKS = [
  {
    name: "glossary",
    prompt: "Create docs/notes/glossary.md with a short glossary of five terms this repository uses.",
  },
  {
    name: "layout",
    prompt: "Create docs/notes/layout.md describing the top-level directories in two lines each.",
  },
  {
    name: "contributing",
    prompt: "Create docs/notes/contributing.md with a five-step checklist for sending a change.",
  },
];

export function plan() {
  return {
    budget: { max_agent_calls: TASKS.length, timeout_secs: 1800 },
    git: {
      repo: ".",
      max_worktrees: TASKS.length,
      merge_into: ["orno/*"],
    },
    agents: {
      coder: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: file("prompts/system.md").trimEnd(),
        allowed_tools: ["Read", "Write", "Edit"],
        policy: {
          max_iterations: 20,
          max_total_tokens: 150000,
          max_tool_calls: 30,
          max_subagent_depth: 0,
          allow_mutations: true,
          allow_network: false,
          // A worktree call swaps this root for the worktree's own path.
          roots: ["."],
          on_parse_error: "retry_once",
        },
      },
    },
    commands: {
      // Replace with your test command. This one rejects whitespace errors in
      // what the merge added, which is cheap and works in any repository.
      verify: { argv: ["git", "diff", "--check", "HEAD^", "HEAD"], timeout_secs: 300 },
    },
  };
}

export async function run(ctx) {
  const worktrees = await Promise.all(
    TASKS.map((task) => ctx.worktree.create({ name: task.name })),
  );

  const replies = await Promise.all(
    TASKS.map((task, i) => ctx.agent.coder(task.prompt, { workspace: worktrees[i] })),
  );

  const merged = await ctx.merge({
    into: `orno/integrate-${ctx.run.id}`,
    branches: worktrees,
    verify: "verify",
  });

  const results = merged.results.map((r, i) => ({
    ...r,
    summary: replies[i].text,
  }));

  // Fail the run so CI goes red when a branch did not land; its worktree is
  // kept either way, because it holds commits no other branch has.
  const unmerged = results.filter((r) => r.status !== "merged");
  if (unmerged.length > 0) {
    const names = unmerged.map((r) => `${r.name} (${r.status})`).join(", ");
    throw new Error(`not merged into ${merged.into}: ${names}\n${JSON.stringify(results, null, 2)}`);
  }
  return { into: merged.into, head_sha: merged.head_sha, results };
}
