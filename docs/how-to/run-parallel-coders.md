# How to run parallel coders

Say you have several coding tasks and one repository. Give each task to its own agent in its own git worktree, let them work at the same time, then land their branches through the merge queue with your test command as the gate. Your checkout is never touched.

```
            ctx.worktree.create x3
 checkout ──┬── orno/<run>/parser ──── coder ──┐
 (HEAD)     ├── orno/<run>/lexer ───── coder ──┼── ctx.merge ──> orno/integrate-<run>
            └── orno/<run>/docs ────── coder ──┘     (tests after each merge)
```

## The pipeline

This is a complete pipeline. Run it from the root of a git repository with `orno run pipeline.js`.

```js
const TASKS = [
  { name: "parser", prompt: "Fix the failing tests in src/parser.rs." },
  { name: "lexer", prompt: "Make the lexer reject unterminated strings." },
  { name: "docs", prompt: "Document the CLI flags in docs/cli.md." },
];
const MAX_FIXES = 2;

const policy = {
  max_iterations: 25,
  max_total_tokens: 150000,
  max_tool_calls: 40,
  max_subagent_depth: 0,
  allow_mutations: true,
  allow_network: false,
  roots: ["."], // a worktree replaces this root for each call
  on_parse_error: "retry_once",
};

export function plan() {
  return {
    budget: { max_agent_calls: TASKS.length * (1 + MAX_FIXES), timeout_secs: 3600 },
    git: { repo: ".", max_worktrees: TASKS.length, merge_into: ["orno/*"] },
    agents: {
      coder: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: "You are a coding agent. Make the change you are asked for with the file tools, then stop.",
        allowed_tools: ["Read", "Write", "Edit"],
        policy,
      },
      fixer: {
        model: "anthropic/claude-sonnet-4.5",
        provider: "openrouter",
        system: "A merge left conflict markers (<<<<<<<, =======, >>>>>>>) in this tree. Resolve each one so both changes survive, and leave no markers.",
        allowed_tools: ["Read", "Write", "Edit", "Grep"],
        policy,
      },
    },
    commands: {
      git: { argv: ["git"] },
      tests: { argv: ["cargo", "test", "--quiet"], timeout_secs: 900 },
    },
  };
}

export async function run(ctx) {
  const into = `orno/integrate-${ctx.run.id}`;
  const trees = await Promise.all(TASKS.map((t) => ctx.worktree.create({ name: t.name })));
  await Promise.all(TASKS.map((t, i) => ctx.agent.coder(t.prompt, { workspace: trees[i] })));

  let queue = trees;
  for (let fix = 0; ; fix++) {
    const merged = await ctx.merge({ into, branches: queue, verify: "tests" });
    const open = merged.results.filter((r) => r.status !== "merged");
    if (open.length === 0) return { into, head_sha: merged.head_sha };

    const conflicts = open.filter((r) => r.status === "conflict");
    if (conflicts.length < open.length || fix === MAX_FIXES) {
      throw new Error(`not merged into ${into}: ${JSON.stringify(open)}`);
    }
    queue = trees.filter((t) => conflicts.some((r) => r.name === t.name));
    // Bring `into` into each conflicting branch so the markers appear there.
    await Promise.all(queue.map((t) => ctx.cmd.git(["merge", into], { workspace: t })));
    await Promise.all(queue.map((t) => ctx.agent.fixer("Resolve the conflicts.", { workspace: t })));
  }
}
```

Replace the tasks, the `tests` argv and the model with your own.

What the pieces do:

- **`git`** opts the run in. `max_worktrees` bounds how many worktrees the script may create, and `merge_into` lists the only branches `ctx.merge` may move. `orno/*` does not match `orno/<run>/<name>`, so the merge can never advance a coder's own branch. See [`git`](../reference/pipeline-js.md#git).
- **`ctx.worktree.create`** makes a checkout under `.git/orno-worktrees/<run id>/<name>` on the branch `orno/<run id>/<name>`, cut from `HEAD`. Nothing shows in `git status`.
- **`{ workspace }`** points a call at a worktree. The coder's `roots[0]` becomes that directory, so its file tools work there and two coders never see each other's files. A coder with `Bash` would start there too. See [`workspace`](../reference/pipeline-js.md#workspace).
- **`ctx.merge`** commits any uncommitted changes in each worktree (as `orno: <name>`, so a coder need not run `git commit`), then merges the branches in order into `into`, in a staging worktree. After each merge it runs `tests` there. A failure undoes that merge.

Each result is `merged`, `conflict` or `verify_failed`. One bad branch does not stop the queue: the others still land.

```json
{
  "into": "orno/integrate-run_01M9...",
  "head_sha": "857b5bb...",
  "results": [
    { "name": "parser", "status": "merged", "sha": "443c577..." },
    { "name": "lexer", "status": "conflict", "stderr_tail": "CONFLICT (content): Merge conflict in src/lexer.rs ..." },
    { "name": "docs", "status": "verify_failed", "stderr_tail": "test result: FAILED. 41 passed; 1 failed" }
  ]
}
```

## Use your test command as the gate

`verify` names a command from `commands`. It runs with its declared `argv` and nothing appended, in the staging worktree, so it tests the merge and not the branch alone. It does not count against `max_cmd_calls`.

A first-time build runs from scratch, because the staging worktree is new for each run. Later merges in the same run reuse it, and so reuse build output that `.gitignore` covers. orno cleans only untracked files that are not ignored, so one branch's stray files cannot hide a failure in the next.

Leave `verify` out and merges are only checked by git, which means a clean merge of two branches that break each other lands.

## Handle conflicts

The pipeline above hands each conflicting branch to the `fixer` agent and merges again. It works in three moves:

1. `git merge <into>`, run as a command in the conflicting worktree, brings the integration branch into it. The command exits non-zero on the conflict, and `ctx.cmd` still resolves with `ok: false`, so the script carries on with the markers now in the worktree's files.
2. Then the fixer edits them. Pass `r.stderr_tail` as `input` if it needs to know which files.
3. `ctx.merge` runs again on just those worktrees. It commits the fixer's edits, which also concludes the half-finished merge, then merges the branch into `into`.

Two fixes can conflict with each other, so the loop repeats up to `MAX_FIXES` times and then fails the run. `verify_failed` is not handed to the fixer here: it needs to run the tests, which means giving it a `Bash` under a [sandbox](../reference/pipeline-js.md#sandbox). Add that only when you want it.

orno commits whatever is in the tree, markers included. A fixer that leaves one behind gets caught by `verify`, not by orno.

## Inspect what is left

A run that succeeds removes every worktree, except one with uncommitted changes or commits that no other branch has. A run that fails keeps all of them. The paths are in `run_finished`:

```bash
jq -r 'select(.event.type == "run_finished") | .event.kept_worktrees[]?' events.ndjson
```

```bash
git worktree list
git -C <path> status
git -C <path> log --oneline -5
```

Remove one when you are done:

```bash
git worktree remove --force <path>
git branch -D orno/<run id>/<name>
```

A failed run keeps its worktrees so that `orno run --resume` can go on in them. See [Record and replay](../tutorials/record-replay.md).

## Look at the result and push it

The only thing a successful run leaves in your repository is the integration branch. Read it, then push it yourself:

```bash
git log --oneline --graph orno/integrate-<run id>
git diff HEAD...orno/integrate-<run id>
git push origin orno/integrate-<run id>
```

The run id is in `run_started` and in the output's `into`. orno never pushes and never opens a pull request.

## Problems

| What you see                                                      | Cause and fix                                                                                  |
| ----------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `the run needs a git repository it cannot find`                   | `git.repo` is not inside a git work tree. Run from the repository, or change `repo`.          |
| `merge target ... matches no git.merge_into glob`                 | `into` is outside the globs, or has a `/` beyond the one `orno/*` allows.                      |
| `merge target ... is checked out at ...`                          | `into` is checked out in a worktree, yours included. Use a new branch name.                    |
| `git has no identity to commit with`                              | Set `user.name` and `user.email` with `git config`.                                            |
| `run_finished.error.budget_kind: "worktrees"`                     | More `ctx.worktree.create` calls than `max_worktrees`. A call that failed counts too.          |
| `` `merge` names `ctx.merge` once `git` is declared ``            | An agent or command is called `worktree` or `merge`. Rename it.                                |

## See also

- [Pipeline JS › Worktrees](../reference/pipeline-js.md#worktrees) and [Merge queue](../reference/pipeline-js.md#merge-queue): every option, result and error.
- [Events › Git events](../reference/events.md#git-events): `worktree_created` and `merge_step`.
- [`examples/parallel-worktrees`](../../examples/parallel-worktrees/README.md): the same flow with a smaller verify command and a scripted-model test.
- [Security](../security.md): what an agent with `Bash` can reach, before you give a coder one.
