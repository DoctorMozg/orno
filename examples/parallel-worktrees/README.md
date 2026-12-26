# `parallel-worktrees`: coders in parallel, merged into one branch

Three coder agents each work on their own task in their own git worktree, at the same time. When they finish, orno merges the three branches into one integration branch and runs a check after every merge. Your checkout is never touched.

```
            ctx.worktree.create x3
 checkout ──┬── orno/<run>/glossary ──── coder ──┐
 (HEAD)     ├── orno/<run>/layout ────── coder ──┼── ctx.merge ──> orno/integrate-<run>
            └── orno/<run>/contributing  coder ──┘     (verify after each)
```

## Surface exercised

- A `git` block in `plan()`: `repo`, `max_worktrees` and `merge_into`. Without it the script has no `ctx.worktree` and no `ctx.merge`.
- `ctx.worktree.create({ name })` inside `Promise.all`, one worktree per task.
- `{ workspace }` on an agent call. The agent's file tools work in that worktree, so two agents never see each other's files.
- `ctx.merge({ into, branches, verify })`. Each branch is merged in order. After each merge the `verify` command runs in the merged tree, and a failure undoes that merge.
- A coder with `Read`, `Write` and `Edit` only. No `Bash`.

## What is created where

Worktrees live inside the repository's git directory, so they never show up in `git status`:

```
.git/orno-worktrees/<run_id>/glossary/
.git/orno-worktrees/<run_id>/layout/
.git/orno-worktrees/<run_id>/contributing/
```

Each one is on its own branch, `orno/<run_id>/<name>`, cut from `HEAD` when the call ran. The merges happen in a separate staging worktree, not in your checkout. The only thing left in your repository afterwards is the branch `orno/integrate-<run_id>`.

## Cleanup

- A run that finishes ok removes every worktree and `orno/<run_id>/<name>` branch whose work is safe elsewhere: merged into `into`, or never changed. A worktree with uncommitted changes, or a branch with commits no other branch has, stays.
- A run that fails keeps them all, so you can look at what the agents did.

Either way, the `run_finished` event lists the paths that stayed in `kept_worktrees`.

The script throws when any branch is not `merged`, so the run fails and CI goes red. The error message carries the per-branch results. Each result has a `status`: `merged`, `conflict` or `verify_failed`. A conflict or a failed check does not stop the queue, so the other branches still land in `into`.

## Inputs

None. The tasks are a constant at the top of `pipeline.js`. Live runs need `OPENROUTER_API_KEY` in the environment.

The `verify` command is `git diff --check HEAD^ HEAD`, which fails on whitespace errors in what a merge added. Replace its `argv` with your test command, for example `["cargo", "test", "--quiet"]`.

## Run it

Run from the root of a git repository, with a clean enough tree that `HEAD` is the commit you want to branch from:

```bash
export OPENROUTER_API_KEY=sk-or-v1-...
orno run /path/to/orno/examples/parallel-worktrees/pipeline.js
```

`git.repo` is `.`, so the repository is the directory you run from, not the one the pipeline lives in.

The last `run_finished` event carries the output: `into`, `head_sha` and one result per branch, with the coder's one-line summary.

## Look at the result and push it

```bash
git log --oneline --graph orno/integrate-<run_id>
git diff HEAD...orno/integrate-<run_id>
git push origin orno/integrate-<run_id>
```

The run id is in the `run_started` event and in the output's `into`. orno never pushes and never opens a pull request.

## Run without a key

The integration test `crates/orno-cli/tests/integration/worktree.rs` runs this exact file against a scratch repository with a scripted model that writes one file per task. It needs a build with `--features test-transport`:

```bash
cargo test -p orno --features test-transport --test integration worktree::parallel_worktrees_example
```

To check the pipeline without running it:

```bash
orno validate examples/parallel-worktrees/pipeline.js
orno plan examples/parallel-worktrees/pipeline.js
```
