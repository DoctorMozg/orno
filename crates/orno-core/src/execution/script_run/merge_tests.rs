//! `ctx.merge` through the runner, against real git in a scratch repository.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use rstest::rstest;
use serde_json::{Value, json};

use super::tests::{
    FakeTransport, Finished, GenericOnlyShell, Script, TapeSetup, run_script_with, script,
    spec_json, without_kept_worktrees,
};
use super::worktree_tests::Fixture;
use super::*;
use crate::error::NodeError;
use crate::node::{NodeExecutor, NodeRequest, NodeResponse, ShellNodeRequest, ShellOutput};
use crate::sandbox::probe_test::{Probe, with_heartbeat};
use crate::util::git::test_repo;

/// Helpers every script gets: `put` writes a file inside a worktree through
/// a command bound to it.
const PRELUDE: &str = r#"
const mk = (name, base) => ctx.worktree.create({ name, base });
const put = (w, file, text) => ctx.cmd.sh([`echo ${text} > ${file}`], { workspace: w });
const into = "orno/integrate";
"#;

fn merge_script(body: &str) -> Script {
    merge_script_with_check(body, None)
}

fn merge_script_with_check(body: &str, check: Option<Value>) -> Script {
    let mut spec = spec_json(&json!({
        "max_agent_calls": 1, "max_cmd_calls": 32, "timeout_secs": 60
    }));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 8, "merge_into": ["orno/*"] });
    spec["commands"]["git"] = json!({ "argv": ["git"] });
    spec["commands"]["sh"] = json!({ "argv": ["sh", "-c"] });
    // Fails on any merged tree that holds a file named BAD.
    spec["commands"]["check"] =
        check.unwrap_or_else(|| json!({ "argv": ["sh", "-c", "test ! -e BAD"] }));
    // Notes where the target stood while verify ran.
    spec["commands"]["seen"] = json!({ "argv": ["sh", "-c",
        "if git show-ref --verify --quiet refs/heads/orno/integrate; then git rev-parse refs/heads/orno/integrate; else echo absent; fi >> \"$(git rev-parse --git-common-dir)/seen\""] });
    // Passes, but rewrites a tracked file of the merged tree.
    spec["commands"]["dirty"] = json!({ "argv": ["sh", "-c", "echo junk >> a.txt"] });
    script(&spec, &format!("{PRELUDE}\n{body}"))
}

async fn run(fx: &Fixture, s: &Script) -> Finished {
    let setup = TapeSetup {
        repo: Some(fx.path()),
        ..TapeSetup::default()
    };
    run_script_with(s, FakeTransport::echo(), 4, setup).await
}

fn output(done: &Finished) -> Value {
    assert!(done.outcome.ok, "{:?}", done.outcome);
    done.outcome.output.clone().expect("output")
}

fn steps(done: &Finished) -> Vec<Value> {
    done.events
        .iter()
        .map(|e| e["event"].clone())
        .filter(|e| e["type"] == "merge_step")
        .collect()
}

fn statuses(result: &Value) -> Vec<(String, String)> {
    result["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|r| {
            (
                r["name"].as_str().expect("name").to_string(),
                r["status"].as_str().expect("status").to_string(),
            )
        })
        .collect()
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
        .collect()
}

/// The checkout state a merge must leave alone.
fn checkout_state(fx: &Fixture) -> [String; 3] {
    [
        fx.git(&["rev-parse", "HEAD"]),
        fx.git(&["branch", "--show-current"]),
        fx.git(&["status", "--porcelain"]),
    ]
}

fn files_in(fx: &Fixture, rev: &str) -> Vec<String> {
    fx.git(&["ls-tree", "--name-only", rev])
        .lines()
        .map(str::to_string)
        .collect()
}

fn staging_dirs(fx: &Fixture) -> Vec<PathBuf> {
    std::fs::read_dir(fx.run_dir())
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name()
                        .is_some_and(|n| n.to_string_lossy().starts_with(".merge-"))
                })
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn disjoint_worktrees_merge_into_a_new_branch_and_the_checkout_is_untouched() {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "second base"]);
    let second_base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let before = checkout_state(&fx);
    assert_ne!(base, before[0]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); const b = await mk("b", {second_base});
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           return {{ a, res: await ctx.merge({{ into, branches: [a, b], verify: "seen" }}) }};"#,
        base = json!(base),
        second_base = json!(second_base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    let res = &out["res"];
    assert_eq!(statuses(res), pairs(&[("a", "merged"), ("b", "merged")]));
    let tip = fx.git(&["rev-parse", "orno/integrate"]);
    let first_tip = fx.git(&["rev-parse", "orno/integrate^1"]);
    assert_eq!(res["results"][0]["sha"], first_tip);
    assert_eq!(res["head_sha"], json!(tip));
    assert_eq!(res["results"][1]["sha"], json!(tip));
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fb.txt".to_string()));
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1^1"]),
        base,
        "a new target starts at the first worktree's base"
    );
    assert_eq!(checkout_state(&fx), before);
    assert!(!files_in(&fx, "HEAD").contains(&"fa.txt".to_string()));
    let events = steps(&done);
    let [first, second] = events.as_slice() else {
        panic!("expected two ordered merge steps: {events:?}");
    };
    assert_eq!(first["branch"], "a");
    assert_eq!(first["status"], "merged");
    assert_eq!(first["sha"], first_tip);
    assert_eq!(second["branch"], "b");
    assert_eq!(second["status"], "merged");
    assert_eq!(second["sha"], tip);
    assert_eq!(fx.git(&["show", &format!("{first_tip}:fa.txt")]), "A");
    assert!(!files_in(&fx, &first_tip).contains(&"fb.txt".to_string()));
    let seen = std::fs::read_to_string(fx.path().join(".git/seen")).expect("both verifiers ran");
    assert_eq!(
        seen,
        format!("absent\n{first_tip}\n"),
        "the second verifier must see the first published tip"
    );
}

#[tokio::test]
async fn a_good_run_removes_staging_but_keeps_the_target_branch() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert!(done.outcome.kept_worktrees.is_empty());
    assert!(!fx.run_dir().exists());
    assert_eq!(
        fx.git(&["branch", "--list", "orno/integrate"]).trim(),
        "orno/integrate"
    );
    assert_eq!(fx.git(&["branch", "--list", "orno/run_test/*"]), "");
    assert_eq!(
        fx.git(&["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1
    );
}

#[tokio::test]
async fn a_conflict_aborts_that_branch_and_the_queue_goes_on() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b"); const c = await mk("c");
           await put(a, "a.txt", "from-a"); await put(b, "a.txt", "from-b"); await put(c, "fc.txt", "C");
           await ctx.merge({ into, branches: [a, b, c] });
           throw new Error("keep the run's directories");"#,
    );

    let done = run(&fx, &s).await;

    let seen: Vec<_> = steps(&done)
        .iter()
        .map(|e| {
            (
                e["branch"].as_str().expect("branch").to_string(),
                e["status"].as_str().expect("status").to_string(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        pairs(&[("a", "merged"), ("b", "conflict"), ("c", "merged")])
    );
    let conflict = &steps(&done)[1];
    assert!(
        conflict["stderr_tail"]
            .as_str()
            .expect("tail")
            .contains("CONFLICT"),
        "{conflict}"
    );
    assert!(conflict.get("sha").is_none());

    let staging = staging_dirs(&fx);
    assert_eq!(staging.len(), 1, "one staging worktree per target");
    assert!(
        done.outcome
            .kept_worktrees
            .contains(&staging[0].to_string_lossy().into_owned())
    );
    assert_eq!(test_repo::git(&staging[0], &["status", "--porcelain"]), "");
    let merge_head = test_repo::git(&staging[0], &["rev-parse", "--git-path", "MERGE_HEAD"]);
    assert!(!staging[0].join(&merge_head).exists() && !Path::new(&merge_head).exists());
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fc.txt".to_string()));
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "from-a");
}

#[tokio::test]
async fn a_failed_verify_undoes_that_merge_and_later_branches_still_merge() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b"); const c = await mk("c");
           await put(a, "fa.txt", "A"); await put(b, "BAD", "B"); await put(c, "fc.txt", "C");
           return await ctx.merge({ into, branches: [a, b, c], verify: "check" });"#,
    );

    let done = run(&fx, &s).await;

    let res = output(&done);
    assert_eq!(
        statuses(&res),
        pairs(&[("a", "merged"), ("b", "verify_failed"), ("c", "merged")])
    );
    assert!(res["results"][1].get("sha").is_none());
    assert!(res["results"][1].get("stderr_tail").is_some());
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1"]),
        res["results"][0]["sha"].as_str().expect("sha"),
        "c's merge sits right on a's, as if b never happened"
    );
    let files = files_in(&fx, "orno/integrate");
    assert!(!files.contains(&"BAD".to_string()));
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fc.txt".to_string()));
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    let events = steps(&done);
    let [_, _, third] = events.as_slice() else {
        panic!("expected three merge steps: {events:?}");
    };
    assert_eq!(third["branch"], "c");
    assert_eq!(third["status"], "merged");
    assert_eq!(third["sha"], published);
    assert_eq!(res["results"][2]["sha"], published);
    assert_eq!(res["head_sha"], published);
}

#[tokio::test]
async fn a_symbolic_base_still_undoes_a_failed_verify_before_the_target_exists() {
    let fx = Fixture::new();
    let original_base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "BAD", "A"); await put(b, "fb.txt", "B");
           const res = await ctx.merge({
             into, verify: "check",
             branches: [{ ...a, base_sha: "HEAD" }, { ...b, base_sha: "HEAD" }],
           });
           return { base: a.base_sha, res };"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["base"], original_base);
    let res = &out["res"];
    assert_eq!(
        statuses(res),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let files = files_in(&fx, "refs/heads/orno/integrate");
    assert!(
        !files.contains(&"BAD".to_string()),
        "the unverified merge was published: {files:?}"
    );
    assert!(files.contains(&"fb.txt".to_string()), "{files:?}");
    assert_eq!(
        fx.git(&["rev-parse", "refs/heads/orno/integrate^1"]),
        original_base,
        "b's merge sits on the original base, as if a never happened"
    );
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(res["head_sha"], published);
    assert_eq!(res["results"][1]["sha"], published);
    let events = steps(&done);
    let [_, second] = events.as_slice() else {
        panic!("expected two merge steps: {events:?}");
    };
    assert_eq!(second["branch"], "b");
    assert_eq!(second["sha"], published);
    // A symbolic base must be resolved once, not echoed back where a commit id belongs.
    assert_ne!(res["head_sha"], "HEAD");
}

#[rstest]
#[case::first_branch(r#"{ ...a, base_sha: "no-such-rev" }, b"#, "first", "no-such-rev")]
#[case::second_branch(r#"a, { ...b, base_sha: "no-such-rev" }"#, "second", "no-such-rev")]
#[case::tree_object(r#"{ ...a, base_sha: "HEAD^{tree}" }, b"#, "first", "HEAD^{tree}")]
#[tokio::test]
async fn a_base_that_names_no_commit_is_refused_and_the_target_is_not_created(
    #[case] branches: &str,
    #[case] culprit: &str,
    #[case] base: &str,
) {
    let fx = Fixture::new();
    let s = merge_script(&format!(
        r#"const a = await mk("first"); const b = await mk("second");
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           try {{ await ctx.merge({{ into, branches: [{branches}] }}); }}
           catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
           return {{ kind: "unexpected-success" }};"#
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    let message = out["message"].as_str().expect("message");
    // Names that occur nowhere else in the message, so a match pins the culprit.
    assert!(
        message.contains(base) && message.contains(culprit),
        "{message}"
    );
    assert!(steps(&done).is_empty(), "{:?}", steps(&done));
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    assert!(staging_dirs(&fx).is_empty(), "{:?}", staging_dirs(&fx));
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::read_only(false)]
#[case::writable_sibling(true)]
#[tokio::test]
async fn merge_verify_respects_read_only_and_writable_mounts(#[case] writable: bool) {
    let fx = Fixture::new();
    let here = std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir");
    let (ro, rw) = if writable {
        (vec![here.join("a.txt")], vec![here.join("scratch")])
    } else {
        (vec![], vec![])
    };
    let mut probe = "test \"$(cat a.txt)\" = one || exit 2; \
        if (printf replaced > a.txt) 2>/dev/null; then exit 1; fi;"
        .to_string();
    if writable {
        probe.push_str(" printf written > scratch/out && test \"$(cat scratch/out)\" = written");
    }
    let check = json!({
        "argv": ["sh", "-c", probe],
        "sandbox": { "ro": ro, "rw": rw, "network": false },
    });
    let s = merge_script_with_check(
        r#"const a = await mk("a");
           await ctx.cmd.sh(["mkdir scratch && echo kept > scratch/input"], { workspace: a });
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(check),
    );
    let setup = TapeSetup {
        repo: Some(fx.path()),
        bwrap: Some(Arc::new(
            crate::sandbox::Bwrap::locate().expect("bubblewrap required"),
        )),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "one");
}

#[rstest]
#[case::mount(Probe::RebaseMount)]
#[case::old_root(Probe::RebaseOldRoot)]
#[case::current_dir(Probe::RebaseCurrentDir)]
#[tokio::test(flavor = "current_thread")]
async fn merge_verify_leaves_the_runtime_free_during_mount_rebasing(#[case] probe: Probe) {
    let fx = Fixture::new();
    let here = std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir");
    let mount = here.join(fx.path().file_name().expect("unique repo name"));
    let s = merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "feature.txt", "feature");
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(json!({
            "argv": ["true"],
            "sandbox": { "ro": [mount], "rw": [], "network": false },
        })),
    );

    let done = with_heartbeat(probe, &fx.run_dir(), run(&fx, &s)).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "verify_failed")]));
}

#[tokio::test]
async fn uncommitted_changes_are_committed_as_orno_name_before_merging() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a], message: "land a" });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    let log = fx.git(&["log", "orno/integrate", "--format=%s"]);
    let subjects: Vec<_> = log.lines().collect();
    assert!(
        subjects.contains(&"land a") && subjects.contains(&"orno: a"),
        "{subjects:?}"
    );
}

#[tokio::test]
async fn a_worktree_with_nothing_new_merges_as_already_up_to_date() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a");
           return await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    let res = output(&done);
    assert_eq!(statuses(&res), pairs(&[("a", "merged")]));
    assert_eq!(res["results"][0]["sha"], res["head_sha"]);
}

#[tokio::test]
async fn an_existing_target_is_advanced_from_its_own_tip() {
    let fx = Fixture::new();
    fx.git(&["branch", "orno/integrate"]);
    std::fs::write(fx.path().join("later.txt"), "x\n").expect("write");
    fx.git(&["add", "later.txt"]);
    fx.git(&["commit", "-q", "-m", "later"]);
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a] });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"later.txt".to_string()));
    assert_eq!(fx.git(&["branch", "--show-current"]), "main");
}

#[rstest]
#[case::outside_every_glob("main", "matches no `git.merge_into` glob")]
#[case::star_stops_at_slash("orno/run_test/a", "matches no `git.merge_into` glob")]
#[case::option_like("-x", "must not start with `-`")]
#[case::empty("", "it is empty")]
#[tokio::test]
async fn a_target_outside_merge_into_is_rejected_and_nothing_moves(
    #[case] target: &str,
    #[case] needle: &str,
) {
    let fx = Fixture::new();
    let before = checkout_state(&fx);
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try {{ await ctx.merge({{ into: {target:?}, branches: [a] }}); return "merged"; }}
           catch (e) {{ return e.message; }}"#
    ));

    let done = run(&fx, &s).await;

    let message = output(&done);
    assert!(
        message.as_str().expect("text").contains(needle),
        "{message}"
    );
    assert_eq!(checkout_state(&fx), before);
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

#[tokio::test]
async fn a_target_checked_out_in_the_main_checkout_is_refused_untouched() {
    let fx = Fixture::new();
    fx.git(&["checkout", "-q", "-b", "orno/integrate"]);
    let before = checkout_state(&fx);
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try { await ctx.merge({ into, branches: [a] }); return "merged"; }
           catch (e) { return e.message; }"#,
    );

    let done = run(&fx, &s).await;

    let message = output(&done);
    let message = message.as_str().expect("text");
    assert!(
        message.contains("is checked out at") && message.contains("never moves"),
        "{message}"
    );
    assert!(
        message.contains(&fx.path().to_string_lossy().to_string()),
        "{message}"
    );
    assert_eq!(checkout_state(&fx), before);
    assert!(!files_in(&fx, "orno/integrate").contains(&"fa.txt".to_string()));
}

#[rstest]
#[case::unknown_verify(
    r#"ctx.merge({ into, branches: [a], verify: "nope" })"#,
    "declares no command named `nope`"
)]
#[case::no_branches(r"ctx.merge({ into, branches: [] })", "non-empty array")]
#[case::forged_path(
    r#"ctx.merge({ into, branches: [{ ...a, path: "/tmp/elsewhere" }] })"#,
    "is not at `/tmp/elsewhere`"
)]
#[case::forged_name(
    r#"ctx.merge({ into, branches: [{ ...a, name: "ghost" }] })"#,
    "is not at"
)]
#[case::not_a_worktree(
    r#"ctx.merge({ into, branches: ["a"] })"#,
    "objects ctx.worktree.create returned"
)]
#[case::same_worktree_twice(r"ctx.merge({ into, branches: [a, a] })", "queued twice")]
#[tokio::test]
async fn a_malformed_queue_is_rejected_before_anything_is_merged(
    #[case] call: &str,
    #[case] needle: &str,
) {
    let fx = Fixture::new();
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           try {{ await {call}; return "merged"; }} catch (e) {{ return e.message; }}"#
    ));

    let done = run(&fx, &s).await;

    let message = output(&done);
    assert!(
        message.as_str().expect("text").contains(needle),
        "{message}"
    );
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

/// The state of a fresh CI machine, where git has nobody to commit as.
#[rstest::rstest]
#[case::nobody_at_all(&[])]
#[case::only_a_committer(&[("committer.name", "Someone")])]
#[tokio::test]
async fn a_missing_git_identity_rejects_the_merge_before_anything_is_committed(
    #[case] known: &[(&str, &str)],
) {
    let fx = Fixture::new();
    // Empty local names also hide the ones in the developer's own git config.
    for key in ["user.name", "author.name", "committer.name"] {
        fx.git(&["config", key, ""]);
    }
    for (key, value) in known {
        fx.git(&["config", key, value]);
    }
    for (role, identified) in [
        ("GIT_COMMITTER_IDENT", !known.is_empty()),
        ("GIT_AUTHOR_IDENT", false),
    ] {
        let found = crate::util::git::attempt(&fx.path(), &["var", role]).await;
        assert_eq!(found.expect("git runs").success, identified, "{role}");
    }
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           let message = "merged";
           try { await ctx.merge({ into, branches: [a] }); } catch (e) { message = e.message; }
           const git = async (...args) => {
             const done = await ctx.cmd.git(args, { workspace: a });
             if (!done.ok) throw new Error(done.stderr);
             return done.stdout.trim();
           };
           return {
             message,
             base: a.base_sha,
             head: await git("rev-parse", "HEAD"),
             pending: await git("status", "--porcelain", "--untracked-files=all"),
             worktrees: await git("worktree", "list", "--porcelain"),
           };"#,
    );

    let done = run(&fx, &s).await;

    let result = output(&done);
    let message = result["message"].as_str().expect("text");
    assert!(
        message.contains("git has no identity to commit with"),
        "{message}"
    );
    assert_eq!(result["pending"], "?? fa.txt");
    assert_eq!(result["head"], result["base"]);
    // The end of the run removes staging, so only the script can see whether it was made.
    let worktrees = result["worktrees"].as_str().expect("text");
    assert!(!worktrees.contains(".merge-"), "{worktrees}");
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
}

#[tokio::test]
async fn concurrent_merges_into_one_branch_run_one_after_the_other() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const [a, b, c, d] = await Promise.all(["a", "b", "c", "d"].map((n) => mk(n)));
           await Promise.all([a, b, c, d].map((w) => put(w, `f${w.name}.txt`, w.name)));
           const [x, y] = await Promise.all([
             ctx.merge({ into, branches: [a, b] }),
             ctx.merge({ into, branches: [c, d] }),
           ]);
           return [x, y];"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    for res in out.as_array().expect("two results") {
        assert!(
            res["results"]
                .as_array()
                .expect("results")
                .iter()
                .all(|r| r["status"] == "merged")
        );
    }
    let nodes: Vec<String> = steps(&done)
        .iter()
        .map(|e| e["node_id"].as_str().expect("node").to_string())
        .collect();
    assert_eq!(nodes.len(), 4);
    assert_eq!(
        nodes[0], nodes[1],
        "one call finishes its queue first: {nodes:?}"
    );
    assert_eq!(nodes[2], nodes[3], "{nodes:?}");
    assert_ne!(nodes[0], nodes[2]);
    let files = files_in(&fx, "orno/integrate");
    for name in ["fa.txt", "fb.txt", "fc.txt", "fd.txt"] {
        assert!(files.contains(&name.to_string()), "{files:?}");
    }
}

#[tokio::test]
async fn two_calls_into_one_target_share_the_staging_worktree() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           await ctx.merge({ into, branches: [a] });
           await ctx.merge({ into, branches: [b] });
           throw new Error("keep the run's directories");"#,
    );

    run(&fx, &s).await;

    assert_eq!(staging_dirs(&fx).len(), 1);
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fb.txt".to_string()));
}

#[tokio::test]
async fn merges_are_a_node_kind_of_their_own_and_cost_no_command_call() {
    let fx = Fixture::new();
    let mut s = merge_script(
        r#"const a = await mk("a");
           await ctx.merge({ into, branches: [a], verify: "check" });"#,
    );
    s.spec.budget.max_cmd_calls = Some(0);

    let done = run(&fx, &s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let seen: Vec<_> = done
        .events
        .iter()
        .map(|e| {
            (
                e["event"]["type"].as_str().unwrap_or_default().to_string(),
                e["event"]["node_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect();
    assert_eq!(
        seen[4..seen.len() - 1],
        pairs(&[
            ("node_started", "merge#1"),
            ("merge_step", "merge#1"),
            ("node_finished", "merge#1"),
        ])
    );
}

/// What a replay of a recording must not need: the repository itself.
#[tokio::test]
async fn replay_serves_a_merge_without_git_or_a_repository() {
    let fx = Fixture::new();
    let body = r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "BAD", "B");
           return await ctx.merge({ into, branches: [a, b], verify: "check" });"#;
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &merge_script(body),
        FakeTransport::echo(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            ..TapeSetup::default()
        },
    )
    .await;
    let result = output(&recorded);
    assert_eq!(
        statuses(&result),
        pairs(&[("a", "merged"), ("b", "verify_failed")])
    );
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(result["head_sha"], published);
    assert_eq!(result["results"][0]["sha"], published);
    assert!(result["results"][1].get("sha").is_none());
    assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
    assert!(!files_in(&fx, "orno/integrate").contains(&"BAD".to_string()));
    let again = merge_script(body);
    let repo = fx.path();
    drop(fx);

    let replayed = run_script_with(
        &again,
        FakeTransport::echo(),
        4,
        TapeSetup {
            replay: Some(ReplayTape::load(&path, OnMiss::Fail).expect("recording loads")),
            ..TapeSetup::default()
        },
    )
    .await;

    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert!(
        recorded
            .outcome
            .kept_worktrees
            .iter()
            .any(|p| p.ends_with("/b")),
        "the branch that failed verify keeps its worktree: {:?}",
        recorded.outcome.kept_worktrees
    );
    assert_eq!(
        without_kept_worktrees(&replayed.events),
        without_kept_worktrees(&recorded.events)
    );
    assert!(!repo.exists(), "replay created nothing");
}

#[rstest]
#[case::absent(false)]
#[case::existing(true)]
#[tokio::test]
async fn the_target_moves_only_after_verify_passes(#[case] existing: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "existing target tip"]);
    let target_tip = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &target_tip]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); await put(a, "fa.txt", "A");
           return {{ a, res: await ctx.merge({{ into, branches: [a], verify: "seen" }}) }};"#,
        base = json!(base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out["res"]), pairs(&[("a", "merged")]));
    let seen = std::fs::read_to_string(fx.path().join(".git/seen")).expect("verify ran");
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(seen.trim(), if existing { &target_tip } else { "absent" });
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1"]),
        if existing { target_tip } else { base }
    );
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate"]),
        out["res"]["head_sha"].as_str().expect("head")
    );
}

const EXISTING_TARGET: &str = "refs/heads/orno/integrate";
const TYPED_VERIFY_DIAGNOSTIC: &str = "typed verifier rejected staged change";
const VERIFY_LIMIT_SECS: u64 = 30;

struct TypedMergeVerifier {
    exit_code: Option<i64>,
    signal: Option<i32>,
    timed_out: bool,
    typed_calls: AtomicUsize,
    generic_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for TypedMergeVerifier {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.generic_calls.fetch_add(1, Ordering::Relaxed);
        Err(NodeError::Execution {
            id: id.to_string(),
            source: std::io::Error::other("merge verify called generic execute").into(),
        })
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        assert_eq!(run_id, "run_test");
        assert_eq!(id, "merge#1");
        assert_eq!(
            request.timeout,
            Some(Duration::from_secs(VERIFY_LIMIT_SECS))
        );
        let cwd = request.cwd.expect("verification has a staging directory");
        assert_eq!(
            std::fs::read_to_string(cwd.join("fa.txt")).expect("staging contains the change"),
            "A\n"
        );
        self.typed_calls.fetch_add(1, Ordering::Relaxed);
        Ok(ShellOutput {
            stdout: String::new(),
            stderr: TYPED_VERIFY_DIAGNOSTIC.to_string(),
            exit_code: self.exit_code,
            signal: self.signal,
            timed_out: self.timed_out,
        })
    }
}

fn existing_target_merge_script(real_exit_code: i64) -> Script {
    merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(json!({
            "argv": ["sh", "-c", format!("echo configured verifier >&2; exit {real_exit_code}")],
            "timeout_secs": VERIFY_LIMIT_SECS,
        })),
    )
}

#[rstest]
#[case::success(0)]
#[case::failure(7)]
#[tokio::test]
async fn real_verify_controls_publication_of_an_existing_target(#[case] exit_code: i64) {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);

    let done = run(&fx, &existing_target_merge_script(exit_code)).await;

    let result = output(&done);
    let tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(result["head_sha"], tip);
    if exit_code == 0 {
        assert_eq!(statuses(&result), pairs(&[("a", "merged")]));
        assert_ne!(tip, before);
        assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
    } else {
        assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
        assert_eq!(tip, before);
        assert_eq!(result["results"][0]["stderr_tail"], "configured verifier");
    }
}

#[rstest]
#[case::success(Some(0), None, false, true)]
#[case::failure(Some(7), None, false, false)]
#[case::signal(None, Some(15), false, false)]
#[case::timeout(None, None, true, false)]
#[tokio::test]
async fn typed_verify_controls_publication_of_an_existing_target(
    #[case] typed_exit_code: Option<i64>,
    #[case] signal: Option<i32>,
    #[case] timed_out: bool,
    #[case] should_publish: bool,
) {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);
    let verifier = Arc::new(TypedMergeVerifier {
        exit_code: typed_exit_code,
        signal,
        timed_out,
        typed_calls: AtomicUsize::new(0),
        generic_calls: AtomicUsize::new(0),
    });
    let real_exit_code = if should_publish { 7 } else { 0 };

    let done = run_script_with(
        &existing_target_merge_script(real_exit_code),
        FakeTransport::echo(),
        4,
        TapeSetup {
            repo: Some(fx.path()),
            merge_shell_executor: Some(verifier.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    let result = output(&done);
    let tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(result["head_sha"], tip);
    if should_publish {
        assert_ne!(tip, before, "typed success advances the existing ref");
        assert_eq!(
            fx.git(&["rev-parse", "orno/integrate^1"]),
            before,
            "the published merge advances from the existing tip"
        );
        assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
        assert_eq!(statuses(&result), pairs(&[("a", "merged")]));
        assert_eq!(result["results"][0]["sha"], tip);
    } else {
        assert_eq!(tip, before, "typed failure preserves the exact target SHA");
        assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
        assert!(result["results"][0].get("sha").is_none());
        assert_eq!(result["results"][0]["stderr_tail"], TYPED_VERIFY_DIAGNOSTIC);
    }
    assert_eq!(verifier.typed_calls.load(Ordering::Relaxed), 1);
    assert_eq!(verifier.generic_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn merge_verify_refuses_an_executor_without_typed_shell_support() {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);
    let verifier = Arc::new(GenericOnlyShell::default());

    let done = run_script_with(
        &existing_target_merge_script(0),
        FakeTransport::echo(),
        4,
        TapeSetup {
            repo: Some(fx.path()),
            merge_shell_executor: Some(verifier.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    let result = output(&done);
    assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
    assert_eq!(result["head_sha"], before);
    assert_eq!(fx.git(&["rev-parse", EXISTING_TARGET]), before);
    assert!(result["results"][0].get("sha").is_none());
    let diagnostic = result["results"][0]["stderr_tail"]
        .as_str()
        .expect("verify failure diagnostic");
    assert!(
        diagnostic.starts_with("verify could not run:"),
        "{diagnostic}"
    );
    assert_eq!(verifier.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_verify_that_rewrites_tracked_files_does_not_spoil_the_next_merge() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "a.txt", "B");
           return await ctx.merge({ into, branches: [a, b], verify: "dirty" });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(
        statuses(&output(&done)),
        pairs(&[("a", "merged"), ("b", "merged")])
    );
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "B");
}

#[tokio::test]
async fn git_merge_diagnostics_are_protected_in_both_the_step_event_and_result() {
    let fx = Fixture::new();
    let source = "merge-private@example.invalid";
    std::fs::write(fx.path().join("verify.txt"), source).expect("write fixture");
    fx.git(&["add", "verify.txt"]);
    fx.git(&["commit", "-qm", "add verify fixture"]);
    let mut plan = spec_json(&json!({"max_agent_calls": 1, "timeout_secs": 30}));
    plan["git"] = json!({ "repo": ".", "max_worktrees": 1, "merge_into": ["orno/*"] });
    plan["middleware"]["pii"] = tests::email_pii("redact");
    plan["commands"]["sh"] = json!({"argv": ["sh", "-c"]});
    plan["commands"]["verify"] = json!({
        "argv": ["sh", "-c", r#"
            test -e staged.txt &&
            test "$(git rev-parse --abbrev-ref HEAD)" = HEAD &&
            test -s verify.txt && cat verify.txt >&2 &&
            printf 'emitted\n' > "$(git rev-parse --git-common-dir)/verify-emitted"
            exit 1
        "#]
    });
    let s = script(
        &plan,
        r#"const a = await ctx.worktree.create({ name: "a" });
           const staged = await ctx.cmd.sh(["echo stage > staged.txt"], {workspace: a});
           if (!staged.ok) throw new Error(staged.stderr);
           return await ctx.merge({ into: "orno/integrate", branches: [a], verify: "verify" });"#,
    );

    let done = run(&fx, &s).await;

    let result = output(&done);
    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/verify-emitted"))
            .expect("verifier acknowledgement"),
        "emitted\n"
    );
    let merge_steps = steps(&done);
    let [step] = merge_steps.as_slice() else {
        panic!("one typed merge event: {merge_steps:?}");
    };
    assert_eq!(step["node_id"], "merge#1");
    assert_eq!(step["status"], "verify_failed");
    assert_eq!(
        step["stderr_tail"],
        "[output omitted: incomplete git diagnostic]"
    );
    assert_eq!(result["results"][0]["stderr_tail"], step["stderr_tail"]);
    assert!(
        !serde_json::to_string(&done.events)
            .expect("events JSON")
            .contains(source)
    );
}

#[tokio::test]
async fn a_failed_run_leaves_the_target_free_to_check_out() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.merge({ into, branches: [a] });
           throw new Error("later step failed");"#,
    );

    let done = run(&fx, &s).await;

    assert!(!done.outcome.ok);
    assert!(
        !staging_dirs(&fx).is_empty(),
        "a failed run keeps its staging"
    );
    fx.git(&["checkout", "-q", "orno/integrate"]);
    assert!(files_in(&fx, "HEAD").contains(&"fa.txt".to_string()));
}

#[cfg(unix)]
#[tokio::test]
async fn a_git_file_an_agent_replaced_never_makes_orno_run_its_config() {
    let fx = Fixture::new();
    let marker = fx.path().join("fsmonitor-ran");
    let s = merge_script(&format!(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           await ctx.cmd.sh([`git init -q evil && git -C evil -c user.name=x -c user.email=x@y.invalid commit -q --allow-empty -m e && git -C evil config core.fsmonitor "touch {}; false" && echo "gitdir: evil/.git" > .git`], {{ workspace: a }});
           return await ctx.merge({{ into, branches: [a] }});"#,
        marker.display()
    ));

    let done = run(&fx, &s).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    assert!(files_in(&fx, "orno/integrate").contains(&"fa.txt".to_string()));
    assert!(
        !marker.exists(),
        "orno ran git with the worktree's own config"
    );
}

#[rstest]
#[case::detached("checkout --detach")]
#[case::local_branch("checkout -b local/rewound")]
#[tokio::test]
async fn a_second_workspace_with_an_invalid_actual_head_refuses_the_queue(#[case] checkout: &str) {
    invalid_workspace_head_refuses_the_queue(checkout, "[a, b]").await;
}

#[tokio::test]
async fn a_first_workspace_with_an_invalid_actual_head_refuses_the_queue() {
    invalid_workspace_head_refuses_the_queue("checkout --detach", "[b, a]").await;
}

async fn invalid_workspace_head_refuses_the_queue(checkout: &str, queue: &str) {
    let fx = Fixture::new();
    let ancestor = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "recorded base"]);
    let base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", "HEAD^"); const b = await mk("b");
           const rewound = await ctx.cmd.sh(["git {checkout} HEAD^"], {{ workspace: b }});
           const first = await put(a, "pending.txt", "first");
           const second = await put(b, "pending.txt", "second");
           if (!rewound.ok || !first.ok || !second.ok) throw new Error("workspace setup failed");
           try {{ await ctx.merge({{ into, branches: {queue} }}); }}
           catch (e) {{ return {{ kind: e.kind, message: e.message, aBase: a.base_sha, bBase: b.base_sha }}; }}
           return {{ kind: "unexpected-success" }};"#
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert_eq!(out["aBase"], ancestor);
    assert_eq!(out["bBase"], base);
    let error = out["message"].as_str().expect("typed base diagnostic");
    assert!(error.contains(&base) && error.contains("`b`"), "{error}");
    assert!(steps(&done).is_empty());
    assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    assert_eq!(fx.git(&["rev-parse", "refs/heads/orno/run_test/b"]), base);
    for (name, pending) in [("a", "first\n"), ("b", "second\n")] {
        let workspace = fx.run_dir().join(name);
        assert_eq!(test_repo::git(&workspace, &["rev-parse", "HEAD"]), ancestor);
        assert_eq!(
            test_repo::git(&workspace, &["status", "--porcelain"]),
            "?? pending.txt"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("pending.txt")).expect("pending file"),
            pending
        );
    }
}

#[rstest]
#[case::detached("checkout --detach")]
#[case::local_branch("checkout -b local/topic")]
#[tokio::test]
async fn merge_lands_a_switched_workspace_head_and_its_pending_files(#[case] checkout: &str) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a");
           const changed = await ctx.cmd.sh(
             ["git {checkout} && echo landed > topic.txt && git add topic.txt && git commit -qm topic"],
             {{ workspace: a }});
           if (!changed.ok) throw new Error(changed.stderr);
           const head = await ctx.cmd.git(["rev-parse", "HEAD"], {{ workspace: a }});
           const pending = await put(a, "pending.txt", "pending");
           if (!head.ok || !pending.ok) throw new Error("workspace setup failed");
           return {{ head: head.stdout.trim(), merged: await ctx.merge({{ into, branches: [a], verify: "check" }}) }};"#,
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out["merged"]), pairs(&[("a", "merged")]));
    let head = out["head"].as_str().expect("workspace head");
    assert_ne!(head, base);
    fx.git(&["merge-base", "--is-ancestor", head, "orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "landed");
    assert_eq!(fx.git(&["show", "orno/integrate:pending.txt"]), "pending");
    assert_eq!(
        out["merged"]["head_sha"],
        fx.git(&["rev-parse", "orno/integrate"])
    );
}

#[rstest]
#[case::missing(false)]
#[case::existing(true)]
#[tokio::test]
async fn a_failed_first_verify_preserves_the_target_ref(#[case] exists: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "existing target tip"]);
    let target_tip = fx.git(&["rev-parse", "HEAD"]);
    if exists {
        fx.git(&["branch", "orno/integrate", &target_tip]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base}); await put(a, "BAD", "blocked");
           return await ctx.merge({{ into, branches: [a], verify: "check" }});"#,
        base = json!(base),
    ));

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out), pairs(&[("a", "verify_failed")]));
    assert_eq!(
        out["head_sha"].as_str(),
        Some(if exists {
            target_tip.as_str()
        } else {
            base.as_str()
        })
    );
    assert!(out["results"][0].get("sha").is_none());
    if exists {
        assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), target_tip);
    } else {
        assert_eq!(fx.git(&["branch", "--list", "orno/integrate"]), "");
    }
    let workspace = fx.run_dir().join("a");
    assert_eq!(
        done.outcome.kept_worktrees,
        [workspace.to_string_lossy().into_owned()]
    );
    assert_eq!(test_repo::git(&workspace, &["show", "HEAD:BAD"]), "blocked");
}

#[tokio::test]
async fn first_success_creates_the_missing_target_after_an_earlier_failed_verification() {
    let fx = Fixture::new();
    let first_base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&[
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "second worktree base",
    ]);
    let check = json!({
        "argv": ["sh", "-c", r#"
            if git show-ref --verify --quiet refs/heads/orno/integrate; then
                state=present
            else
                state=absent
            fi
            if test -e BAD; then branch=first; else branch=second; fi
            printf '%s %s\n' "$branch" "$state" >> "$(git rev-parse --git-common-dir)/verify-refs"
            test "$branch" = second
        "#]
    });
    let s = merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base}); const b = await mk("b");
               await put(a, "BAD", "blocked"); await put(b, "landed.txt", "second");
               return await ctx.merge({{ into, branches: [a, b], verify: "check" }});"#,
            base = json!(first_base),
        ),
        Some(check),
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(
        statuses(&out),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let events = steps(&done);
    let [first, second] = events.as_slice() else {
        panic!("expected two ordered verify steps: {events:?}");
    };
    assert_eq!(first["branch"], "a");
    assert_eq!(first["status"], "verify_failed");
    assert!(first["sha"].is_null());
    assert!(out["results"][0].get("sha").is_none());
    assert_eq!(second["branch"], "b");
    assert_eq!(second["status"], "merged");

    let published = fx.git(&["rev-parse", "orno/integrate"]);
    assert_eq!(second["sha"], published);
    assert_eq!(out["results"][1]["sha"], published);
    assert_eq!(out["head_sha"], published);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), first_base);
    assert_eq!(fx.git(&["show", "orno/integrate:landed.txt"]), "second");
    assert!(!files_in(&fx, "orno/integrate").contains(&"BAD".to_string()));
    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/verify-refs")).expect("both verifiers ran"),
        "first absent\nsecond absent\n"
    );
}

#[tokio::test]
async fn a_verified_advance_refuses_a_target_checked_out_while_verify_ran() {
    let fx = Fixture::new();
    let original = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &original]);
    let check = json!({
        "argv": ["sh", "-c", "git worktree add -q ../../during-verify orno/integrate"]
    });
    let s = merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "topic.txt", "topic");
           try { await ctx.merge({ into, branches: [a], verify: "check" }); }
           catch (e) { return { kind: e.kind, message: e.message }; }
           return { kind: "unexpected-success" };"#,
        Some(check),
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert!(
        out["message"]
            .as_str()
            .expect("message")
            .contains("checked out")
    );
    assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), original);
    let checkout = fx.run_dir().join("../during-verify");
    assert_eq!(
        test_repo::git(&checkout, &["branch", "--show-current"]),
        "orno/integrate"
    );
    assert!(!checkout.join("topic.txt").exists());
}

#[tokio::test]
async fn staging_directory_uses_a_full_128_bit_target_suffix() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "topic.txt", "topic");
           await ctx.merge({ into, branches: [a] });
           throw new Error("retain staging for inspection");"#,
    );

    let done = run(&fx, &s).await;

    assert!(
        matches!(
            &done.outcome.error,
            Some(RunFailure::Exception { message, .. })
                if message.contains("retain staging for inspection")
        ),
        "{:?}",
        done.outcome
    );
    let published = fx.git(&["rev-parse", "orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "topic");
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one successful merge step: {events:?}");
    };
    assert_eq!(step["status"], "merged");
    assert_eq!(step["sha"], published);
    let staging = staging_dirs(&fx);
    let [path] = staging.as_slice() else {
        panic!("exactly one staging directory: {staging:?}");
    };
    let name = path
        .file_name()
        .expect("staging name")
        .to_str()
        .expect("UTF-8");
    let suffix = name.strip_prefix(".merge-").expect("staging prefix");
    assert_eq!(suffix.len(), 32, "{name}");
    assert!(
        suffix.bytes().all(|digit| digit.is_ascii_hexdigit()),
        "{name}"
    );
}

#[cfg(unix)]
const GIT_PROBE_DIR: &str = "ORNO_TEST_MERGE_GIT_PROBE";

#[cfg(unix)]
async fn run_git_probe(test: &str, command: &str) {
    use std::os::unix::fs::PermissionsExt;

    // Only the child test resolves Git through the shim.
    let probe = tempfile::tempdir().expect("Git probe directory");
    let original_path = std::env::var_os("PATH").expect("Git needs PATH");
    std::fs::write(
        probe.path().join("original-path"),
        original_path.as_encoded_bytes(),
    )
    .expect("save real Git lookup path");
    let shim = probe.path().join("git");
    let prefix = r#"#!/bin/sh
set -eu
probe=${0%/*}
PATH=$(cat "$probe/original-path")
export PATH
git_command() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            -C|-c|--git-dir|--work-tree) shift 2 ;;
            -*) shift ;;
            *) printf '%s\n' "$1"; return ;;
        esac
    done
}
has_arg() {
    expected=$1
    shift
    for arg do
        if [ "$arg" = "$expected" ]; then return 0; fi
    done
    return 1
}
pause_git() {
    : > "$probe/paused"
    polls=0
    while [ ! -e "$probe/resume" ]; do
        polls=$((polls + 1))
        [ "$polls" -lt 1000 ] || exit 124
        sleep 0.01
    done
}
"#;
    std::fs::write(&shim, format!("{prefix}{command}")).expect("write Git probe");
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700))
        .expect("make Git probe executable");

    let path = std::env::join_paths(
        std::iter::once(probe.path().to_path_buf()).chain(std::env::split_paths(&original_path)),
    )
    .expect("prepend probe to PATH");
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        tokio::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["--exact", test, "--nocapture"])
            .env(GIT_PROBE_DIR, probe.path())
            .env("PATH", path)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("isolated Git probe finishes")
    .expect("start isolated Git probe");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
async fn wait_for_git_checkpoint(marker: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Git did not reach {}", marker.display()));
}

#[cfg(unix)]
const ISOLATED_SOURCE_COMMIT_TEST: &str = "ORNO_TEST_ISOLATED_SOURCE_COMMIT";

#[cfg(unix)]
async fn run_isolated_source_commit_test() {
    use std::os::unix::fs::PermissionsExt;

    use crate::util::child_guard::{ChildGuard, Finished};

    let probe = tempfile::tempdir().expect("isolated Git directory");
    let path = std::env::var_os("PATH").expect("Git needs PATH");
    std::fs::write(probe.path().join("original-path"), path.as_encoded_bytes())
        .expect("save real Git lookup path");
    let shim = probe.path().join("git");
    // The merge executor scrubs Git environment variables before each call.
    std::fs::write(
        &shim,
        r#"#!/bin/sh
set -eu
PATH=$(cat "${0%/*}/original-path")
export PATH GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
exec git -c core.hooksPath=/dev/null "$@"
"#,
    )
    .expect("write isolated Git wrapper");
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700))
        .expect("make isolated Git wrapper executable");
    let path = std::env::join_paths(
        std::iter::once(probe.path().to_path_buf()).chain(std::env::split_paths(&path)),
    )
    .expect("prepend isolated Git wrapper to PATH");

    let thread = std::thread::current();
    let test = thread.name().expect("libtest case name");
    let mut command = tokio::process::Command::new(std::env::current_exe().expect("test binary"));
    command
        .args(["--exact", test, "--nocapture"])
        .env_clear()
        .env("PATH", path)
        // Keep the fixture and signer under the parent's cleanup even on timeout.
        .env("TMPDIR", probe.path())
        .env(ISOLATED_SOURCE_COMMIT_TEST, "1");
    let output = match ChildGuard::spawn(&mut command, None)
        .expect("start isolated source commit case")
        .run_capped_within(64 * 1024, Some(Duration::from_secs(20)))
        .await
        .expect("collect isolated source commit case")
    {
        Finished::Exited(output) => output,
        Finished::TimedOut { stdout, stderr } => panic!(
            "isolated source commit case timed out: {test}\n{}\n{}",
            String::from_utf8_lossy(&stdout.bytes),
            String::from_utf8_lossy(&stderr.bytes)
        ),
    };
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr.bytes)
    );
}

#[cfg(unix)]
fn configure_source_signing_checkpoint(fx: &Fixture) -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;

    let probe = tempfile::tempdir().expect("signing checkpoint directory");
    let signer = probe.path().join("signer");
    // Signing pauses Git during commit creation, before it updates a ref.
    std::fs::write(
        &signer,
        r#"#!/bin/sh
set -eu
probe=${0%/*}
if [ ! -e "$probe/paused" ]; then
    cat > "$probe/payload"
    : > "$probe/paused"
    polls=0
    until [ -e "$probe/resume" ]; do
        polls=$((polls + 1))
        [ "$polls" -lt 1000 ] || exit 124
        sleep 0.01
    done
else
    cat > /dev/null
fi
printf '%s\n' '[GNUPG:] SIG_CREATED D 1 10 00 1 ABC' >&2
printf '%s\n' '-----BEGIN PGP SIGNATURE-----' fixture '-----END PGP SIGNATURE-----'
"#,
    )
    .expect("write test signer");
    std::fs::set_permissions(&signer, std::fs::Permissions::from_mode(0o700))
        .expect("make test signer executable");
    fx.git(&["config", "gpg.format", "openpgp"]);
    fx.git(&[
        "config",
        "gpg.openpgp.program",
        signer.to_str().expect("signer path"),
    ]);
    fx.git(&["config", "commit.gpgsign", "true"]);
    probe
}

#[cfg(unix)]
fn pending_commit_workspace(fx: &Fixture, base: &str, detached: bool) -> PathBuf {
    let excludes = fx.path().join(".git/empty-source-commit-excludes");
    std::fs::write(&excludes, []).expect("write empty excludes file");
    fx.git(&[
        "config",
        "core.excludesFile",
        excludes.to_str().expect("excludes path"),
    ]);
    let work = fx.run_dir().join("source");
    fx.git(&[
        "worktree",
        "add",
        "-b",
        "orno/run_test/source",
        work.to_str().expect("workspace path"),
        base,
    ]);
    if detached {
        test_repo::git(&work, &["checkout", "--detach", base]);
    }
    std::fs::write(work.join("a.txt"), "staged\n").expect("write staged content");
    test_repo::git(&work, &["add", "a.txt"]);
    std::fs::write(work.join("a.txt"), "working\n").expect("write unstaged content");
    std::fs::write(work.join("pending.txt"), "pending\n").expect("write untracked file");
    work
}

#[cfg(unix)]
fn assert_pending_commit_preserved(work: &Path, index_before: &str) {
    let git = |args: &[&str]| test_repo::git(work, args);
    assert_eq!(
        git(&["ls-files", "--stage"]),
        index_before,
        "the index changed"
    );
    assert_eq!(
        git(&["status", "--porcelain", "--untracked-files=all"]),
        "MM a.txt\n?? pending.txt"
    );
    assert_eq!(
        std::fs::read(work.join("a.txt")).expect("working file"),
        b"working\n"
    );
    assert_eq!(
        std::fs::read(work.join("pending.txt")).expect("pending file"),
        b"pending\n"
    );
}

#[cfg(unix)]
fn source_commit_executor(fx: &Fixture, sink: Arc<dyn EventSink>) -> crate::node::MergeExecutor {
    use crate::node::{MergeDeps, MergeExecutor, WorktreeExecutor};
    use crate::pipeline::GitSpec;

    MergeExecutor::new(MergeDeps {
        worktrees: Arc::new(WorktreeExecutor::new(fx.path(), Arc::clone(&sink))),
        shell: Arc::new(GenericOnlyShell::default()),
        sink,
        redactor: Arc::new(Redactor::new(&BTreeMap::new())),
        git: GitSpec {
            repo: ".".into(),
            max_worktrees: 1,
            merge_into: vec!["orno/*".into()],
        },
        max_output_bytes: 1024,
    })
    .expect("merge executor")
}

#[cfg(unix)]
fn assert_pending_commit_payload(work: &Path, probe: &Path, base: &str) {
    let payload =
        std::fs::read_to_string(probe.join("payload")).expect("read source commit payload");
    let parent = format!("parent {base}");
    assert!(payload.lines().any(|line| line == parent), "{payload}");
    let tree = payload
        .lines()
        .find_map(|line| line.strip_prefix("tree "))
        .expect("source commit tree");
    let git = |args: &[&str]| test_repo::git(work, args);
    assert_eq!(git(&["show", &format!("{tree}:a.txt")]), "working");
    assert_eq!(git(&["show", &format!("{tree}:pending.txt")]), "pending");
}

#[cfg(unix)]
fn assert_stable_source_commit(
    work: &Path,
    base: &str,
    initial_ref: &str,
    response: &NodeResponse,
) {
    let git = |args: &[&str]| test_repo::git(work, args);
    let head = git(&["rev-parse", "HEAD"]);
    let target = "refs/heads/orno/integrate";
    assert_eq!(statuses(&response.output), pairs(&[("source", "merged")]));
    assert_eq!(
        git(&["rev-parse", "--symbolic-full-name", "HEAD"]),
        initial_ref
    );
    assert_eq!(git(&["rev-parse", "HEAD^"]), base);
    let commit = git(&["cat-file", "commit", &head]);
    let (headers, _) = commit.split_once("\n\n").expect("commit headers");
    let (_, signature) = headers
        .split_once("\ngpgsig ")
        .expect("source commit signature");
    assert!(
        signature.lines().take(3).eq([
            "-----BEGIN PGP SIGNATURE-----",
            " fixture",
            " -----END PGP SIGNATURE-----",
        ]),
        "unexpected source commit signature: {signature}"
    );
    git(&["merge-base", "--is-ancestor", &head, target]);
    assert_eq!(git(&["rev-parse", target]), response.output["head_sha"]);
    assert_eq!(git(&["show", "HEAD:a.txt"]), "working");
    assert_eq!(git(&["show", &format!("{target}:a.txt")]), "working");
    assert_eq!(git(&["show", &format!("{target}:pending.txt")]), "pending");
    assert!(git(&["status", "--porcelain", "--untracked-files=all"]).is_empty());
}

#[cfg(unix)]
fn switch_source_ref_during_signing(work: &Path, replacement: &str, base: &str) {
    let git = |args: &[&str]| test_repo::git(work, args);
    // Changing the symbolic ref at the same OID avoids touching the index.
    git(&[
        "symbolic-ref",
        "-m",
        "competing checkout",
        "HEAD",
        replacement,
    ]);
    assert_eq!(
        git(&["rev-parse", "--symbolic-full-name", "HEAD"]),
        replacement
    );
    assert_eq!(git(&["rev-parse", "HEAD"]), base);
}

#[cfg(unix)]
const SOURCE_COMMIT_REF: &str = "refs/heads/orno/run_test/source";
#[cfg(unix)]
const COMPETING_SOURCE_REF: &str = "refs/heads/replacement";
#[cfg(unix)]
const SOURCE_COMMIT_TARGET: &str = "refs/heads/orno/integrate";

#[cfg(unix)]
fn source_commit_reflogs(work: &Path) -> [String; 4] {
    [
        SOURCE_COMMIT_REF,
        COMPETING_SOURCE_REF,
        "HEAD",
        SOURCE_COMMIT_TARGET,
    ]
    .map(|reference| test_repo::git(work, &["reflog", "show", "--format=%H:%gs", reference]))
}

#[cfg(unix)]
async fn merge_at_source_signing(
    merge: &crate::node::MergeExecutor,
    source: &crate::node::MergeBranch,
    probe: &Path,
    switch: bool,
) -> (Result<NodeResponse, NodeError>, [String; 4]) {
    use crate::node::MergeNodeRequest;

    let request = NodeRequest::Merge(Box::new(MergeNodeRequest {
        into: "orno/integrate".into(),
        branches: vec![source.clone()],
        verify: None,
        message: None,
    }));
    let mut merging = std::pin::pin!(merge.execute("run_test", "merge#1", request));
    let paused = probe.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&paused) => {},
        result = &mut merging => panic!("merge finished before signing the source commit: {result:?}"),
    }
    let work = &source.dir;
    let base = &source.base_sha;
    assert_pending_commit_payload(work, probe, base);
    assert_eq!(test_repo::git(work, &["rev-parse", "HEAD"]), *base);
    if switch {
        switch_source_ref_during_signing(work, COMPETING_SOURCE_REF, base);
    }
    let before = source_commit_reflogs(work);
    std::fs::write(probe.join("resume"), []).expect("release the signer");
    let result = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("merge finishes after signing");
    (result, before)
}

#[cfg(unix)]
fn assert_source_commit_refs_preserved(source: &crate::node::MergeBranch, before: &[String; 4]) {
    let git = |args: &[&str]| test_repo::git(&source.dir, args);
    let base = &source.base_sha;
    assert_eq!(
        git(&["rev-parse", SOURCE_COMMIT_REF]),
        *base,
        "the validated ref advanced"
    );
    assert_eq!(
        git(&["rev-parse", COMPETING_SOURCE_REF]),
        *base,
        "the competing ref advanced"
    );
    assert_eq!(
        git(&["rev-parse", "--symbolic-full-name", "HEAD"]),
        COMPETING_SOURCE_REF
    );
    assert_eq!(
        git(&["rev-parse", SOURCE_COMMIT_TARGET]),
        *base,
        "the target advanced"
    );
    assert_eq!(
        &source_commit_reflogs(&source.dir),
        before,
        "a ref moved before the refusal"
    );
}

#[cfg(unix)]
#[rstest]
#[case::switched_attached(false, true)]
#[case::switched_detached(true, true)]
#[case::stable_attached(false, false)]
#[case::stable_detached(true, false)]
#[tokio::test]
async fn automatic_source_commit_guards_checkout_identity(
    #[case] detached: bool,
    #[case] switch: bool,
) {
    if std::env::var_os(ISOLATED_SOURCE_COMMIT_TEST).is_none() {
        run_isolated_source_commit_test().await;
        return;
    }
    check_automatic_source_commit(detached, switch).await;
}

#[cfg(unix)]
async fn check_automatic_source_commit(detached: bool, switch: bool) {
    use crate::error::MergeError;
    use crate::events::InMemorySink;
    use crate::node::MergeBranch;

    let fx = Fixture::new();
    fx.git(&["config", "core.logAllRefUpdates", "true"]);
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    fx.git(&["branch", "replacement", &base]);
    let source = MergeBranch {
        name: "source".into(),
        dir: pending_commit_workspace(&fx, &base, detached),
        base_sha: base,
    };
    let work = &source.dir;
    let git = |args: &[&str]| test_repo::git(work, args);
    let initial_ref = if detached { "HEAD" } else { SOURCE_COMMIT_REF };
    assert_eq!(
        git(&["rev-parse", "--symbolic-full-name", "HEAD"]),
        initial_ref
    );
    let index_before = git(&["ls-files", "--stage"]);
    assert_eq!(
        git(&["status", "--porcelain", "--untracked-files=all"]),
        "MM a.txt\n?? pending.txt"
    );

    let probe = configure_source_signing_checkpoint(&fx);
    let sink = Arc::new(InMemorySink::new());
    let merge = source_commit_executor(&fx, sink.clone());
    let (result, before) = merge_at_source_signing(&merge, &source, probe.path(), switch).await;

    if switch {
        assert_source_commit_refs_preserved(&source, &before);
        assert_pending_commit_preserved(work, &index_before);
        assert!(
            matches!(
                &result,
                Err(NodeError::Execution { source, .. })
                    if matches!(source.downcast_ref::<MergeError>(), Some(MergeError::SourceChanged { name }) if name == "source")
            ),
            "{result:?}"
        );
        assert!(
            !sink
                .snapshot()
                .iter()
                .any(|entry| matches!(entry.event, Event::MergeStep { .. }))
        );
    } else {
        assert_stable_source_commit(
            work,
            &source.base_sha,
            initial_ref,
            &result.expect("stable source merges"),
        );
        assert_eq!(git(&["rev-parse", COMPETING_SOURCE_REF]), source.base_sha);
        if detached {
            assert_eq!(git(&["rev-parse", SOURCE_COMMIT_REF]), source.base_sha);
        }
    }
}

#[cfg(unix)]
const GIT_WITHOUT_REFERENCE_TRANSACTION_HOOK: &str = r#"#!/bin/sh
set -eu
probe=${0%/*}
PATH=$(cat "$probe/original-path")
export PATH GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
git_command() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            -C|-c|--git-dir|--work-tree) shift 2 ;;
            -*) shift ;;
            *) printf '%s\n' "$1"; return ;;
        esac
    done
}
has_arg() {
    expected=$1
    shift
    for arg do
        if [ "$arg" = "$expected" ]; then return 0; fi
    done
    return 1
}
if [ -f "$probe/source-worktree" ]; then
    command=$(git_command "$@")
    source=$(cat "$probe/source-worktree")
    admin=$(cat "$probe/source-admin")
    if { [ "$command" = add ] || [ "$command" = commit ]; } &&
       { [ "$PWD" = "$source" ] || has_arg "$source" "$@" || has_arg "$admin" "$@" ||
         has_arg "--work-tree=$source" "$@" || has_arg "--git-dir=$admin" "$@"; }; then
        printf '%s\n' "$command" >> "$probe/source-writes"
    fi
fi
# Leave every other hook visible when emulating missing reference-transaction support.
for arg do
    shift
    case "$arg" in
        core.hooksPath=*)
            hooks=${arg#*=}
            if [ -f "$hooks/reference-transaction" ]; then
                hooks=$(cd "$hooks" && pwd -P)
                without_reference=$(mktemp -d "$probe/hooks.XXXXXXXX")
                for hook in "$hooks"/* "$hooks"/.[!.]* "$hooks"/..?*; do
                    name=${hook##*/}
                    [ "$name" != reference-transaction ] || continue
                    [ -e "$hook" ] || [ -L "$hook" ] || continue
                    ln -s "$hook" "$without_reference/$name"
                done
                arg=core.hooksPath=$without_reference
            fi
            ;;
    esac
    set -- "$@" "$arg"
done
exec git "$@"
"#;

#[cfg(unix)]
const ISOLATED_GIT_CAPABILITY_TEST: &str = "ORNO_TEST_ISOLATED_GIT_CAPABILITY";

#[cfg(unix)]
async fn run_isolated_git_capability_test() {
    use std::os::unix::fs::PermissionsExt;

    use crate::util::child_guard::{ChildGuard, Finished};

    let temp = tempfile::tempdir().expect("isolated Git capability directory");
    let probe = temp.path().canonicalize().expect("absolute probe path");
    let original_path = std::env::var_os("PATH").expect("Git needs PATH");
    std::fs::write(
        probe.join("original-path"),
        original_path.as_encoded_bytes(),
    )
    .expect("save real Git lookup path");
    let shim = probe.join("git");
    std::fs::write(&shim, GIT_WITHOUT_REFERENCE_TRANSACTION_HOOK)
        .expect("write Git capability shim");
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700))
        .expect("make Git capability shim executable");
    let path = std::env::join_paths(
        std::iter::once(probe.clone()).chain(std::env::split_paths(&original_path)),
    )
    .expect("prepend Git capability shim to PATH");

    let thread = std::thread::current();
    let test = thread.name().expect("libtest case name");
    let mut command = tokio::process::Command::new(std::env::current_exe().expect("test binary"));
    command
        .args(["--exact", test, "--nocapture"])
        .env_clear()
        .env("PATH", path)
        .env("HOME", &probe)
        .env("XDG_CONFIG_HOME", &probe)
        .env("TMPDIR", &probe)
        .env(ISOLATED_GIT_CAPABILITY_TEST, &probe);
    let output = match ChildGuard::spawn(&mut command, None)
        .expect("start isolated Git capability case")
        .run_capped_within(64 * 1024, Some(Duration::from_secs(20)))
        .await
        .expect("collect isolated Git capability case")
    {
        Finished::Exited(output) => output,
        Finished::TimedOut { stdout, stderr } => panic!(
            "isolated Git capability case timed out: {test}\n{}\n{}",
            String::from_utf8_lossy(&stdout.bytes),
            String::from_utf8_lossy(&stderr.bytes)
        ),
    };
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{test}\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr.bytes)
    );
}

#[cfg(unix)]
#[rstest]
#[case::dirty(true)]
#[case::clean(false)]
#[tokio::test]
async fn merges_without_reference_transaction_hook(#[case] dirty: bool) {
    let Some(probe) = std::env::var_os(ISOLATED_GIT_CAPABILITY_TEST) else {
        run_isolated_git_capability_test().await;
        return;
    };
    check_merge_without_reference_transaction_hook(Path::new(&probe), dirty).await;
}

#[cfg(unix)]
async fn check_merge_without_reference_transaction_hook(probe: &Path, dirty: bool) {
    use crate::events::InMemorySink;
    use crate::node::{MergeBranch, MergeNodeRequest};

    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    let work = pending_commit_workspace(&fx, &base, false);
    let git = |args: &[&str]| test_repo::git(&work, args);
    prepare_source_without_guard(&work, probe, dirty);
    let hook_marker = configure_repository_hook_canary(&fx, probe);
    let config_path = fx.path().join(".git/config");
    let config_before = std::fs::read(&config_path).expect("read Git config before merge");
    let initial_head = git(&["rev-parse", "HEAD"]);
    let index_path = PathBuf::from(git(&["rev-parse", "--git-path", "index"]));
    let index_before = std::fs::read(&index_path).expect("read source index before merge");

    let source = MergeBranch {
        name: "source".into(),
        dir: work.clone(),
        base_sha: base,
    };
    let request = NodeRequest::Merge(Box::new(MergeNodeRequest {
        into: "orno/integrate".into(),
        branches: vec![source.clone()],
        verify: None,
        message: None,
    }));
    let merge = source_commit_executor(&fx, Arc::new(InMemorySink::new()));
    let result = merge.execute("run_test", "merge#1", request).await;

    let source_writes = probe.join("source-writes");
    assert!(
        !source_writes.exists(),
        "attempted to stage or commit the source on Git without the guard: {}",
        std::fs::read_to_string(source_writes).expect("read attempted source writes")
    );
    assert_eq!(
        std::fs::read(config_path).expect("read Git config after merge"),
        config_before,
        "merge changed the repository config"
    );
    assert!(!hook_marker.exists(), "merge enabled a repository hook");
    assert_eq!(git(&["symbolic-ref", "HEAD"]), SOURCE_COMMIT_REF);
    assert_eq!(git(&["rev-parse", SOURCE_COMMIT_REF]), initial_head);
    let published = fx.git(&["rev-parse", SOURCE_COMMIT_TARGET]);
    if dirty {
        assert_eq!(published, source.base_sha);
        assert_pending_source_unchanged(&work, &index_path, &index_before);
        assert_source_commit_guard_unavailable(result);
    } else {
        let response = result.expect("a manually committed source merges without the guard");
        assert_clean_source_published(&source, &initial_head, &published, &response);
    }
}

#[cfg(unix)]
fn configure_repository_hook_canary(fx: &Fixture, probe: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let marker = probe.join("repository-hook-ran");
    let quoted_marker = marker
        .to_str()
        .expect("hook marker path")
        .replace('\'', "'\"'\"'");
    let script = format!("#!/bin/sh\n: > '{quoted_marker}'\n");
    let hooks = fx.path().join(".git/repository-hooks");
    std::fs::create_dir(&hooks).expect("create repository hook directory");
    for name in ["pre-commit", "pre-merge-commit", "post-checkout"] {
        let hook = hooks.join(name);
        std::fs::write(&hook, &script).expect("write repository hook");
        std::fs::set_permissions(hook, std::fs::Permissions::from_mode(0o700))
            .expect("make repository hook executable");
    }
    fx.git(&[
        "config",
        "--local",
        "core.hooksPath",
        hooks.to_str().expect("repository hook path"),
    ]);
    marker
}

#[cfg(unix)]
fn prepare_source_without_guard(work: &Path, probe: &Path, dirty: bool) {
    let git = |args: &[&str]| test_repo::git(work, args);
    if dirty {
        let staged = work.join("staged.txt");
        std::fs::write(&staged, "staged only\n").expect("write staged-only file");
        git(&["add", "staged.txt"]);
        // Git could refresh this entry even though its contents did not change.
        std::fs::File::open(staged)
            .expect("open staged file")
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(3600))
            .expect("age the staged file's stat data");
    } else {
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", "manual source commit"]);
    }
    assert_eq!(
        git(&[
            "--no-optional-locks",
            "status",
            "--porcelain",
            "--untracked-files=all"
        ]),
        if dirty {
            "MM a.txt\nA  staged.txt\n?? pending.txt"
        } else {
            ""
        }
    );
    std::fs::write(
        probe.join("source-admin"),
        git(&["rev-parse", "--absolute-git-dir"]),
    )
    .expect("observe writes through the source Git directory");
    std::fs::write(
        probe.join("source-worktree"),
        work.as_os_str().as_encoded_bytes(),
    )
    .expect("observe writes to the source worktree");
}

#[cfg(unix)]
fn assert_pending_source_unchanged(work: &Path, index: &Path, before: &[u8]) {
    let git = |args: &[&str]| test_repo::git(work, args);
    assert_eq!(
        std::fs::read(index).expect("read source index after refusal"),
        before,
        "refusal changed the source index bytes"
    );
    assert_eq!(git(&["show", ":a.txt"]), "staged");
    assert_eq!(git(&["show", ":staged.txt"]), "staged only");
    assert_eq!(
        std::fs::read(work.join("a.txt")).expect("unstaged file"),
        b"working\n"
    );
    assert_eq!(
        std::fs::read(work.join("staged.txt")).expect("staged file"),
        b"staged only\n"
    );
    assert_eq!(
        std::fs::read(work.join("pending.txt")).expect("untracked file"),
        b"pending\n"
    );
}

#[cfg(unix)]
fn assert_clean_source_published(
    source: &crate::node::MergeBranch,
    initial_head: &str,
    published: &str,
    response: &NodeResponse,
) {
    let git = |args: &[&str]| test_repo::git(&source.dir, args);
    assert_ne!(initial_head, source.base_sha);
    assert_eq!(statuses(&response.output), pairs(&[("source", "merged")]));
    assert_eq!(response.output["head_sha"], published);
    assert_eq!(
        git(&["rev-parse", &format!("{published}^1")]),
        source.base_sha
    );
    assert_eq!(git(&["rev-parse", &format!("{published}^2")]), initial_head);
    assert_eq!(git(&["show", &format!("{published}:a.txt")]), "working");
    assert_eq!(
        git(&["show", &format!("{published}:pending.txt")]),
        "pending"
    );
}

#[cfg(unix)]
fn assert_source_commit_guard_unavailable(result: Result<NodeResponse, NodeError>) {
    use crate::error::MergeError;

    let error = result.expect_err("dirty source requires the prepared hook");
    let NodeError::Execution { source, .. } = error else {
        panic!("expected a merge execution error: {error:?}");
    };
    let error = source
        .downcast_ref::<MergeError>()
        .expect("typed merge error");
    // The variant does not exist on the baseline used for the runtime RED.
    let kind = format!("{error:?}");
    assert_eq!(
        kind.split_whitespace().next(),
        Some("SourceCommitGuardUnavailable"),
        "{kind}"
    );
    let guidance = error.to_string().to_lowercase();
    for word in ["source", "commit", "manual", "upgrad", "git"] {
        assert!(guidance.contains(word), "missing {word} in: {error}");
    }
}

#[cfg(unix)]
const TARGET_BRANCH_QUERY: [&str; 4] =
    ["branch", "--list", "--format=%(refname)", "orno/integrate"];

#[cfg(unix)]
#[tokio::test]
async fn a_merge_without_verify_keeps_the_target_absent_until_the_staged_merge() {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        run_git_probe(
            "execution::script_run::merge_tests::a_merge_without_verify_keeps_the_target_absent_until_the_staged_merge",
            r#"
if [ "$(git_command "$@")" = merge ] && ! has_arg --abort "$@" &&
   [ ! -e "$probe/paused" ]; then
    pause_git
fi
exec git "$@"
"#,
        )
        .await;
        return;
    };
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "checkout-only"]);
    assert_ne!(fx.git(&["rev-parse", "HEAD"]), base);
    assert!(fx.git(&TARGET_BRANCH_QUERY).is_empty());
    let s = merge_script(&format!(
        r#"const a = await mk("a", {base});
           const written = await put(a, "topic.txt", "topic");
           if (!written.ok) throw new Error(written.stderr);
           return {{ a, res: await ctx.merge({{ into, branches: [a] }}) }};"#,
        base = json!(base),
    ));

    let (done, target_before_merge, staged_head) =
        run_with_staged_merge_checkpoint(&fx, &s, Path::new(&probe)).await;

    let out = output(&done);
    assert_eq!(out["a"]["base_sha"], base);
    assert_eq!(statuses(&out["res"]), pairs(&[("a", "merged")]));
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(fx.git(&["show", "orno/integrate:topic.txt"]), "topic");
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one successful merge step: {events:?}");
    };
    assert_eq!(step["branch"], "a");
    assert_eq!(step["status"], "merged");
    assert_eq!(step["sha"], published);
    assert_eq!(out["res"]["results"][0]["sha"], published);
    assert_eq!(out["res"]["head_sha"], published);
    assert_eq!(staged_head, base, "staging starts at the recorded base");
    assert!(
        target_before_merge.is_empty(),
        "the target must stay absent until Git merges, found {target_before_merge}"
    );
}

#[cfg(unix)]
async fn run_with_staged_merge_checkpoint(
    fx: &Fixture,
    s: &Script,
    probe: &Path,
) -> (Finished, String, String) {
    let mut merging = std::pin::pin!(run(fx, s));
    let paused = probe.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&paused) => {},
        finished = &mut merging => panic!("merge finished before the staged Git merge: {:?}", finished.outcome),
    }
    let staging = staging_dirs(fx);
    let [staged] = staging.as_slice() else {
        panic!("expected one staging worktree at the Git merge: {staging:?}");
    };
    let repo = fx.path();
    let (target_before_merge, staged_head) = tokio::time::timeout(Duration::from_secs(5), async {
        let target = crate::util::git::checked(&repo, &TARGET_BRANCH_QUERY)
            .await
            .expect("read target during the staged Git merge");
        let head = crate::util::git::checked(staged, &["rev-parse", "--verify", "HEAD"])
            .await
            .expect("read staging HEAD before Git merges");
        (target, head)
    })
    .await
    .expect("observe Git refs before releasing the checkpoint");
    std::fs::write(probe.join("resume"), []).expect("allow Git to merge");

    let done = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("Git merge finishes after release");
    (done, target_before_merge, staged_head)
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum SourceSwitch {
    DifferentCommit,
    SameCommit,
    AfterCleanStatus,
    AfterDirtyStatus,
}

#[cfg(unix)]
impl SourceSwitch {
    fn has_pending(self) -> bool {
        !matches!(self, Self::AfterCleanStatus)
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_source_switch_after_validation_refuses_commit_and_publication() {
    run_source_switch(
        SourceSwitch::DifferentCommit,
        "execution::script_run::merge_tests::a_source_switch_after_validation_refuses_commit_and_publication",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_same_commit_source_switch_refuses_the_pending_commit() {
    run_source_switch(
        SourceSwitch::SameCommit,
        "execution::script_run::merge_tests::a_same_commit_source_switch_refuses_the_pending_commit",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_source_switch_after_clean_status_refuses_publication() {
    run_source_switch(
        SourceSwitch::AfterCleanStatus,
        "execution::script_run::merge_tests::a_source_switch_after_clean_status_refuses_publication",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_source_switch_after_dirty_status_refuses_the_pending_commit() {
    run_source_switch(
        SourceSwitch::AfterDirtyStatus,
        "execution::script_run::merge_tests::a_source_switch_after_dirty_status_refuses_the_pending_commit",
    )
    .await;
}

#[cfg(unix)]
async fn run_source_switch(change: SourceSwitch, test: &str) {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        let command = match change {
            SourceSwitch::AfterCleanStatus | SourceSwitch::AfterDirtyStatus => {
                r#"
case "$(git_command "$@")" in
    merge-base)
        if has_arg --is-ancestor "$@"; then
            git "$@"
            : > "$probe/ancestry-checked"
            exit 0
        fi
        ;;
    status)
        if [ -e "$probe/ancestry-checked" ] && [ ! -e "$probe/paused" ]; then
            source_dir=$(cat "$probe/source-dir")
            if { has_arg "$source_dir" "$@" || has_arg "--work-tree=$source_dir" "$@"; } &&
               { has_arg --porcelain "$@" || has_arg --porcelain=v1 "$@"; }; then
                git "$@" > "$probe/status-output"
                pause_git
                exec cat "$probe/status-output"
            fi
        fi
        ;;
esac
exec git "$@"
"#
            },
            SourceSwitch::DifferentCommit | SourceSwitch::SameCommit => {
                r#"
if [ "$(git_command "$@")" = merge-base ] && has_arg --is-ancestor "$@" &&
   [ ! -e "$probe/paused" ]; then
    git "$@"
    pause_git
    exit 0
fi
exec git "$@"
"#
            },
        };
        run_git_probe(test, command).await;
        return;
    };
    probe_source_switch(Path::new(&probe), change).await;
}

#[cfg(unix)]
fn source_switch_script(base: &str, pending: bool) -> Script {
    merge_script(&format!(
        r#"const a = await mk("source", {base});
           const changed = await ctx.cmd.sh(
             ["echo intended > intended.txt && git add intended.txt && git commit -qm intended"],
             {{ workspace: a }});
           if (!changed.ok) throw new Error(changed.stderr);
           if ({pending}) {{
               const written = await put(a, "pending.txt", "keep");
               if (!written.ok) throw new Error(written.stderr);
           }}
           try {{ await ctx.merge({{ into, branches: [a] }}); }}
           catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
           return {{ kind: "unexpected-success" }};"#,
        base = json!(base)
    ))
}

#[cfg(unix)]
fn source_switch_fixture() -> (Fixture, String, String) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    std::fs::write(fx.path().join("replacement.txt"), "replacement\n").expect("write replacement");
    fx.git(&["add", "replacement.txt"]);
    fx.git(&["commit", "-qm", "replacement"]);
    let other_commit = fx.git(&["rev-parse", "HEAD"]);
    (fx, base, other_commit)
}

#[cfg(unix)]
async fn probe_source_switch(probe: &Path, change: SourceSwitch) {
    let (fx, base, other_commit) = source_switch_fixture();
    let work = fx.run_dir().join("source");
    std::fs::write(
        probe.join("source-dir"),
        work.as_os_str().as_encoded_bytes(),
    )
    .expect("save the intended source path for the Git probe");
    let pending = change.has_pending();
    let s = source_switch_script(&base, pending);
    let mut merging = std::pin::pin!(run(&fx, &s));
    let paused = probe.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&paused) => {},
        finished = &mut merging => panic!("merge finished before the source checkpoint: {:?}", finished.outcome),
    }
    if matches!(
        change,
        SourceSwitch::AfterCleanStatus | SourceSwitch::AfterDirtyStatus
    ) {
        assert!(probe.join("ancestry-checked").exists());
        let status =
            std::fs::read_to_string(probe.join("status-output")).expect("observed Git status");
        assert_eq!(
            status.trim_end(),
            if pending { "?? pending.txt" } else { "" }
        );
    }
    let (intended, replacement) = switch_validated_source(&work, change, &other_commit);
    std::fs::write(probe.join("resume"), []).expect("allow merge to continue");

    let done = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("source switch settles the merge");
    let out = output(&done);
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert!(
        out["message"]
            .as_str()
            .expect("source diagnostic")
            .contains("source")
    );
    assert!(steps(&done).is_empty());
    assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), base);
    assert_eq!(fx.git(&["rev-parse", "orno/run_test/source"]), intended);
    assert_eq!(fx.git(&["rev-parse", "replacement"]), replacement);
    assert_eq!(
        test_repo::git(&work, &["symbolic-ref", "HEAD"]),
        "refs/heads/replacement"
    );
    assert_source_worktree_status(&work, pending);
}

#[cfg(unix)]
fn switch_validated_source(
    work: &Path,
    change: SourceSwitch,
    other_commit: &str,
) -> (String, String) {
    let intended = test_repo::git(work, &["rev-parse", "HEAD"]);
    assert_ne!(intended, other_commit);
    assert_eq!(
        test_repo::git(work, &["symbolic-ref", "HEAD"]),
        "refs/heads/orno/run_test/source"
    );
    assert_eq!(
        test_repo::git(work, &["show", "HEAD:intended.txt"]),
        "intended"
    );
    assert_source_worktree_status(work, change.has_pending());
    let replacement = if matches!(
        change,
        SourceSwitch::SameCommit | SourceSwitch::AfterDirtyStatus
    ) {
        &intended
    } else {
        other_commit
    };
    test_repo::git(work, &["branch", "replacement", replacement]);
    test_repo::git(work, &["checkout", "-q", "replacement"]);
    assert_eq!(
        test_repo::git(work, &["symbolic-ref", "HEAD"]),
        "refs/heads/replacement"
    );
    assert_eq!(test_repo::git(work, &["rev-parse", "HEAD"]), replacement);
    let replacement = replacement.to_owned();
    (intended, replacement)
}

#[cfg(unix)]
fn assert_source_worktree_status(work: &Path, pending: bool) {
    assert_eq!(
        test_repo::git(work, &["status", "--porcelain"]),
        if pending { "?? pending.txt" } else { "" }
    );
    if pending {
        assert_eq!(
            std::fs::read_to_string(work.join("pending.txt")).expect("pending file"),
            "keep\n"
        );
    }
}

#[cfg(unix)]
fn switch_later_source_during_verify(
    base: &str,
    later: &Path,
    acknowledgment: &Path,
    replacement: &str,
) -> Script {
    let verifier = r#"
        set -eu
        if [ -e "$2" ]; then exit 0; fi
        test "$(cat first.txt)" = first
        test ! -e intended.txt
        test ! -e replacement.txt
        test "$(git rev-parse --abbrev-ref HEAD)" = HEAD
        test "$(git -C "$1" symbolic-ref HEAD)" = refs/heads/orno/run_test/later
        status=$(git -C "$1" status --porcelain)
        test -z "$status"
        test "$(git -C "$1" show HEAD:intended.txt)" = intended
        intended=$(git -C "$1" rev-parse HEAD)
        test "$intended" != "$3"
        git -C "$1" -c core.hooksPath=/dev/null checkout -q replacement
        test "$(git -C "$1" symbolic-ref HEAD)" = refs/heads/replacement
        switched=$(git -C "$1" rev-parse HEAD)
        test "$switched" = "$3"
        test "$(git -C "$1" show HEAD:replacement.txt)" = replacement
        status=$(git -C "$1" status --porcelain)
        test -z "$status"
        printf '%s\n%s\n' "$intended" "$switched" > "$2"
    "#;
    merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base});
               const b = await mk("later", {base});
               const first = await ctx.cmd.sh(
                 ["echo first > first.txt && git add first.txt && git commit -qm first"],
                 {{ workspace: a }});
               const later = await ctx.cmd.sh(
                 ["echo intended > intended.txt && git add intended.txt && git commit -qm intended"],
                 {{ workspace: b }});
               if (!first.ok || !later.ok) throw new Error("source setup failed");
               try {{ await ctx.merge({{ into, branches: [a, b], verify: "check" }}); }}
               catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
               return {{ kind: "unexpected-success" }};"#,
            base = json!(base),
        ),
        Some(json!({
            "argv": ["sh", "-c", verifier, "verify", later, acknowledgment, replacement],
            "timeout_secs": 5,
        })),
    )
}

#[cfg(unix)]
#[tokio::test]
async fn a_verifier_switching_a_prepared_later_source_refuses_to_land_it() {
    let (fx, base, replacement) = source_switch_fixture();
    fx.git(&["branch", "replacement", &replacement]);
    let later = fx.run_dir().join("later");
    let acknowledgment = fx.path().join(".git/first-verified");
    let s = switch_later_source_during_verify(&base, &later, &acknowledgment, &replacement);
    let done = run(&fx, &s).await;

    let out = output(&done);
    let seen = std::fs::read_to_string(acknowledgment).expect("A's verifier confirmed B's switch");
    let [intended, switched] = seen.lines().collect::<Vec<_>>()[..] else {
        panic!("expected both observed source SHAs: {seen:?}");
    };
    assert_ne!(intended, switched);
    assert_eq!(switched, replacement);
    assert_eq!(out["kind"], "executor_error", "{out}");
    let diagnostic = out["message"].as_str().expect("source diagnostic");
    assert!(
        diagnostic.contains("source") && diagnostic.contains("later"),
        "{diagnostic}"
    );

    let merged: Vec<_> = steps(&done)
        .into_iter()
        .filter(|step| step["status"] == "merged")
        .collect();
    let [first] = merged.as_slice() else {
        panic!("only A should land: {merged:?}");
    };
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(first["branch"], "a");
    assert_eq!(first["sha"], published);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), base);
    assert_eq!(fx.git(&["show", "orno/integrate:first.txt"]), "first");
    let files = files_in(&fx, "orno/integrate");
    assert!(!files.iter().any(|file| file == "intended.txt"));
    assert!(!files.iter().any(|file| file == "replacement.txt"));
    let history = fx.git(&["rev-list", &published]);
    assert!(
        history
            .lines()
            .all(|sha| sha != intended && sha != replacement)
    );
    assert_eq!(fx.git(&["rev-parse", &format!("{intended}^")]), base);
    assert_eq!(fx.git(&["rev-parse", &format!("{replacement}^")]), base);
    assert_later_source_preserved(&fx, &later, intended, &replacement);
}

#[cfg(unix)]
fn assert_later_source_preserved(fx: &Fixture, later: &Path, intended: &str, replacement: &str) {
    assert_eq!(
        fx.git(&["rev-parse", "refs/heads/orno/run_test/later"]),
        intended
    );
    assert_eq!(
        fx.git(&["rev-parse", "refs/heads/replacement"]),
        replacement
    );
    assert_eq!(
        fx.git(&["show", &format!("{intended}:intended.txt")]),
        "intended"
    );
    assert_eq!(
        test_repo::git(later, &["symbolic-ref", "HEAD"]),
        "refs/heads/replacement"
    );
    assert_eq!(test_repo::git(later, &["rev-parse", "HEAD"]), replacement);
    assert_source_worktree_status(later, false);
    assert_eq!(
        test_repo::git(later, &["show", "HEAD:replacement.txt"]),
        "replacement"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_verified_merge_preserves_a_target_created_during_ref_publication() {
    probe_ref_publication(
        false,
        "execution::script_run::merge_tests::a_verified_merge_preserves_a_target_created_during_ref_publication",
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn a_verified_merge_preserves_a_target_advanced_during_ref_publication() {
    probe_ref_publication(
        true,
        "execution::script_run::merge_tests::a_verified_merge_preserves_a_target_advanced_during_ref_publication",
    )
    .await;
}

#[cfg(unix)]
async fn probe_ref_publication(existing: bool, test: &str) {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        run_git_probe(
            test,
            r#"
if [ "$(git_command "$@")" = update-ref ] && has_arg refs/heads/orno/integrate "$@" &&
   [ -e "$probe/verified" ]; then
    pause_git
fi
exec git "$@"
"#,
        )
        .await;
        return;
    };
    race_verified_ref_write(Path::new(&probe), existing, RefWriteCheckpoint::UpdateRef).await;
}

#[cfg(unix)]
#[rstest]
#[case::missing(false)]
#[case::existing(true)]
#[tokio::test]
async fn a_merge_preserves_a_competing_target_written_before_verify_returns(
    #[case] existing: bool,
) {
    let probe = tempfile::tempdir().expect("verifier probe");
    race_verified_ref_write(probe.path(), existing, RefWriteCheckpoint::Verifying).await;
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum RefWriteCheckpoint {
    Verifying,
    UpdateRef,
}

#[cfg(unix)]
fn verified_publication_script(base: &str, probe: &Path, wait_for_writer: bool) -> Script {
    let verifier = r#"
        set -eu
        test "$(cat topic.txt)" = topic
        test "$(git rev-parse --abbrev-ref HEAD)" = HEAD
        : > "$1/verified"
        if [ "$2" = wait ]; then
            polls=0
            while [ ! -e "$1/resume" ]; do
                polls=$((polls + 1))
                [ "$polls" -lt 1000 ] || exit 124
                sleep 0.01
            done
        fi
        : > "$1/verify-returning"
    "#;
    merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base});
               const written = await put(a, "topic.txt", "topic");
               if (!written.ok) throw new Error(written.stderr);
               try {{ await ctx.merge({{ into, branches: [a], verify: "check" }}); }}
               catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
               return {{ kind: "unexpected-success" }};"#,
            base = json!(base),
        ),
        Some(json!({
            "argv": ["sh", "-c", verifier, "verify", probe, if wait_for_writer { "wait" } else { "done" }],
        })),
    )
}

#[cfg(unix)]
async fn write_competing_target(repo: &Path, competing_tip: &str) -> String {
    use crate::util::git;

    tokio::time::timeout(Duration::from_secs(5), async {
        let prior = git::checked(
            repo,
            &[
                "branch",
                "--list",
                "--format=%(objectname)",
                "orno/integrate",
            ],
        )
        .await
        .expect("read the publication target before the competing write");
        git::checked(repo, &["branch", "-f", "orno/integrate", competing_tip])
            .await
            .expect("independent Git writer updates the publication target");
        let written = git::checked(repo, &["rev-parse", "refs/heads/orno/integrate"])
            .await
            .expect("read the competing tip at the publication target");
        assert_eq!(written, competing_tip);
        prior
    })
    .await
    .expect("independent Git writer finishes before its deadline")
}

#[cfg(unix)]
async fn race_verified_ref_write(probe: &Path, existing: bool, checkpoint: RefWriteCheckpoint) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &base]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "competing tip"]);
    let competing_tip = fx.git(&["rev-parse", "HEAD"]);
    assert_ne!(base, competing_tip);
    let verifying = matches!(checkpoint, RefWriteCheckpoint::Verifying);
    let marker = probe.join(if verifying { "verified" } else { "paused" });
    let s = verified_publication_script(&base, probe, verifying);
    let mut merging = std::pin::pin!(run(&fx, &s));
    tokio::select! {
        () = wait_for_git_checkpoint(&marker) => {},
        finished = &mut merging => panic!("merge finished before the {} checkpoint: {:?}", marker.display(), finished.outcome),
    }
    assert!(
        probe.join("verified").exists(),
        "verification checked the detached staged merge"
    );
    let verifier_returning = probe.join("verify-returning");
    assert_eq!(verifier_returning.exists(), !verifying);
    let prior = write_competing_target(&fx.path(), &competing_tip).await;
    std::fs::write(probe.join("resume"), []).expect("release the ref write");

    let done = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("the competing write settles the merge");
    assert!(
        verifier_returning.exists(),
        "verification completed after the probe"
    );
    let out = output(&done);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), competing_tip);
    assert!(!files_in(&fx, "orno/integrate").contains(&"topic.txt".to_string()));
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert!(
        out["message"]
            .as_str()
            .expect("ref update error")
            .contains("orno/integrate")
    );
    assert!(steps(&done).is_empty());
    assert_eq!(
        prior,
        if existing { base.as_str() } else { "" },
        "the pre-publication target must still match its initial state"
    );
}

#[rstest]
#[case::absent(false)]
#[case::existing(true)]
#[tokio::test]
async fn u5b_successful_verifier_cannot_replace_the_staged_commit(#[case] existing: bool) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["commit", "-q", "--allow-empty", "-m", "target base"]);
    let target = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &target]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "replacement tip"]);
    let replacement = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base});
               const committed = await ctx.cmd.sh(
                 ["echo intended > intended.txt && git add intended.txt && git commit -qm intended"],
                 {{ workspace: a }});
               if (!committed.ok) throw new Error(committed.stderr);
               return await ctx.merge({{ into, branches: [a], verify: "check" }});"#,
            base = json!(base),
        ),
        Some(json!({ "argv": ["sh", "-ec", r#"
            test "$(cat intended.txt)" = intended
            git switch --detach refs/heads/main
            test -z "$(git branch --show-current)"
            test ! -e intended.txt
            git rev-parse HEAD > "$(git rev-parse --git-common-dir)/detached-verified"
        "#] })),
    );

    let done = run(&fx, &s).await;

    assert_eq!(
        std::fs::read_to_string(fx.path().join(".git/detached-verified"))
            .expect("the successful verifier replaced detached HEAD")
            .trim(),
        replacement
    );
    let out = output(&done);
    let actual_target = fx.git(&[
        "branch",
        "--list",
        "--format=%(objectname)",
        "orno/integrate",
    ]);
    assert_eq!(actual_target, if existing { target.as_str() } else { "" });
    assert_eq!(statuses(&out), pairs(&[("a", "verify_failed")]));
    assert_eq!(out["head_sha"], if existing { target } else { base });
    assert!(out["results"][0].get("sha").is_none());
    let events = steps(&done);
    let [step] = events.as_slice() else {
        panic!("expected one merge step: {events:?}");
    };
    assert_eq!(step["branch"], "a");
    assert_eq!(step["status"], "verify_failed");
    assert!(step["sha"].is_null());
}

const VERIFIER_BRANCH: &str = "refs/heads/verifier-topic";

#[tokio::test]
async fn u5b_failed_verifier_leaves_its_branch_intact_and_the_queue_continues() {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    let s = merge_script_with_check(
        r#"const a = await mk("a"); const b = await mk("b");
           const first = await ctx.cmd.sh(
             ["echo blocked > blocked.txt && git add blocked.txt && git commit -qm blocked"],
             { workspace: a });
           const second = await ctx.cmd.sh(
             ["echo later > later.txt && git add later.txt && git commit -qm later"],
             { workspace: b });
           if (!first.ok || !second.ok) throw new Error("source commits failed");
           return await ctx.merge({ into, branches: [a, b], verify: "check" });"#,
        Some(json!({ "argv": ["sh", "-ec", r#"
            if test -e blocked.txt; then
                git switch -c verifier-topic
                test "$(git symbolic-ref HEAD)" = refs/heads/verifier-topic
                git rev-parse HEAD > "$(git rev-parse --git-common-dir)/attached-verified"
                exit 7
            fi
            test "$(cat later.txt)" = later
        "#] })),
    );

    let done = run(&fx, &s).await;

    let rejected = std::fs::read_to_string(fx.path().join(".git/attached-verified"))
        .expect("the failing verifier attached HEAD");
    let rejected = rejected.trim();
    assert_eq!(
        fx.git(&["show", &format!("{rejected}:blocked.txt")]),
        "blocked"
    );
    assert_eq!(
        fx.git(&["rev-parse", VERIFIER_BRANCH]),
        rejected,
        "rewinding staging moved the verifier's branch"
    );

    let out = output(&done);
    assert_eq!(
        statuses(&out),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let published = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(out["head_sha"], published);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), base);
    assert_eq!(fx.git(&["show", "orno/integrate:later.txt"]), "later");
    assert!(!files_in(&fx, "orno/integrate").contains(&"blocked.txt".to_string()));
}

#[tokio::test]
async fn u5b_reusing_attached_retained_staging_leaves_its_branch_intact() {
    let fx = Fixture::new();
    let first = merge_script(
        r#"const a = await mk("a");
           const committed = await ctx.cmd.sh(
             ["echo first > first.txt && git add first.txt && git commit -qm first"], { workspace: a });
           if (!committed.ok) throw new Error(committed.stderr);
           await ctx.merge({ into, branches: [a] });
           throw new Error("retain staging for the next invocation");"#,
    );

    let retained = run(&fx, &first).await;

    assert!(
        matches!(&retained.outcome.error, Some(RunFailure::Exception { message, .. })
        if message.contains("retain staging for the next invocation"))
    );
    assert_eq!(steps(&retained)[0]["status"], "merged");
    let first_tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    let paths = staging_dirs(&fx);
    let [staging] = paths.as_slice() else {
        panic!("expected one retained staging worktree: {paths:?}");
    };
    let git = |args: &[&str]| test_repo::git(staging, args);
    assert_eq!(git(&["rev-parse", "HEAD"]), first_tip);
    git(&["switch", "-c", "verifier-topic"]);
    std::fs::write(staging.join("verifier.txt"), "keep this branch\n").expect("verifier change");
    git(&["add", "verifier.txt"]);
    git(&["commit", "-qm", "verifier's own commit"]);
    let attached = git(&["rev-parse", "HEAD"]);
    assert_ne!(attached, first_tip);

    let second = merge_script(
        r#"const b = await mk("b");
           const committed = await ctx.cmd.sh(
             ["echo later > later.txt && git add later.txt && git commit -qm later"], { workspace: b });
           if (!committed.ok) throw new Error(committed.stderr);
           return await ctx.merge({ into, branches: [b] });"#,
    );
    let done = run(&fx, &second).await;

    assert_eq!(fx.git(&["rev-parse", VERIFIER_BRANCH]), attached);
    let out = output(&done);
    assert_eq!(statuses(&out), pairs(&[("b", "merged")]));
    assert_eq!(out["head_sha"], fx.git(&["rev-parse", EXISTING_TARGET]));
    assert_eq!(fx.git(&["rev-parse", "orno/integrate^1"]), first_tip);
    assert_eq!(fx.git(&["show", "orno/integrate:later.txt"]), "later");
    assert!(!files_in(&fx, "orno/integrate").contains(&"verifier.txt".to_string()));
}

#[cfg(unix)]
#[tokio::test]
async fn u5b_source_refusal_preserves_the_real_split_index() {
    use crate::error::MergeError;
    use crate::events::InMemorySink;
    use crate::node::MergeBranch;

    if std::env::var_os(ISOLATED_SOURCE_COMMIT_TEST).is_none() {
        run_isolated_source_commit_test().await;
        return;
    }
    let fx = Fixture::new();
    fx.git(&["config", "core.logAllRefUpdates", "true"]);
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    fx.git(&["branch", "replacement", &base]);
    let source = MergeBranch {
        name: "source".into(),
        dir: pending_commit_workspace(&fx, &base, false),
        base_sha: base,
    };
    let work = &source.dir;
    let git = |args: &[&str]| test_repo::git(work, args);
    git(&["update-index", "--split-index"]);
    fx.git(&["config", "core.splitIndex", "true"]);
    fx.git(&["config", "splitIndex.maxPercentChange", "0"]);
    fx.git(&["config", "splitIndex.sharedIndexExpire", "now"]);
    let shared = git(&["rev-parse", "--shared-index-path"]);
    assert!(!shared.is_empty(), "the real index must use a shared base");
    let shared = work.join(shared);
    assert!(shared.is_file(), "the real index's shared base must exist");
    let index_before = git(&["ls-files", "--stage"]);
    assert_eq!(git(&["show", ":a.txt"]), "staged");

    let probe = configure_source_signing_checkpoint(&fx);
    let sink = Arc::new(InMemorySink::new());
    let merge = source_commit_executor(&fx, sink.clone());
    let (result, before) = merge_at_source_signing(&merge, &source, probe.path(), true).await;

    assert_source_commit_refs_preserved(&source, &before);
    assert!(
        shared.is_file(),
        "private staging removed the real index's shared base"
    );
    assert_pending_commit_preserved(work, &index_before);
    assert_eq!(git(&["show", ":a.txt"]), "staged");
    assert!(
        matches!(
            &result,
            Err(NodeError::Execution { source, .. })
                if matches!(source.downcast_ref::<MergeError>(), Some(MergeError::SourceChanged { name }) if name == "source")
        ),
        "{result:?}"
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|entry| matches!(entry.event, Event::MergeStep { .. }))
    );
}

#[cfg(unix)]
const PAUSE_AFTER_SOURCE_REF_UPDATE: &str = r#"
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
case "$(git_command "$@")" in
    commit|update-ref)
        if [ -e "$probe/after-source-ref" ]; then
            result=0
            git "$@" || result=$?
            workspace=$(cat "$probe/workspace")
            old=$(cat "$probe/source-base")
            if [ "$(git -C "$workspace" rev-parse HEAD)" != "$old" ]; then
                pause_git
            fi
            exit "$result"
        fi
        ;;
esac
exec git "$@"
"#;

#[cfg(unix)]
#[rstest]
#[case::install_failure(false)]
#[case::cancelled(true)]
#[tokio::test]
async fn u5b_interrupted_source_index_install_recovers_on_retry(#[case] cancel: bool) {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        let thread = std::thread::current();
        run_git_probe(
            thread.name().expect("libtest case name"),
            PAUSE_AFTER_SOURCE_REF_UPDATE,
        )
        .await;
        return;
    };
    check_interrupted_source_index_install(Path::new(&probe), cancel).await;
}

#[cfg(unix)]
fn source_merge_request(source: &crate::node::MergeBranch) -> NodeRequest {
    use crate::node::MergeNodeRequest;

    NodeRequest::Merge(Box::new(MergeNodeRequest {
        into: "orno/integrate".into(),
        branches: vec![source.clone()],
        verify: None,
        message: None,
    }))
}

#[cfg(unix)]
async fn check_interrupted_source_index_install(probe: &Path, cancel: bool) {
    use crate::events::InMemorySink;
    use crate::node::MergeBranch;

    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &base]);
    let source = MergeBranch {
        name: "source".into(),
        dir: pending_commit_workspace(&fx, &base, false),
        base_sha: base,
    };
    let work = &source.dir;
    let git = |args: &[&str]| test_repo::git(work, args);
    let index_before = git(&["ls-files", "--stage"]);
    assert_pending_commit_preserved(work, &index_before);
    assert_eq!(git(&["show", ":a.txt"]), "staged");

    let signer = configure_source_signing_checkpoint(&fx);
    let sink = Arc::new(InMemorySink::new());
    let merge = source_commit_executor(&fx, sink.clone());
    let (obstruction, failed) =
        interrupt_source_index_install(&merge, &source, signer.path(), probe, cancel).await;
    let published = assert_source_install_cutoff(&source, &sink, failed);

    obstruction.remove();
    assert_eq!(git(&["show", ":a.txt"]), "staged");
    assert_eq!(git(&["ls-files", "--stage"]), index_before);
    assert_interrupted_source_files(work);
    assert_source_index_recovery(&fx, &source, &published).await;
}

#[cfg(unix)]
struct SourceIndexObstruction {
    index: PathBuf,
    parked: PathBuf,
    original: Vec<u8>,
}

#[cfg(unix)]
impl SourceIndexObstruction {
    fn place(work: &Path) -> Self {
        let index = PathBuf::from(test_repo::git(
            work,
            &["rev-parse", "--path-format=absolute", "--git-path", "index"],
        ));
        let original = std::fs::read(&index).expect("snapshot the real source index");
        let parked = index.with_file_name("fixture-original-index");
        std::fs::rename(&index, &parked).expect("park the original index during the obstruction");
        // The child directory also blocks mv when it interprets index as a destination directory.
        std::fs::create_dir_all(index.join("index")).expect("obstruct installing a real index");
        Self {
            index,
            parked,
            original,
        }
    }

    fn assert_present(&self) {
        assert!(
            self.index.is_dir(),
            "a real index was installed before cancellation"
        );
        assert_eq!(
            std::fs::read(&self.parked).expect("parked staged index"),
            self.original
        );
    }

    fn remove(self) {
        self.assert_present();
        std::fs::remove_dir_all(&self.index).expect("remove the fixture's index obstruction");
        std::fs::rename(self.parked, self.index).expect("restore the original user index");
    }
}

#[cfg(unix)]
async fn interrupt_source_index_install(
    merge: &crate::node::MergeExecutor,
    source: &crate::node::MergeBranch,
    signer: &Path,
    probe: &Path,
    cancel: bool,
) -> (
    SourceIndexObstruction,
    Option<Result<NodeResponse, NodeError>>,
) {
    let work = &source.dir;
    let armed = probe.join("after-source-ref");
    if cancel {
        std::fs::write(probe.join("workspace"), work.as_os_str().as_encoded_bytes())
            .expect("save the source path");
        std::fs::write(probe.join("source-base"), &source.base_sha)
            .expect("save the old source tip");
        std::fs::write(&armed, []).expect("arm the post-ref checkpoint");
    }

    let mut merging = Box::pin(merge.execute("run_test", "merge#1", source_merge_request(source)));
    let signing = signer.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&signing) => {},
        result = &mut merging => panic!("merge finished before signing: {result:?}"),
    }
    let git = |args: &[&str]| test_repo::git(work, args);
    assert_pending_commit_payload(work, signer, &source.base_sha);
    assert_eq!(git(&["rev-parse", "HEAD"]), source.base_sha);
    assert_eq!(git(&["rev-parse", SOURCE_COMMIT_TARGET]), source.base_sha);

    let obstruction = SourceIndexObstruction::place(work);
    std::fs::write(signer.join("resume"), []).expect("release source signing");

    if !cancel {
        let failed = tokio::time::timeout(Duration::from_secs(5), merging)
            .await
            .expect("index install reports its failure");
        return (obstruction, Some(failed));
    }
    let paused = probe.join("paused");
    tokio::select! {
        () = wait_for_git_checkpoint(&paused) => {},
        result = &mut merging => panic!("merge finished before cancellation checkpoint: {result:?}"),
    }
    assert_ne!(git(&["rev-parse", SOURCE_COMMIT_REF]), source.base_sha);
    assert_eq!(git(&["rev-parse", SOURCE_COMMIT_TARGET]), source.base_sha);
    obstruction.assert_present();
    assert_interrupted_source_files(work);
    drop(merging);
    std::fs::remove_file(armed).expect("disarm the checkpoint");
    (obstruction, None)
}

#[cfg(unix)]
fn assert_interrupted_source_files(work: &Path) {
    assert_eq!(
        std::fs::read(work.join("a.txt")).expect("unstaged file"),
        b"working\n"
    );
    assert_eq!(
        std::fs::read(work.join("pending.txt")).expect("pending file"),
        b"pending\n"
    );
}

#[cfg(unix)]
fn assert_source_install_cutoff(
    source: &crate::node::MergeBranch,
    sink: &crate::events::InMemorySink,
    failed: Option<Result<NodeResponse, NodeError>>,
) -> String {
    use crate::error::MergeError;

    let git = |args: &[&str]| test_repo::git(&source.dir, args);
    let published = git(&["rev-parse", SOURCE_COMMIT_REF]);
    assert_ne!(
        published, source.base_sha,
        "the source ref has already advanced"
    );
    assert_eq!(git(&["rev-parse", "HEAD"]), published);
    assert_eq!(git(&["rev-parse", "HEAD^"]), source.base_sha);
    assert_eq!(git(&["show", "HEAD:a.txt"]), "working");
    assert_eq!(git(&["show", "HEAD:pending.txt"]), "pending");
    assert_eq!(git(&["rev-parse", SOURCE_COMMIT_TARGET]), source.base_sha);
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|entry| matches!(entry.event, Event::MergeStep { .. }))
    );
    if let Some(result) = failed {
        assert!(
            matches!(
                &result,
                Err(NodeError::Execution { source, .. })
                    if matches!(source.downcast_ref::<MergeError>(),
                        Some(MergeError::SourceCommitIndexInstall { name, sha, .. })
                        if name == "source" && sha == &published)
            ),
            "{result:?}"
        );
    }
    published
}

#[cfg(unix)]
async fn assert_source_index_recovery(
    fx: &Fixture,
    source: &crate::node::MergeBranch,
    published: &str,
) {
    use crate::events::InMemorySink;

    let recovery = source_commit_executor(fx, Arc::new(InMemorySink::new()));
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        recovery.execute("run_test", "merge#2", source_merge_request(source)),
    )
    .await
    .expect("recovery finishes")
    .expect("retry recovers the source index and lands the existing source commit");
    let git = |args: &[&str]| test_repo::git(&source.dir, args);
    assert_eq!(git(&["rev-parse", SOURCE_COMMIT_REF]), published);
    assert_eq!(git(&["rev-parse", "orno/integrate^1"]), source.base_sha);
    assert_eq!(git(&["rev-parse", "orno/integrate^2"]), published);
    assert_eq!(git(&["show", "orno/integrate:a.txt"]), "working");
    assert_eq!(git(&["show", "orno/integrate:pending.txt"]), "pending");
    assert_eq!(git(&["status", "--porcelain", "--untracked-files=all"]), "");
    assert_eq!(statuses(&response.output), pairs(&[("source", "merged")]));
    assert_eq!(
        response.output["head_sha"],
        git(&["rev-parse", SOURCE_COMMIT_TARGET])
    );
}
