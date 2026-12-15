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
        "git rev-parse refs/heads/orno/integrate > \"$(git rev-parse --git-common-dir)/seen\""] });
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
    let before = checkout_state(&fx);
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "fb.txt", "B");
           return { a, res: await ctx.merge({ into, branches: [a, b], verify: "check" }) };"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    let res = &out["res"];
    assert_eq!(statuses(res), pairs(&[("a", "merged"), ("b", "merged")]));
    let tip = fx.git(&["rev-parse", "orno/integrate"]);
    assert_eq!(res["head_sha"], json!(tip));
    assert_eq!(res["results"][1]["sha"], json!(tip));
    let files = files_in(&fx, "orno/integrate");
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fb.txt".to_string()));
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1^1"]),
        out["a"]["base_sha"].as_str().expect("base"),
        "a new target starts at the first worktree's base"
    );
    assert_eq!(checkout_state(&fx), before);
    assert!(!files_in(&fx, "HEAD").contains(&"fa.txt".to_string()));
    let kinds: Vec<_> = steps(&done).iter().map(|e| e["branch"].clone()).collect();
    assert_eq!(kinds, [json!("a"), json!("b")]);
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
    assert_eq!(
        statuses(&output(&recorded)),
        pairs(&[("a", "merged"), ("b", "verify_failed")])
    );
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

#[tokio::test]
async fn the_target_moves_only_after_verify_passes() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return { a, res: await ctx.merge({ into, branches: [a], verify: "seen" }) };"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(statuses(&out["res"]), pairs(&[("a", "merged")]));
    let seen = std::fs::read_to_string(fx.path().join(".git/seen")).expect("verify ran");
    assert_eq!(seen.trim(), out["a"]["base_sha"].as_str().expect("base"));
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
