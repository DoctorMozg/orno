//! `ctx.worktree.create` through the runner, against real git in a scratch
//! repository.

use std::path::{Path, PathBuf};

use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

use super::tests::{
    FakeTransport, Finished, Script, TapeSetup, run_script_with, script, spec_json,
};
use super::*;
use crate::util::git::test_repo;

const RUN_ID: &str = "run_test";

/// A scratch repository and the spec that points a run at it.
pub(super) struct Fixture {
    repo: TempDir,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self {
            repo: test_repo::init(),
        }
    }

    pub(super) fn path(&self) -> PathBuf {
        self.repo.path().canonicalize().expect("repo path")
    }

    pub(super) fn git(&self, args: &[&str]) -> String {
        test_repo::git(&self.path(), args)
    }

    pub(super) fn run_dir(&self) -> PathBuf {
        self.path().join(".git/orno-worktrees").join(RUN_ID)
    }

    fn script(max_worktrees: u32, body: &str) -> Script {
        let mut spec = spec_json(&json!({
            "max_agent_calls": 1, "max_cmd_calls": 8, "timeout_secs": 30
        }));
        spec["git"] = json!({ "repo": ".", "max_worktrees": max_worktrees });
        spec["commands"]["git"] = json!({ "argv": ["git"] });
        script(&spec, body)
    }

    async fn run(&self, script: &Script) -> Finished {
        let setup = TapeSetup {
            repo: Some(self.path()),
            ..TapeSetup::default()
        };
        run_script_with(script, FakeTransport::echo(), 4, setup).await
    }
}

fn run_finished(done: &Finished) -> &Value {
    &done.events.last().expect("events")["event"]
}

fn kind_of(done: &Finished) -> Option<&str> {
    done.outcome
        .error
        .as_ref()
        .and_then(|_| run_finished(done)["error"]["budget_kind"].as_str())
}

#[tokio::test]
async fn create_makes_a_worktree_on_its_own_branch_at_the_base_commit() {
    let fx = Fixture::new();
    let s = Fixture::script(
        2,
        "const w = await ctx.worktree.create({ name: \"t1\" });\n\
         const head = await ctx.cmd.git([\"-C\", w.path, \"rev-parse\", \"HEAD\"]);\n\
         const branch = await ctx.cmd.git([\"-C\", w.path, \"branch\", \"--show-current\"]);\n\
         const status = await ctx.cmd.git([\"-C\", w.path, \"status\", \"--porcelain\"]);\n\
         return { w, head: head.stdout.trim(), branch: branch.stdout.trim(), clean: status.stdout === \"\" };",
    );
    let sha = fx.git(&["rev-parse", "HEAD"]);

    let done = fx.run(&s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let out = done.outcome.output.clone().expect("output");
    let path = fx.path().join(".git/orno-worktrees/run_test/t1");
    assert_eq!(
        out["w"],
        json!({
            "name": "t1",
            "path": path.to_string_lossy(),
            "branch": "orno/run_test/t1",
            "base": "HEAD",
            "base_sha": sha,
        })
    );
    assert_eq!(out["head"], json!(sha));
    assert_eq!(out["branch"], json!("orno/run_test/t1"));
    assert_eq!(out["clean"], json!(true));
}

#[tokio::test]
async fn a_worktree_call_is_a_node_with_its_own_event() {
    let fx = Fixture::new();
    let s = Fixture::script(1, "await ctx.worktree.create({ name: \"t1\" });");

    let done = fx.run(&s).await;

    let seen: Vec<_> = done
        .events
        .iter()
        .map(|e| {
            let event = &e["event"];
            (
                event["type"].as_str().unwrap_or_default(),
                event["node_id"].as_str().unwrap_or_default(),
                event["node_kind"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("run_started", "", ""),
            ("node_started", "worktree#1", "worktree"),
            ("worktree_created", "worktree#1", ""),
            ("node_finished", "worktree#1", "worktree"),
            ("run_finished", "", ""),
        ]
    );
    let created = &done.events[2]["event"];
    assert_eq!(created["name"], json!("t1"));
    assert_eq!(created["branch"], json!("orno/run_test/t1"));
    assert_eq!(created["base"], json!("HEAD"));
}

#[cfg(unix)]
#[tokio::test]
async fn a_private_worktree_call_checks_the_canonical_target_and_allows_a_safe_sibling() {
    let fx = Fixture::new();
    let actual = fx.path().join("canonical-fixture");
    std::fs::create_dir(&actual).unwrap();
    std::os::unix::fs::symlink(&actual, fx.path().join(".git/orno-worktrees")).unwrap();
    let mut spec = spec_json(&json!({ "max_agent_calls": 1, "timeout_secs": 30 }));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 2 });
    spec["middleware"]["pii"] = json!({ "recognizers": [{
        "id": "canonical-path", "kind": "regex", "action": "block",
        "pattern": "/canonical-fixture/run_test/hidden$"
    }] });
    let script = script(
        &spec,
        r#"
        const [hidden, visible] = await Promise.allSettled([
            ctx.worktree.create({ name: "hidden" }), ctx.worktree.create({ name: "visible" }),
        ]);
        return [hidden.reason?.kind, visible.value?.branch];
    "#,
    );
    let before = fx.git(&["show-ref"]);
    let done = fx.run(&script).await;
    assert_eq!(
        done.outcome.output,
        Some(json!(["privacy_blocked", "orno/run_test/visible"]))
    );
    let created: Vec<_> = done
        .events
        .iter()
        .map(|row| &row["event"])
        .filter(|event| event["type"] == "worktree_created")
        .map(|event| &event["name"])
        .collect();
    assert_eq!(created, ["visible"]);
    assert_eq!(fx.git(&["show-ref"]), before);
    assert!(!actual.join(RUN_ID).exists());
}

#[tokio::test]
async fn a_private_refusal_leaves_a_preexisting_worktree_unadopted_and_intact() {
    let fx = Fixture::new();
    fx.git(&["branch", "fixture-base"]);
    let target = fx.run_dir().join("existing");
    fx.git(&[
        "worktree",
        "add",
        "-b",
        "orno/run_test/existing",
        target.to_str().unwrap(),
    ]);
    let git_state = || {
        (
            fx.git(&["worktree", "list", "--porcelain"]),
            fx.git(&["show-ref"]),
        )
    };
    let mut spec = spec_json(&json!({ "max_agent_calls": 1, "timeout_secs": 30 }));
    spec["git"] = json!({ "repo": ".", "max_worktrees": 1 });
    spec["middleware"]["pii"] = json!({ "fields": [{
        "id": "derived-base", "pointer": "/base_sha", "action": "block"
    }] });
    let script = script(
        &spec,
        r#"
        try { await ctx.worktree.create({ name: "existing", base: "fixture-base" }); return "adopted"; }
        catch (err) { return err.kind; }
    "#,
    );
    let tape_file = script.dir.path().join("worktree.ndjson");
    for resume in [false, true] {
        let mut setup = TapeSetup {
            repo: Some(fx.path()),
            ..TapeSetup::default()
        };
        if resume {
            // A live retry would fail to resolve this base. Resume must use the recorded refusal.
            fx.git(&["branch", "-D", "fixture-base"]);
            setup.replay = Some(ReplayTape::load(&tape_file, OnMiss::GoLive).unwrap());
        } else {
            setup.record_to = Some(tape_file.clone());
        }
        let before = git_state();
        let done = run_script_with(&script, FakeTransport::echo(), 4, setup).await;
        assert_eq!(done.outcome.output, Some(json!("privacy_blocked")));
        assert!(
            done.events
                .iter()
                .all(|row| row["event"]["type"] != "worktree_created")
        );
        assert_eq!(done.outcome.kept_worktrees, [target.to_str().unwrap()]);
        assert_eq!(git_state(), before);
    }
}

#[tokio::test]
async fn there_is_no_ctx_worktree_without_a_git_block() {
    let s = script(
        &spec_json(&json!({ "max_agent_calls": 1, "timeout_secs": 30 })),
        "return typeof ctx.worktree;",
    );

    let done = run_script_with(&s, FakeTransport::echo(), 4, TapeSetup::default()).await;

    assert_eq!(done.outcome.output, Some(json!("undefined")));
}

#[tokio::test]
async fn a_second_create_of_a_name_is_rejected() {
    let fx = Fixture::new();
    let s = Fixture::script(
        2,
        "await ctx.worktree.create({ name: \"dup\" });\n\
         try { await ctx.worktree.create({ name: \"dup\" }); return \"created\"; }\n\
         catch (e) { return { name: e.name, kind: e.kind, error: e.error }; }",
    );

    let done = fx.run(&s).await;

    let out = done.outcome.output.clone().expect("output");
    assert_eq!(out["name"], json!("OrnoError"));
    assert_eq!(out["kind"], json!("executor_error"));
    assert!(
        out["error"]
            .as_str()
            .is_some_and(|e| e.contains("worktree `dup` already exists")),
        "{out}"
    );
    assert_eq!(done.outcome.failed_nodes, ["worktree#2"]);
}

#[rstest]
#[case::empty("")]
#[case::dot(".")]
#[case::dotdot("..")]
#[case::leading_dash("-x")]
#[case::slash("a/b")]
#[case::traversal("../x")]
#[case::space("a b")]
#[tokio::test]
async fn unsafe_names_are_rejected_and_nothing_is_created(#[case] name: &str) {
    let fx = Fixture::new();
    let literal = serde_json::to_string(name).expect("literal");
    let s = Fixture::script(
        1,
        &format!(
            "try {{ await ctx.worktree.create({{ name: {literal} }}); return \"created\"; }}\n\
             catch (e) {{ return {{ kind: e.kind, error: e.error }}; }}"
        ),
    );

    let done = fx.run(&s).await;

    let out = done.outcome.output.clone().expect("output");
    assert_eq!(out["kind"], json!("executor_error"), "{out}");
    assert!(
        out["error"]
            .as_str()
            .is_some_and(|e| e.contains("invalid worktree name")),
        "{out}"
    );
    assert!(!fx.run_dir().exists());
}

#[tokio::test]
async fn malformed_arguments_throw_before_any_call() {
    let fx = Fixture::new();
    let s = Fixture::script(
        1,
        "const seen = [];\n\
         for (const f of [() => ctx.worktree.create(), () => ctx.worktree.create({}),\n\
           () => ctx.worktree.create({ name: 1 }), () => ctx.worktree.create({ name: \"a\", base: 2 }),\n\
           () => ctx.worktree.create({ name: \"a\", branch: \"b\" })]) {\n\
           try { await f(); seen.push(\"no throw\"); } catch (e) { seen.push(e.name); } }\n\
         return seen;",
    );

    let done = fx.run(&s).await;

    assert_eq!(done.outcome.output, Some(json!(vec!["TypeError"; 5])));
}

#[tokio::test]
async fn a_bad_base_rejects_the_call_and_the_script_can_catch_it() {
    let fx = Fixture::new();
    let s = Fixture::script(
        1,
        "try { await ctx.worktree.create({ name: \"x\", base: \"no-such-ref\" }); return \"created\"; }\n\
         catch (e) { return { kind: e.kind, error: e.error }; }",
    );

    let done = fx.run(&s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let out = done.outcome.output.clone().expect("output");
    assert_eq!(out["kind"], json!("executor_error"));
    assert!(
        out["error"]
            .as_str()
            .is_some_and(|e| e.contains("no-such-ref")),
        "{out}"
    );
    assert_eq!(done.outcome.failed_nodes, ["worktree#1"]);
}

#[tokio::test]
async fn a_base_branch_is_pinned_to_its_commit() {
    let fx = Fixture::new();
    fx.git(&["branch", "feature"]);
    let s = Fixture::script(
        1,
        "return (await ctx.worktree.create({ name: \"f\", base: \"feature\" }));",
    );
    let sha = fx.git(&["rev-parse", "feature"]);

    let done = fx.run(&s).await;

    let out = done.outcome.output.clone().expect("output");
    assert_eq!(out["base"], json!("feature"));
    assert_eq!(out["base_sha"], json!(sha));
}

#[tokio::test]
async fn more_worktrees_than_max_worktrees_end_the_run() {
    let fx = Fixture::new();
    let s = Fixture::script(
        1,
        "await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.worktree.create({ name: \"b\" });\n\
         return \"unreachable\";",
    );

    let done = fx.run(&s).await;

    assert!(!done.outcome.ok);
    assert_eq!(kind_of(&done), Some("worktrees"), "{:?}", done.outcome);
    assert!(
        !fx.run_dir().join("b").exists(),
        "the second call never starts"
    );
}

#[tokio::test]
async fn parallel_creates_both_succeed() {
    let fx = Fixture::new();
    let s = Fixture::script(
        4,
        "const all = await Promise.all([\"a\", \"b\", \"c\"].map((n) => ctx.worktree.create({ name: n })));\n\
         const listing = await ctx.cmd.git([\"-C\", all[0].path, \"worktree\", \"list\", \"--porcelain\"]);\n\
         return { names: all.map((w) => w.name), listing: listing.stdout };",
    );

    let done = fx.run(&s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let out = done.outcome.output.clone().expect("output");
    assert_eq!(out["names"], json!(["a", "b", "c"]));
    let listing = out["listing"].as_str().expect("listing");
    for name in ["a", "b", "c"] {
        assert!(
            listing.contains(&format!("orno-worktrees/run_test/{name}")),
            "{listing}"
        );
    }
}

#[tokio::test]
async fn a_successful_run_removes_its_worktrees_and_branches() {
    let fx = Fixture::new();
    let s = Fixture::script(
        2,
        "await ctx.worktree.create({ name: \"a\" });\n\
         await ctx.worktree.create({ name: \"b\" });\n\
         return \"done\";",
    );

    let done = fx.run(&s).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    assert!(done.outcome.kept_worktrees.is_empty());
    assert!(!fx.run_dir().exists(), "the run directory is gone too");
    assert_eq!(fx.git(&["branch", "--list", "orno/*"]), "");
    assert_eq!(
        fx.git(&["worktree", "list", "--porcelain"])
            .matches("worktree ")
            .count(),
        1
    );
    assert!(run_finished(&done).get("kept_worktrees").is_none());
}

#[tokio::test]
async fn a_failed_run_keeps_its_worktrees_and_lists_them() {
    let fx = Fixture::new();
    let s = Fixture::script(
        2,
        "await ctx.worktree.create({ name: \"b\" });\n\
         await ctx.worktree.create({ name: \"a\" });\n\
         throw new Error(\"boom\");",
    );

    let done = fx.run(&s).await;

    assert!(!done.outcome.ok);
    let kept = [fx.run_dir().join("a"), fx.run_dir().join("b")];
    let want: Vec<String> = kept
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    assert_eq!(done.outcome.kept_worktrees, want);
    assert_eq!(run_finished(&done)["kept_worktrees"], json!(want));
    assert!(kept.iter().all(|p| p.is_dir()));
    assert_eq!(
        fx.git(&["branch", "--list", "orno/*"]).lines().count(),
        2,
        "branches stay with the worktrees"
    );
}

/// What a replay of a recording must not need: the repository itself.
#[tokio::test]
async fn replay_answers_from_the_recording_without_git_or_a_repository() {
    let fx = Fixture::new();
    let body = "const w = await ctx.worktree.create({ name: \"t\" });\n\
         return { path: w.path, sha: w.base_sha };";
    let s = Fixture::script(2, body);
    let tape = tempfile::tempdir().expect("tempdir");
    let path = tape.path().join("run.ndjson");
    let recorded = run_script_with(
        &s,
        FakeTransport::echo(),
        4,
        TapeSetup {
            record_to: Some(path.clone()),
            repo: Some(fx.path()),
            ..TapeSetup::default()
        },
    )
    .await;
    assert!(recorded.outcome.ok, "{:?}", recorded.outcome);
    // A VM serves one run, so the replay gets a fresh load of the same script.
    let again = Fixture::script(2, body);
    let repo = fx.path();
    drop(fx);
    assert!(!repo.exists(), "the repository is gone");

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

    assert!(replayed.outcome.ok, "{:?}", replayed.outcome);
    assert_eq!(replayed.outcome.output, recorded.outcome.output);
    assert_eq!(replayed.events, recorded.events);
    assert!(!Path::new(&repo).exists(), "replay created nothing");
}

#[rstest]
#[case::detached(&["checkout", "--detach"], "")]
#[case::local(&["checkout", "-b", "local/topic"], "local/topic")]
#[tokio::test]
async fn successful_run_keeps_a_switched_workspace_with_unintegrated_commits(
    #[case] checkout: &[&str],
    #[case] branch: &str,
) {
    let fx = Fixture::new();
    let setup = json!(checkout);
    let script = Fixture::script(
        1,
        &format!(
            r#"const a = await ctx.worktree.create({{ name: "a" }});
               const git = (args) => ctx.cmd.git(args, {{ workspace: a }});
               for (const args of [{setup}, ["mv", "a.txt", "topic.txt"], ["commit", "-qm", "topic"]]) {{
                   const result = await git(args);
                   if (!result.ok) throw new Error(result.stderr);
               }}
               return a;"#
        ),
    );

    let done = fx.run(&script).await;

    assert!(done.outcome.ok, "{:?}", done.outcome);
    let out = done.outcome.output.expect("workspace output");
    let work = out["path"].as_str().expect("workspace path");
    assert_eq!(done.outcome.kept_worktrees, [work]);
    let work = Path::new(work);
    assert_eq!(test_repo::git(work, &["branch", "--show-current"]), branch);
    assert_eq!(test_repo::git(work, &["show", "HEAD:topic.txt"]), "one");
    assert_eq!(test_repo::git(work, &["status", "--porcelain"]), "");
    let base = fx.git(&["rev-parse", "refs/heads/orno/run_test/a"]);
    assert_ne!(test_repo::git(work, &["rev-parse", "HEAD"]), base);
    assert_eq!(test_repo::git(work, &["rev-parse", "HEAD^"]), base);
}
