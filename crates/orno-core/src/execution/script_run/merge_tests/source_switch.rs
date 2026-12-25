//! A source worktree that changes branch while it is being merged.

use super::*;

#[derive(Clone, Copy)]
enum SourceSwitch {
    DifferentCommit,
    SameCommit,
    AfterCleanStatus,
    AfterDirtyStatus,
}

impl SourceSwitch {
    fn has_pending(self) -> bool {
        !matches!(self, Self::AfterCleanStatus)
    }
}

#[tokio::test]
async fn a_source_switch_after_validation_refuses_commit_and_publication() {
    run_source_switch(
        SourceSwitch::DifferentCommit,
        "execution::script_run::merge_tests::source_switch::a_source_switch_after_validation_refuses_commit_and_publication",
    )
    .await;
}

#[tokio::test]
async fn a_same_commit_source_switch_refuses_the_pending_commit() {
    run_source_switch(
        SourceSwitch::SameCommit,
        "execution::script_run::merge_tests::source_switch::a_same_commit_source_switch_refuses_the_pending_commit",
    )
    .await;
}

#[tokio::test]
async fn a_source_switch_after_clean_status_refuses_publication() {
    run_source_switch(
        SourceSwitch::AfterCleanStatus,
        "execution::script_run::merge_tests::source_switch::a_source_switch_after_clean_status_refuses_publication",
    )
    .await;
}

#[tokio::test]
async fn a_source_switch_after_dirty_status_refuses_the_pending_commit() {
    run_source_switch(
        SourceSwitch::AfterDirtyStatus,
        "execution::script_run::merge_tests::source_switch::a_source_switch_after_dirty_status_refuses_the_pending_commit",
    )
    .await;
}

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
