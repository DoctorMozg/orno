use rstest::rstest;

use super::*;
#[cfg(unix)]
use crate::error::MergeError;
use crate::events::InMemorySink;
use crate::util::git::test_repo;

#[rstest]
#[case::plain("task1")]
#[case::dotted("fix.parser_v2-x")]
fn safe_names_pass(#[case] name: &str) {
    check_name(name).expect("safe name");
}

#[rstest]
#[case::empty("")]
#[case::dot(".")]
#[case::dotdot("..")]
#[case::leading_dash("-x")]
#[case::leading_dot(".hidden")]
#[case::staging_name(".merge-0123abcd")]
#[case::slash("a/b")]
#[case::traversal("../x")]
#[case::space("a b")]
#[case::unicode("ключ")]
fn unsafe_names_fail(#[case] name: &str) {
    let err = check_name(name).expect_err("unsafe name");
    assert!(err.to_string().contains("invalid worktree name"), "{err}");
}

#[test]
fn a_branch_is_found_in_the_worktree_that_holds_it() {
    let listing = "worktree /r\nHEAD aaa\nbranch refs/heads/main\n\n\
                   worktree /r/.git/w\nHEAD bbb\nbranch refs/heads/orno/x\n\n\
                   worktree /r/d\nHEAD ccc\ndetached";
    assert_eq!(
        checked_out_at(listing, "refs/heads/orno/x"),
        Some("/r/.git/w")
    );
    assert_eq!(checked_out_at(listing, "refs/heads/orno"), None);
    assert_eq!(checked_out_at(listing, "refs/heads/gone"), None);
}

#[test]
fn staging_names_are_stable_per_target_and_never_valid_worktree_names() {
    assert_eq!(staging_name("orno/a"), staging_name("orno/a"));
    assert_ne!(staging_name("orno/a"), staging_name("orno/b"));
    assert!(is_staging(&staging_name("orno/a")));
    check_name(&staging_name("orno/a")).expect_err("reserved");
}

fn executor(repo: &Path) -> WorktreeExecutor {
    WorktreeExecutor::new(
        repo.canonicalize().expect("repo path"),
        Arc::new(InMemorySink::new()),
    )
}

#[cfg(unix)]
#[tokio::test]
async fn a_ref_advance_holds_the_same_gate_as_worktree_checkout() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    const PROBE_DIR: &str = "ORNO_TEST_REF_UPDATE_PROBE";
    if let Some(dir) = std::env::var_os(PROBE_DIR) {
        probe_checkout_during_ref_update(Path::new(&dir)).await;
        return;
    }

    // A child test isolates the Git shim's PATH from other libtest cases.
    let probe = tempfile::tempdir().expect("Git probe directory");
    let original_path = std::env::var_os("PATH").expect("Git needs PATH");
    std::fs::write(
        probe.path().join("original-path"),
        original_path.as_encoded_bytes(),
    )
    .expect("save real Git lookup path");
    let shim = probe.path().join("git");
    std::fs::write(
        &shim,
        r#"#!/bin/sh
set -eu
probe=${0%/*}
PATH=$(cat "$probe/original-path")
export PATH
git_command() {
    while [ "$#" -gt 0 ]; do
        case "$1" in
            -C|-c|--git-dir|--work-tree) shift 2 ;;
            -*) shift ;;
            worktree) printf 'worktree %s\n' "${2-}"; return ;;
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
pause_at() {
    phase=$1
    : > "$probe/$phase-entered"
    polls=0
    while [ ! -e "$probe/release-$phase" ]; do
        polls=$((polls + 1))
        [ "$polls" -lt 1000 ] || exit 124
        sleep 0.01
    done
}
case "$(git_command "$@")" in
    'worktree list')
        if has_arg --porcelain "$@"; then pause_at guard; fi
        ;;
    update-ref)
        if has_arg refs/heads/orno/target "$@"; then
            pause_at update
            git "$@"
            : > "$probe/update-done"
            exit 0
        fi
        ;;
    'worktree add')
        if has_arg -b "$@" && has_arg orno/run_x/during-advance "$@"; then
            test -e "$probe/update-done"
            pause_at checkout
        fi
        ;;
esac
exec git "$@"
"#,
    )
    .expect("write Git probe");
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700))
        .expect("make Git probe executable");

    let path = std::env::join_paths(
        std::iter::once(probe.path().to_path_buf()).chain(std::env::split_paths(&original_path)),
    )
    .expect("prepend probe to PATH");
    let output = tokio::time::timeout(
        Duration::from_secs(20),
        tokio::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "node::worktree::tests::a_ref_advance_holds_the_same_gate_as_worktree_checkout",
                "--nocapture",
            ])
            .env(PROBE_DIR, probe.path())
            .env("PATH", path)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("isolated Git lock test finishes")
    .expect("start isolated Git lock test");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
fn checkout_probe_repo() -> (tempfile::TempDir, String, String) {
    let repo = test_repo::init();
    let old = test_repo::git(repo.path(), &["rev-parse", "HEAD"]);
    test_repo::git(repo.path(), &["branch", "orno/target", &old]);
    test_repo::git(
        repo.path(),
        &["commit", "-q", "--allow-empty", "-m", "new tip"],
    );
    let new = test_repo::git(repo.path(), &["rev-parse", "HEAD"]);
    test_repo::git(repo.path(), &["branch", "checkout-base", &new]);
    (repo, old, new)
}

#[cfg(unix)]
async fn probe_checkout_during_ref_update(probe: &Path) {
    use std::future::Future as _;
    use std::task::{Context, Waker};

    let (repo, old, new) = checkout_probe_repo();
    let exec = executor(repo.path());
    let mut advancing = std::pin::pin!(exec.advance("orno/target", &new, &old));
    let guard_entered = probe.join("guard-entered");
    tokio::select! {
        () = wait_for_git_probe(&guard_entered) => {},
        result = &mut advancing => panic!("advance finished before listing check: {result:?}"),
    }
    assert!(
        exec.add_lock.try_lock().is_err(),
        "the checkout gate must be held before Git publishes its checkout listing"
    );

    let mut contender = std::pin::pin!(exec.add_lock.lock());
    assert!(
        contender
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "a competing waiter must queue at the checkout gate during the guard"
    );
    std::fs::write(probe.join("release-guard"), []).expect("release the checkout listing");

    let update_entered = probe.join("update-entered");
    tokio::select! {
        () = wait_for_git_probe(&update_entered) => {},
        _ = &mut contender => panic!("the checkout gate opened between the guard and the update"),
        result = &mut advancing => panic!("advance finished before update checkpoint: {result:?}"),
    }
    assert_eq!(
        test_repo::git(repo.path(), &["rev-parse", "orno/target"]),
        old
    );
    assert!(
        exec.add_lock.try_lock().is_err(),
        "the checkout gate must remain held during the actual ref update"
    );
    assert!(
        contender
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending(),
        "the queued waiter cannot acquire the gate during the ref update"
    );

    let checkout = release_update_and_check_checkout(&exec, probe, advancing, contender).await;
    assert_eq!(
        test_repo::git(repo.path(), &["rev-parse", "orno/target"]),
        new
    );
    assert_eq!(
        test_repo::git(Path::new(&checkout.path), &["rev-parse", "HEAD"]),
        new
    );
    assert!(
        exec.add_lock.try_lock().is_ok(),
        "checkout gate is released"
    );
}

#[cfg(unix)]
async fn release_update_and_check_checkout<'a>(
    exec: &WorktreeExecutor,
    probe: &Path,
    advancing: impl Future<Output = Result<(), MergeError>>,
    contender: impl Future<Output = tokio::sync::MutexGuard<'a, ()>>,
) -> Created {
    use std::time::Duration;

    let mut checkout = std::pin::pin!(exec.create("run_x", "during-advance", "checkout-base"));
    // Poll checkout at entry without requiring base resolution to run outside the gate.
    tokio::select! {
        biased;
        result = &mut checkout => panic!("checkout passed the held ref update: {result:?}"),
        () = std::future::ready(()) => {},
    }
    assert!(!probe.join("update-done").exists());
    let path = exec.repo.join(".git/orno-worktrees/run_x/during-advance");
    assert!(!path.exists(), "the checkout must wait for the update");

    std::fs::write(probe.join("release-update"), []).expect("release Git update");
    let (waiter_done, released) = tokio::sync::oneshot::channel();
    let acquire_after_update = async {
        let guard = contender.await;
        assert!(
            probe.join("update-done").exists(),
            "the queued waiter overtook the ref update"
        );
        drop(guard);
        waiter_done.send(()).expect("observe waiter release");
    };
    let inspect_checkout_gate = async {
        released
            .await
            .expect("the earlier waiter released the gate");
        wait_for_git_probe(&probe.join("checkout-entered")).await;
        assert!(
            exec.add_lock.try_lock().is_err(),
            "the checkout must hold the same gate while Git adds the worktree"
        );
        std::fs::write(probe.join("release-checkout"), []).expect("release Git checkout");
    };
    let (advance, checkout, (), ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            advancing,
            checkout,
            acquire_after_update,
            inspect_checkout_gate
        )
    })
    .await
    .expect("advance and checkout finish after release");
    advance.expect("ref advances");
    checkout.expect("checkout starts after the update")
}

#[cfg(unix)]
async fn wait_for_git_probe(marker: &Path) {
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(5), async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("Git did not reach {}", marker.display()));
}

#[tokio::test]
async fn a_run_dir_inside_a_subdirectory_still_lands_in_the_common_git_dir() {
    let repo = test_repo::init();
    std::fs::create_dir(repo.path().join("sub")).expect("mkdir");
    let exec = executor(&repo.path().join("sub"));

    let made = exec.create("run_x", "t", "HEAD").await.expect("created");

    let git_dir = repo.path().canonicalize().expect("path").join(".git");
    assert!(
        made.path.starts_with(
            &git_dir
                .join("orno-worktrees/run_x")
                .to_string_lossy()
                .to_string()
        ),
        "{}",
        made.path
    );
}

#[tokio::test]
async fn a_good_run_keeps_only_worktrees_whose_work_would_be_lost() {
    let repo = test_repo::init();
    let exec = executor(repo.path());
    let mut made = std::collections::BTreeMap::new();
    for name in ["clean", "detached", "dirty", "landed", "unmerged"] {
        made.insert(
            name,
            exec.create("run_x", name, "HEAD")
                .await
                .expect("created")
                .path,
        );
    }
    let commit = |name: &str| {
        let dir = Path::new(&made[name]);
        std::fs::write(dir.join(format!("{name}.txt")), name).expect("write");
        test_repo::git(dir, &["add", "-A"]);
        test_repo::git(dir, &["commit", "-q", "-m", name]);
    };
    std::fs::write(Path::new(&made["dirty"]).join("wip.txt"), "wip").expect("write");
    commit("unmerged");
    commit("landed");
    test_repo::git(
        Path::new(&made["detached"]),
        &["checkout", "-q", "--detach"],
    );
    commit("detached");
    test_repo::git(repo.path(), &["branch", "orno/target", "orno/run_x/landed"]);

    let kept = exec.end_run("run_x", true).await;

    assert_eq!(
        kept,
        [
            made["detached"].clone(),
            made["dirty"].clone(),
            made["unmerged"].clone()
        ]
    );
    assert!(!Path::new(&made["clean"]).exists() && !Path::new(&made["landed"]).exists());
    let branches = test_repo::git(repo.path(), &["branch", "--list", "orno/run_x/*"]);
    assert!(
        branches.contains("orno/run_x/unmerged") && !branches.contains("landed"),
        "{branches}"
    );
}

/// Keeping a worktree nobody needs is cheap. Deleting one git could not check loses work.
#[tokio::test]
async fn a_worktree_git_cannot_check_is_kept() {
    let repo = test_repo::init();
    let exec = executor(repo.path());
    let made = exec.create("run_x", "t", "HEAD").await.expect("created");
    let tree = exec.tree(Path::new(&made.path)).await.expect("tree");
    std::fs::write(tree.admin.join("index"), "not an index").expect("damage the index");
    git::checked(&tree, &["status", "--porcelain"])
        .await
        .expect_err("git reads the damaged index");

    let kept = exec.end_run("run_x", true).await;

    assert_eq!(kept, std::slice::from_ref(&made.path));
    assert!(Path::new(&made.path).join("a.txt").exists());
    let branch = test_repo::git(repo.path(), &["branch", "--list", "orno/run_x/t"]);
    assert!(!branch.is_empty(), "the branch went away");
}

#[tokio::test]
async fn base_that_looks_like_an_option_is_refused_before_git_runs() {
    let repo = test_repo::init();
    let err = executor(repo.path())
        .create("run_x", "t", "--output=/tmp/x")
        .await
        .expect_err("refused");
    assert!(
        matches!(err, CreateError::Git(WorktreeError::InvalidBase { .. })),
        "{err}"
    );
}

#[tokio::test]
async fn a_resumed_run_adopts_the_worktree_a_cut_off_create_left() {
    let repo = test_repo::init();
    let first = executor(repo.path())
        .create("run_x", "t", "HEAD")
        .await
        .expect("created");

    let resumed = executor(repo.path());
    let again = resumed.create("run_x", "t", "HEAD").await.expect("adopted");
    let twice = resumed.create("run_x", "t", "HEAD").await;

    assert_eq!(again.path, first.path);
    assert_eq!(again.base_sha, first.base_sha);
    assert!(
        matches!(
            twice,
            Err(CreateError::Git(WorktreeError::AlreadyExists { .. }))
        ),
        "{twice:?}"
    );
}

#[tokio::test]
async fn a_worktree_that_changed_is_never_adopted() {
    let repo = test_repo::init();
    let made = executor(repo.path())
        .create("run_x", "t", "HEAD")
        .await
        .expect("created");
    std::fs::write(Path::new(&made.path).join("wip.txt"), "wip").expect("write");

    let err = executor(repo.path())
        .create("run_x", "t", "HEAD")
        .await
        .expect_err("refused");

    assert!(
        matches!(err, CreateError::Git(WorktreeError::AlreadyExists { .. })),
        "{err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cleanup_never_follows_a_git_file_the_worktree_replaced() {
    let repo = test_repo::init();
    let exec = executor(repo.path());
    let made = exec.create("run_x", "t", "HEAD").await.expect("created");
    let work = Path::new(&made.path);
    let marker = repo.path().join("fsmonitor-ran");
    test_repo::git(work, &["init", "-q", "evil"]);
    test_repo::git(
        &work.join("evil"),
        &[
            "config",
            "core.fsmonitor",
            &format!("touch '{}'; false", marker.display()),
        ],
    );
    std::fs::write(work.join(".git"), "gitdir: evil/.git\n").expect("swap git file");

    exec.end_run("run_x", true).await;

    assert!(
        !marker.exists(),
        "orno ran git with the worktree's own config"
    );
}

#[cfg(feature = "script")]
#[tokio::test]
async fn bound_privacy_blocks_create_and_cleanup_independently_without_task_local() {
    use std::collections::BTreeMap;

    let repo = test_repo::init();
    let canonical = repo.path().canonicalize().expect("repo path");
    test_repo::git(&canonical, &["branch", "secret-base"]);
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([
        ("SECRET_NAME".to_string(), "secret_branch".to_string()),
        ("SECRET_BASE".to_string(), "secret-base".to_string()),
    ])));
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let guarded =
        WorktreeExecutor::with_privacy(canonical, &sink, &redactor, &ResolvedMiddleware::default());

    // 1. Direct create without `with_worktree_privacy` blocks on bound policy.
    let err = guarded
        .create("run_create", "secret_branch", "HEAD")
        .await
        .expect_err("bound privacy must block even without a task-local wrapper");
    assert!(matches!(err, CreateError::PrivacyBlocked), "{err}");

    // 2. Cleanup admission blocks a pre-existing private checkout with no prior create refusal.
    let private_existing = executor(repo.path())
        .create("run_cleanup", "secret_branch", "HEAD")
        .await
        .expect("unrestricted setup creates the pre-existing checkout");
    let kept = guarded.finish_run("run_cleanup", true).await;
    assert_eq!(kept, vec![private_existing.path.clone()]);
    assert!(
        Path::new(&private_existing.path).is_dir(),
        "cleanup admission must leave a privacy-blocked checkout untouched"
    );

    // 3. Refusal tracking preserves a clean-named checkout refused only because of its base ref,
    //    and stays scoped to that run_id so a later run cleans up the same name normally.
    let clean_r1 = executor(repo.path())
        .create("run_r1", "clean_work", "HEAD")
        .await
        .expect("setup run_r1 checkout");
    let clean_r2 = executor(repo.path())
        .create("run_r2", "clean_work", "HEAD")
        .await
        .expect("setup run_r2 checkout");
    let base_err = guarded
        .create("run_r1", "clean_work", "secret-base")
        .await
        .expect_err("secret in base ref must block create");
    assert!(
        matches!(base_err, CreateError::PrivacyBlocked),
        "{base_err}"
    );

    let kept_r1 = guarded.finish_run("run_r1", true).await;
    assert_eq!(kept_r1, vec![clean_r1.path.clone()]);
    assert!(
        Path::new(&clean_r1.path).is_dir(),
        "refused create must protect the pre-existing checkout in the same run"
    );
    // Finalization drains the run's refusal record, so a subsequent clean retry removes it.
    let retry_r1 = guarded.finish_run("run_r1", true).await;
    assert!(
        retry_r1.is_empty(),
        "drained refusal must not linger on a later finish of the same run_id: {retry_r1:?}"
    );
    assert!(!Path::new(&clean_r1.path).exists());
    let kept_r2 = guarded.finish_run("run_r2", true).await;
    assert!(
        kept_r2.is_empty(),
        "refusal tracking must not leak across run_ids: {kept_r2:?}"
    );
    assert!(!Path::new(&clean_r2.path).exists());
}

#[cfg(all(unix, feature = "script"))]
#[tokio::test]
async fn inactive_task_local_never_replaces_bound_canonical_target() {
    use std::collections::BTreeMap;
    use std::os::unix::fs::symlink;

    let outer = tempfile::tempdir().expect("tempdir");
    let real = outer.path().join("real-repo");
    std::fs::create_dir(&real).expect("create real dir");
    let link = outer.path().join("link-repo");
    symlink(&real, &link).expect("symlink repo");
    let target_via_link = link.join("worktree");
    let expected = real.canonicalize().expect("canonical").join("worktree");

    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "SECRET".to_string(),
        "never-appears".to_string(),
    )])));
    let sink: Arc<dyn EventSink> = Arc::new(InMemorySink::new());
    let guarded = WorktreeExecutor::with_privacy(
        real.canonicalize().expect("canonical"),
        &sink,
        &redactor,
        &ResolvedMiddleware::default(),
    );

    let noop = Arc::new(Redactor::default());
    let resolved = with_worktree_privacy(
        &noop,
        &ResolvedMiddleware::default(),
        HashSet::from(["other".to_string()]),
        async {
            guarded.admit_target(
                &target_via_link,
                || json!({"path": target_via_link.to_string_lossy()}),
            )
        },
    )
    .await
    .expect("clean target admitted");
    assert_eq!(resolved, expected);
}

#[cfg(feature = "script")]
#[tokio::test]
async fn task_local_privacy_still_enforces_on_standalone_executor() {
    use std::collections::BTreeMap;

    let repo = test_repo::init();
    let exec = executor(repo.path());
    let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
        "SECRET_NAME".to_string(),
        "secret_branch".to_string(),
    )])));

    let err = with_worktree_privacy(
        &redactor,
        &ResolvedMiddleware::default(),
        HashSet::new(),
        exec.create("run_local", "secret_branch", "HEAD"),
    )
    .await
    .expect_err("task-local privacy must still block standalone WorktreeExecutor::new");
    assert!(matches!(err, CreateError::PrivacyBlocked), "{err}");
}
