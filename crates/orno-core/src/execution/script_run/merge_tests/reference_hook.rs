//! Git versions without the `reference-transaction` hook.

use super::*;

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

const ISOLATED_GIT_CAPABILITY_TEST: &str = "ORNO_TEST_ISOLATED_GIT_CAPABILITY";

async fn run_isolated_git_capability_test() {
    use crate::util::child_guard::{ChildGuard, Finished};

    let temp = tempfile::tempdir().expect("isolated Git capability directory");
    let probe = temp.path().canonicalize().expect("absolute probe path");
    let path = path_with_git_shim(&probe, GIT_WITHOUT_REFERENCE_TRANSACTION_HOOK);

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
