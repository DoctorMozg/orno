//! `ctx.merge` through the runner, against real git in a scratch repository.

#[cfg(unix)]
mod publication_race;
mod queue;
mod recording;
#[cfg(unix)]
mod reference_hook;
#[cfg(unix)]
mod source_commit;
#[cfg(unix)]
mod source_index;
#[cfg(unix)]
mod source_switch;
mod targets;
mod verifier_damage;
mod verify;
mod workspace_heads;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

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

const EXISTING_TARGET: &str = "refs/heads/orno/integrate";

#[cfg(unix)]
const GIT_PROBE_DIR: &str = "ORNO_TEST_MERGE_GIT_PROBE";

/// Installs `script` as `git` in `probe` and returns a `PATH` that finds it first.
/// The real lookup path is in `original-path`, for the script to restore.
#[cfg(unix)]
fn path_with_git_shim(probe: &Path, script: &str) -> std::ffi::OsString {
    use std::os::unix::fs::PermissionsExt;

    let original = std::env::var_os("PATH").expect("Git needs PATH");
    std::fs::write(probe.join("original-path"), original.as_encoded_bytes())
        .expect("save real Git lookup path");
    let shim = probe.join("git");
    std::fs::write(&shim, script).expect("write Git shim");
    std::fs::set_permissions(&shim, std::fs::Permissions::from_mode(0o700))
        .expect("make Git shim executable");
    std::env::join_paths(
        std::iter::once(probe.to_path_buf()).chain(std::env::split_paths(&original)),
    )
    .expect("prepend Git shim to PATH")
}

#[cfg(unix)]
async fn run_git_probe(test: &str, command: &str) {
    // Only the child test resolves Git through the shim.
    let probe = tempfile::tempdir().expect("Git probe directory");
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
    let path = path_with_git_shim(probe.path(), &format!("{prefix}{command}"));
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
    use crate::util::child_guard::{ChildGuard, Finished};

    let probe = tempfile::tempdir().expect("isolated Git directory");
    // The merge executor scrubs Git environment variables before each call.
    let path = path_with_git_shim(
        probe.path(),
        r#"#!/bin/sh
set -eu
PATH=$(cat "${0%/*}/original-path")
export PATH GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
exec git -c core.hooksPath=/dev/null "$@"
"#,
    );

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
