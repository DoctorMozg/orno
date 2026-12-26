use std::fs;
use std::path::Path;

use super::index_lock::{SourceIndexLock, index_io, path_exists};
use crate::error::WorktreeError;
use crate::node::worktree::SOURCE_INDEX_PENDING;

#[test]
fn acquire_rejects_contention_and_drop_handles_missing_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let lock = SourceIndexLock::acquire(dir.path()).expect("first lock");
    assert!(matches!(
        SourceIndexLock::acquire(dir.path()),
        Err(WorktreeError::Io { .. })
    ));

    // Removing the lock file before Drop exercises the warning path without panicking.
    fs::remove_file(dir.path().join("index.lock")).expect("remove lock");
    drop(lock);
    assert!(!path_exists(&dir.path().join("index.lock")).expect("exists"));
}

#[test]
fn snapshot_copies_regular_index_and_rejects_directory_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let snap_dir = tempfile::tempdir().expect("snap");
    let lock = SourceIndexLock::acquire(dir.path()).expect("lock");

    // Missing index is a no-op.
    lock.snapshot(snap_dir.path()).expect("missing index ok");
    assert!(!snap_dir.path().join("original").exists());

    // Regular index file is copied to both `original` and `index`.
    fs::write(dir.path().join("index"), b"index-bytes").expect("write index");
    lock.snapshot(snap_dir.path()).expect("regular index ok");
    assert_eq!(
        fs::read(snap_dir.path().join("original")).expect("original"),
        b"index-bytes"
    );
    assert_eq!(
        fs::read(snap_dir.path().join("index")).expect("prepared"),
        b"index-bytes"
    );

    // Non-regular file at `index` is refused.
    fs::remove_file(dir.path().join("index")).expect("rm");
    fs::create_dir(dir.path().join("index")).expect("mkdir");
    assert!(matches!(
        lock.snapshot(snap_dir.path()),
        Err(WorktreeError::Io { .. })
    ));
}

#[test]
fn index_io_formats_operation_and_path() {
    let err = index_io("check", Path::new("/tmp/x"), std::io::Error::other("boom"));
    assert!(err.to_string().contains("cannot check /tmp/x: boom"));
}

#[test]
fn pending_dir_collision_blocks_second_retain() {
    let dir = tempfile::tempdir().expect("tempdir");
    let lock = SourceIndexLock::acquire(dir.path()).expect("lock");
    fs::create_dir(dir.path().join(SOURCE_INDEX_PENDING)).expect("pending");
    let guard = super::source::SourceCommitGuard {
        dir: tempfile::tempdir_in(dir.path()).expect("guard"),
    };
    assert!(matches!(lock.retain(guard), Err(WorktreeError::Io { .. })));
}

#[tokio::test]
async fn source_validate_rejects_invalid_and_non_ancestor_bases() {
    use super::source::Source;
    use crate::error::MergeError;
    use crate::node::{MergeBranch, WorktreeExecutor};
    use crate::util::git::test_repo;

    let repo = test_repo::init();
    let wt_dir = repo.path().join(".git/orno-worktrees/run/w");
    test_repo::git(
        repo.path(),
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "orno/run/w",
            wt_dir.to_str().expect("utf8"),
        ],
    );
    let executor = WorktreeExecutor::new(
        repo.path().to_path_buf(),
        std::sync::Arc::new(crate::events::InMemorySink::new()),
    );

    for bad in ["", "--all", "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"] {
        let branch = MergeBranch {
            name: "w".into(),
            dir: wt_dir.clone(),
            base_sha: bad.into(),
        };
        assert!(matches!(
            Source::validate(&executor, &branch).await,
            Err(MergeError::InvalidBase { .. })
        ));
    }

    let head_branch = MergeBranch {
        name: "w".into(),
        dir: wt_dir.clone(),
        base_sha: "HEAD".into(),
    };
    let source = Source::validate(&executor, &head_branch)
        .await
        .expect("HEAD resolves");
    assert_eq!(source.base, source.head.sha);
    source.require_unchanged().await.expect("unchanged");

    test_repo::git(&wt_dir, &["commit", "-q", "--allow-empty", "-m", "next"]);
    assert!(matches!(
        source.require_unchanged().await,
        Err(MergeError::SourceChanged { .. })
    ));

    let tree = test_repo::git(&wt_dir, &["rev-parse", "HEAD^{tree}"]);
    let orphan = test_repo::git(&wt_dir, &["commit-tree", &tree, "-m", "orphan"]);
    let orphan_branch = MergeBranch {
        name: "w".into(),
        dir: wt_dir,
        base_sha: orphan,
    };
    assert!(matches!(
        Source::validate(&executor, &orphan_branch).await,
        Err(MergeError::InvalidBase { .. })
    ));
}

#[tokio::test]
async fn try_hook_rejects_non_utf8_directory_path() {
    use std::os::unix::ffi::OsStrExt as _;

    let bad_dir = Path::new(std::ffi::OsStr::from_bytes(b"/tmp/orno-\xff-hooks"));
    assert!(matches!(
        super::source::try_hook(bad_dir).await,
        Err(WorktreeError::Io { .. })
    ));
}
