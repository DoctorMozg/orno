use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;

use rstest::rstest;

use super::super::worktree::{CheckoutHead, SOURCE_INDEX_PENDING};
use super::index_lock::SourceIndexLock;
use super::source::{Source, hook_stops_updates, install_hook};
use crate::error::MergeError;
use crate::util::git::{Tree, test_repo};

/// A process forked by another call holds a copy of the hook's write handle until it execs,
/// and Linux refuses to run a file that is open for writing.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hook_still_open_for_writing_elsewhere_is_tried_again() {
    use std::cell::Cell;

    use super::source::{HookTrial, retry_until_started, try_hook};

    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let writer = fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("reference-transaction"))
        .expect("hold the hook open");
    let writer = Cell::new(Some(writer));

    let outcome = retry_until_started(async || {
        let trial = try_hook(dir.path()).await;
        if matches!(trial, Ok(HookTrial::NotStarted)) {
            drop(writer.take());
        }
        trial
    })
    .await
    .expect("try the hook until it starts");

    assert_eq!(outcome, HookTrial::Refused);
    assert!(writer.take().is_none(), "the hook was never busy");
}

/// A hook that never starts must not hold up the merge for long.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_hook_that_stays_busy_is_given_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let _writer = fs::OpenOptions::new()
        .append(true)
        .open(dir.path().join("reference-transaction"))
        .expect("hold the hook open");

    assert!(!hook_stops_updates(dir.path()).await.expect("probe"));
}

#[tokio::test]
async fn a_hook_git_does_not_run_guards_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    install_hook(dir.path()).await.expect("install the hook");
    let hook = dir.path().join("reference-transaction");
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o600)).expect("chmod");

    assert!(!hook_stops_updates(dir.path()).await.expect("probe"));
}

/// A checkout whose source commit was cut off while its recovery record was on disk.
struct CutOffCommit {
    repo: tempfile::TempDir,
    /// The commit git was asked to publish.
    commit: String,
}

impl CutOffCommit {
    fn new() -> Self {
        let repo = test_repo::init();
        let git = |args: &[&str]| test_repo::git(repo.path(), args);
        let old = git(&["rev-parse", "HEAD"]);
        let record = repo.path().join(".git").join(SOURCE_INDEX_PENDING);
        let index = repo.path().join(".git/index");
        fs::create_dir(&record).expect("create the record");
        fs::copy(&index, record.join("original")).expect("keep the original index");

        fs::write(repo.path().join("a.txt"), "two\n").expect("edit");
        git(&["add", "-A"]);
        let tree = git(&["write-tree"]);
        let commit = git(&["commit-tree", &tree, "-p", &old, "-m", "orno: source"]);
        fs::copy(&index, record.join("index")).expect("keep the prepared index");
        fs::copy(record.join("original"), &index).expect("restore the original index");
        fs::write(record.join("expected"), format!("refs/heads/main\n{old}\n"))
            .expect("record the checkout");
        fs::write(record.join("approved"), format!("{commit}\n")).expect("record the commit");
        Self { repo, commit }
    }

    fn record(&self) -> PathBuf {
        self.repo.path().join(".git").join(SOURCE_INDEX_PENDING)
    }

    fn index(&self) -> Vec<u8> {
        fs::read(self.repo.path().join(".git/index")).expect("read the index")
    }

    fn record_files(&self) -> BTreeMap<OsString, Vec<u8>> {
        fs::read_dir(self.record())
            .expect("list the record")
            .map(|entry| {
                let entry = entry.expect("record entry");
                let content = fs::read(entry.path()).expect("read the record");
                (entry.file_name(), content)
            })
            .collect()
    }

    fn move_branch(&self) {
        test_repo::git(
            self.repo.path(),
            &["update-ref", "refs/heads/main", &self.commit],
        );
    }

    fn mark_published(&self) {
        fs::write(
            self.record().join("published"),
            format!("{}\n", self.commit),
        )
        .expect("mark the commit published");
    }

    async fn recover(&self) -> Result<Option<String>, MergeError> {
        let tree = Tree {
            work: self.repo.path().to_owned(),
            admin: self.repo.path().join(".git"),
        };
        let head = CheckoutHead::read(&tree).await.expect("read HEAD");
        let source = Source {
            name: "source",
            base: head.sha.clone(),
            tree,
            head,
        };
        SourceIndexLock::acquire(&source.tree.admin)
            .expect("lock the index")
            .reconcile(&source)
            .await
    }
}

#[rstest]
#[case::before_git_approved_the_commit(false)]
#[case::before_git_moved_the_branch(true)]
#[tokio::test]
async fn a_commit_cut_off_before_it_was_published_is_forgotten(#[case] approved: bool) {
    let cut_off = CutOffCommit::new();
    if !approved {
        fs::remove_file(cut_off.record().join("approved")).expect("drop the approval");
    }
    let index = cut_off.index();

    let recovered = cut_off.recover().await.expect("recover");

    assert_eq!(recovered, None);
    assert_eq!(cut_off.index(), index);
    assert!(!cut_off.record().exists());
}

#[rstest]
#[case::before_the_hook_marked_it(false, false)]
#[case::before_the_index_was_installed(true, false)]
#[case::after_the_index_was_installed(true, true)]
#[tokio::test]
async fn a_published_commit_gets_its_index(#[case] marked: bool, #[case] installed: bool) {
    let cut_off = CutOffCommit::new();
    let prepared = fs::read(cut_off.record().join("index")).expect("read the prepared index");
    cut_off.move_branch();
    if marked {
        cut_off.mark_published();
    }
    if installed {
        fs::write(cut_off.repo.path().join(".git/index"), &prepared).expect("install the index");
    }

    let recovered = cut_off.recover().await.expect("recover");

    assert_eq!(recovered.as_ref(), Some(&cut_off.commit));
    assert_eq!(cut_off.index(), prepared);
    assert!(!cut_off.record().exists());
}

/// What someone else did to the checkout between the cut-off and the retry.
#[derive(Clone, Copy)]
enum Interference {
    StagedAnotherFile,
    CommittedOnTop,
    MovedTheBranchBack,
    SwitchedBranch,
    TruncatedTheRecord,
}

#[rstest]
#[case::staged_another_file(Interference::StagedAnotherFile, "it differs from the original index")]
#[case::committed_on_top(Interference::CommittedOnTop, "the checkout is refs/heads/main at")]
#[case::moved_the_branch_back(
    Interference::MovedTheBranchBack,
    "the checkout is refs/heads/main at"
)]
#[case::switched_branch(Interference::SwitchedBranch, "the checkout is refs/heads/other at")]
#[case::truncated_the_record(Interference::TruncatedTheRecord, "record is incomplete")]
#[tokio::test]
async fn recovery_refuses_a_checkout_that_changed(
    #[case] interference: Interference,
    #[case] reason: &str,
) {
    let cut_off = CutOffCommit::new();
    let git = |args: &[&str]| test_repo::git(cut_off.repo.path(), args);
    cut_off.move_branch();
    cut_off.mark_published();
    match interference {
        Interference::StagedAnotherFile => {
            fs::write(cut_off.repo.path().join("b.txt"), "mine\n").expect("write");
            git(&["add", "b.txt"]);
        },
        Interference::CommittedOnTop => {
            git(&["commit", "-q", "--allow-empty", "-m", "mine"]);
        },
        Interference::MovedTheBranchBack => {
            git(&["update-ref", "refs/heads/main", "main~1"]);
        },
        Interference::SwitchedBranch => {
            git(&["branch", "other"]);
            git(&["symbolic-ref", "HEAD", "refs/heads/other"]);
        },
        Interference::TruncatedTheRecord => {
            fs::write(cut_off.record().join("expected"), "refs/heads/main\n").expect("truncate");
        },
    }
    let index = cut_off.index();
    let record = cut_off.record_files();

    let refused = cut_off.recover().await.expect_err("refuse to recover");

    assert!(
        matches!(
            &refused,
            MergeError::SourceCommitIndexInstall { name, sha, detail }
                if name == "source" && *sha == cut_off.commit && detail.contains(reason)
        ),
        "{refused:?}"
    );
    assert_eq!(cut_off.index(), index);
    assert_eq!(cut_off.record_files(), record);
}
