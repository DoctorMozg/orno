//! The index of a source worktree, including an interrupted update.

use super::*;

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

fn source_merge_request(source: &crate::node::MergeBranch) -> NodeRequest {
    use crate::node::MergeNodeRequest;

    NodeRequest::Merge(Box::new(MergeNodeRequest {
        into: "orno/integrate".into(),
        branches: vec![source.clone()],
        verify: None,
        message: None,
    }))
}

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

struct SourceIndexObstruction {
    index: PathBuf,
    parked: PathBuf,
    original: Vec<u8>,
}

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
