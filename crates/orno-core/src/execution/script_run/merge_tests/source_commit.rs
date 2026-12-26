//! The commit orno makes for pending files in a source worktree.

use super::*;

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
