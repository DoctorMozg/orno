//! A target that moves while the merge is published.

use super::*;

#[tokio::test]
async fn a_verified_merge_preserves_a_target_created_during_ref_publication() {
    probe_ref_publication(
        false,
        "execution::script_run::merge_tests::publication_race::a_verified_merge_preserves_a_target_created_during_ref_publication",
    )
    .await;
}

#[tokio::test]
async fn a_verified_merge_preserves_a_target_advanced_during_ref_publication() {
    probe_ref_publication(
        true,
        "execution::script_run::merge_tests::publication_race::a_verified_merge_preserves_a_target_advanced_during_ref_publication",
    )
    .await;
}

async fn probe_ref_publication(existing: bool, test: &str) {
    let Some(probe) = std::env::var_os(GIT_PROBE_DIR) else {
        run_git_probe(
            test,
            r#"
if [ "$(git_command "$@")" = update-ref ] && has_arg refs/heads/orno/integrate "$@" &&
   [ -e "$probe/verified" ]; then
    pause_git
fi
exec git "$@"
"#,
        )
        .await;
        return;
    };
    race_verified_ref_write(Path::new(&probe), existing, RefWriteCheckpoint::UpdateRef).await;
}

#[rstest]
#[case::missing(false)]
#[case::existing(true)]
#[tokio::test]
async fn a_merge_preserves_a_competing_target_written_before_verify_returns(
    #[case] existing: bool,
) {
    let probe = tempfile::tempdir().expect("verifier probe");
    race_verified_ref_write(probe.path(), existing, RefWriteCheckpoint::Verifying).await;
}

#[derive(Clone, Copy)]
enum RefWriteCheckpoint {
    Verifying,
    UpdateRef,
}

fn verified_publication_script(base: &str, probe: &Path, wait_for_writer: bool) -> Script {
    let verifier = r#"
        set -eu
        test "$(cat topic.txt)" = topic
        test "$(git rev-parse --abbrev-ref HEAD)" = HEAD
        : > "$1/verified"
        if [ "$2" = wait ]; then
            polls=0
            while [ ! -e "$1/resume" ]; do
                polls=$((polls + 1))
                [ "$polls" -lt 1000 ] || exit 124
                sleep 0.01
            done
        fi
        : > "$1/verify-returning"
    "#;
    merge_script_with_check(
        &format!(
            r#"const a = await mk("a", {base});
               const written = await put(a, "topic.txt", "topic");
               if (!written.ok) throw new Error(written.stderr);
               try {{ await ctx.merge({{ into, branches: [a], verify: "check" }}); }}
               catch (e) {{ return {{ kind: e.kind, message: e.message }}; }}
               return {{ kind: "unexpected-success" }};"#,
            base = json!(base),
        ),
        Some(json!({
            "argv": ["sh", "-c", verifier, "verify", probe, if wait_for_writer { "wait" } else { "done" }],
        })),
    )
}

async fn write_competing_target(repo: &Path, competing_tip: &str) -> String {
    use crate::util::git;

    tokio::time::timeout(Duration::from_secs(5), async {
        let prior = git::checked(
            repo,
            &[
                "branch",
                "--list",
                "--format=%(objectname)",
                "orno/integrate",
            ],
        )
        .await
        .expect("read the publication target before the competing write");
        git::checked(repo, &["branch", "-f", "orno/integrate", competing_tip])
            .await
            .expect("independent Git writer updates the publication target");
        let written = git::checked(repo, &["rev-parse", "refs/heads/orno/integrate"])
            .await
            .expect("read the competing tip at the publication target");
        assert_eq!(written, competing_tip);
        prior
    })
    .await
    .expect("independent Git writer finishes before its deadline")
}

async fn race_verified_ref_write(probe: &Path, existing: bool, checkpoint: RefWriteCheckpoint) {
    let fx = Fixture::new();
    let base = fx.git(&["rev-parse", "HEAD"]);
    if existing {
        fx.git(&["branch", "orno/integrate", &base]);
    }
    fx.git(&["commit", "-q", "--allow-empty", "-m", "competing tip"]);
    let competing_tip = fx.git(&["rev-parse", "HEAD"]);
    assert_ne!(base, competing_tip);
    let verifying = matches!(checkpoint, RefWriteCheckpoint::Verifying);
    let marker = probe.join(if verifying { "verified" } else { "paused" });
    let s = verified_publication_script(&base, probe, verifying);
    let mut merging = std::pin::pin!(run(&fx, &s));
    tokio::select! {
        () = wait_for_git_checkpoint(&marker) => {},
        finished = &mut merging => panic!("merge finished before the {} checkpoint: {:?}", marker.display(), finished.outcome),
    }
    assert!(
        probe.join("verified").exists(),
        "verification checked the detached staged merge"
    );
    let verifier_returning = probe.join("verify-returning");
    assert_eq!(verifier_returning.exists(), !verifying);
    let prior = write_competing_target(&fx.path(), &competing_tip).await;
    std::fs::write(probe.join("resume"), []).expect("release the ref write");

    let done = tokio::time::timeout(Duration::from_secs(5), merging)
        .await
        .expect("the competing write settles the merge");
    assert!(
        verifier_returning.exists(),
        "verification completed after the probe"
    );
    let out = output(&done);
    assert_eq!(fx.git(&["rev-parse", "orno/integrate"]), competing_tip);
    assert!(!files_in(&fx, "orno/integrate").contains(&"topic.txt".to_string()));
    assert_eq!(out["kind"], "executor_error", "{out}");
    assert!(
        out["message"]
            .as_str()
            .expect("ref update error")
            .contains("orno/integrate")
    );
    assert!(steps(&done).is_empty());
    assert_eq!(
        prior,
        if existing { base.as_str() } else { "" },
        "the pre-publication target must still match its initial state"
    );
}
