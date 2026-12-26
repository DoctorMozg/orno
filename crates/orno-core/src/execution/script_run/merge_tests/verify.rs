//! The verify command and what it decides.

use super::*;

#[tokio::test]
async fn a_failed_verify_undoes_that_merge_and_later_branches_still_merge() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b"); const c = await mk("c");
           await put(a, "fa.txt", "A"); await put(b, "BAD", "B"); await put(c, "fc.txt", "C");
           return await ctx.merge({ into, branches: [a, b, c], verify: "check" });"#,
    );

    let done = run(&fx, &s).await;

    let res = output(&done);
    assert_eq!(
        statuses(&res),
        pairs(&[("a", "merged"), ("b", "verify_failed"), ("c", "merged")])
    );
    assert!(res["results"][1].get("sha").is_none());
    assert!(res["results"][1].get("stderr_tail").is_some());
    assert_eq!(
        fx.git(&["rev-parse", "orno/integrate^1"]),
        res["results"][0]["sha"].as_str().expect("sha"),
        "c's merge sits right on a's, as if b never happened"
    );
    let files = files_in(&fx, "orno/integrate");
    assert!(!files.contains(&"BAD".to_string()));
    assert!(files.contains(&"fa.txt".to_string()) && files.contains(&"fc.txt".to_string()));
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    let events = steps(&done);
    let [_, _, third] = events.as_slice() else {
        panic!("expected three merge steps: {events:?}");
    };
    assert_eq!(third["branch"], "c");
    assert_eq!(third["status"], "merged");
    assert_eq!(third["sha"], published);
    assert_eq!(res["results"][2]["sha"], published);
    assert_eq!(res["head_sha"], published);
}

#[tokio::test]
async fn a_symbolic_base_still_undoes_a_failed_verify_before_the_target_exists() {
    let fx = Fixture::new();
    let original_base = fx.git(&["rev-parse", "HEAD"]);
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "BAD", "A"); await put(b, "fb.txt", "B");
           const res = await ctx.merge({
             into, verify: "check",
             branches: [{ ...a, base_sha: "HEAD" }, { ...b, base_sha: "HEAD" }],
           });
           return { base: a.base_sha, res };"#,
    );

    let done = run(&fx, &s).await;

    let out = output(&done);
    assert_eq!(out["base"], original_base);
    let res = &out["res"];
    assert_eq!(
        statuses(res),
        pairs(&[("a", "verify_failed"), ("b", "merged")])
    );
    let files = files_in(&fx, "refs/heads/orno/integrate");
    assert!(
        !files.contains(&"BAD".to_string()),
        "the unverified merge was published: {files:?}"
    );
    assert!(files.contains(&"fb.txt".to_string()), "{files:?}");
    assert_eq!(
        fx.git(&["rev-parse", "refs/heads/orno/integrate^1"]),
        original_base,
        "b's merge sits on the original base, as if a never happened"
    );
    let published = fx.git(&["rev-parse", "refs/heads/orno/integrate"]);
    assert_eq!(res["head_sha"], published);
    assert_eq!(res["results"][1]["sha"], published);
    let events = steps(&done);
    let [_, second] = events.as_slice() else {
        panic!("expected two merge steps: {events:?}");
    };
    assert_eq!(second["branch"], "b");
    assert_eq!(second["sha"], published);
    // A symbolic base must be resolved once, not echoed back where a commit id belongs.
    assert_ne!(res["head_sha"], "HEAD");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::read_only(false)]
#[case::writable_sibling(true)]
#[tokio::test]
async fn merge_verify_respects_read_only_and_writable_mounts(#[case] writable: bool) {
    let fx = Fixture::new();
    let here = std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir");
    let (ro, rw) = if writable {
        (vec![here.join("a.txt")], vec![here.join("scratch")])
    } else {
        (vec![], vec![])
    };
    let mut probe = "test \"$(cat a.txt)\" = one || exit 2; \
        if (printf replaced > a.txt) 2>/dev/null; then exit 1; fi;"
        .to_string();
    if writable {
        probe.push_str(" printf written > scratch/out && test \"$(cat scratch/out)\" = written");
    }
    let check = json!({
        "argv": ["sh", "-c", probe],
        "sandbox": { "ro": ro, "rw": rw, "network": false },
    });
    let s = merge_script_with_check(
        r#"const a = await mk("a");
           await ctx.cmd.sh(["mkdir scratch && echo kept > scratch/input"], { workspace: a });
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(check),
    );
    let setup = TapeSetup {
        repo: Some(fx.path()),
        bwrap: Some(Arc::new(
            crate::sandbox::Bwrap::locate().expect("bubblewrap required"),
        )),
        ..TapeSetup::default()
    };

    let done = run_script_with(&s, FakeTransport::echo(), 1, setup).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "merged")]));
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "one");
}

#[rstest]
#[case::mount(Probe::RebaseMount)]
#[case::old_root(Probe::RebaseOldRoot)]
#[case::current_dir(Probe::RebaseCurrentDir)]
#[tokio::test(flavor = "current_thread")]
async fn merge_verify_leaves_the_runtime_free_during_mount_rebasing(#[case] probe: Probe) {
    let fx = Fixture::new();
    let here = std::env::current_dir()
        .and_then(|dir| dir.canonicalize())
        .expect("current dir");
    let mount = here.join(fx.path().file_name().expect("unique repo name"));
    let s = merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "feature.txt", "feature");
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(json!({
            "argv": ["true"],
            "sandbox": { "ro": [mount], "rw": [], "network": false },
        })),
    );

    let done = with_heartbeat(probe, &fx.run_dir(), run(&fx, &s)).await;

    assert_eq!(statuses(&output(&done)), pairs(&[("a", "verify_failed")]));
}

const TYPED_VERIFY_DIAGNOSTIC: &str = "typed verifier rejected staged change";
const VERIFY_LIMIT_SECS: u64 = 30;

struct TypedMergeVerifier {
    exit_code: Option<i64>,
    signal: Option<i32>,
    timed_out: bool,
    typed_calls: AtomicUsize,
    generic_calls: AtomicUsize,
}

#[async_trait::async_trait]
impl NodeExecutor for TypedMergeVerifier {
    async fn execute(
        &self,
        _run_id: &str,
        id: &str,
        _request: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        self.generic_calls.fetch_add(1, Ordering::Relaxed);
        Err(NodeError::Execution {
            id: id.to_string(),
            source: std::io::Error::other("merge verify called generic execute").into(),
        })
    }

    async fn run_shell(
        &self,
        run_id: &str,
        id: &str,
        request: ShellNodeRequest,
    ) -> Result<ShellOutput, NodeError> {
        assert_eq!(run_id, "run_test");
        assert_eq!(id, "merge#1");
        assert_eq!(
            request.timeout,
            Some(Duration::from_secs(VERIFY_LIMIT_SECS))
        );
        let cwd = request.cwd.expect("verification has a staging directory");
        assert_eq!(
            std::fs::read_to_string(cwd.join("fa.txt")).expect("staging contains the change"),
            "A\n"
        );
        self.typed_calls.fetch_add(1, Ordering::Relaxed);
        Ok(ShellOutput {
            stdout: String::new(),
            stderr: TYPED_VERIFY_DIAGNOSTIC.to_string(),
            exit_code: self.exit_code,
            signal: self.signal,
            timed_out: self.timed_out,
        })
    }
}

fn existing_target_merge_script(real_exit_code: i64) -> Script {
    merge_script_with_check(
        r#"const a = await mk("a"); await put(a, "fa.txt", "A");
           return await ctx.merge({ into, branches: [a], verify: "check" });"#,
        Some(json!({
            "argv": ["sh", "-c", format!("echo configured verifier >&2; exit {real_exit_code}")],
            "timeout_secs": VERIFY_LIMIT_SECS,
        })),
    )
}

#[rstest]
#[case::success(0)]
#[case::failure(7)]
#[tokio::test]
async fn real_verify_controls_publication_of_an_existing_target(#[case] exit_code: i64) {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);

    let done = run(&fx, &existing_target_merge_script(exit_code)).await;

    let result = output(&done);
    let tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(result["head_sha"], tip);
    if exit_code == 0 {
        assert_eq!(statuses(&result), pairs(&[("a", "merged")]));
        assert_ne!(tip, before);
        assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
    } else {
        assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
        assert_eq!(tip, before);
        assert_eq!(result["results"][0]["stderr_tail"], "configured verifier");
    }
}

#[rstest]
#[case::success(Some(0), None, false, true)]
#[case::failure(Some(7), None, false, false)]
#[case::signal(None, Some(15), false, false)]
#[case::timeout(None, None, true, false)]
#[tokio::test]
async fn typed_verify_controls_publication_of_an_existing_target(
    #[case] typed_exit_code: Option<i64>,
    #[case] signal: Option<i32>,
    #[case] timed_out: bool,
    #[case] should_publish: bool,
) {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);
    let verifier = Arc::new(TypedMergeVerifier {
        exit_code: typed_exit_code,
        signal,
        timed_out,
        typed_calls: AtomicUsize::new(0),
        generic_calls: AtomicUsize::new(0),
    });
    let real_exit_code = if should_publish { 7 } else { 0 };

    let done = run_script_with(
        &existing_target_merge_script(real_exit_code),
        FakeTransport::echo(),
        4,
        TapeSetup {
            repo: Some(fx.path()),
            merge_shell_executor: Some(verifier.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    let result = output(&done);
    let tip = fx.git(&["rev-parse", EXISTING_TARGET]);
    assert_eq!(result["head_sha"], tip);
    if should_publish {
        assert_ne!(tip, before, "typed success advances the existing ref");
        assert_eq!(
            fx.git(&["rev-parse", "orno/integrate^1"]),
            before,
            "the published merge advances from the existing tip"
        );
        assert_eq!(fx.git(&["show", "orno/integrate:fa.txt"]), "A");
        assert_eq!(statuses(&result), pairs(&[("a", "merged")]));
        assert_eq!(result["results"][0]["sha"], tip);
    } else {
        assert_eq!(tip, before, "typed failure preserves the exact target SHA");
        assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
        assert!(result["results"][0].get("sha").is_none());
        assert_eq!(result["results"][0]["stderr_tail"], TYPED_VERIFY_DIAGNOSTIC);
    }
    assert_eq!(verifier.typed_calls.load(Ordering::Relaxed), 1);
    assert_eq!(verifier.generic_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn merge_verify_refuses_an_executor_without_typed_shell_support() {
    let fx = Fixture::new();
    let before = fx.git(&["rev-parse", "HEAD"]);
    fx.git(&["branch", "orno/integrate", &before]);
    let verifier = Arc::new(GenericOnlyShell::default());

    let done = run_script_with(
        &existing_target_merge_script(0),
        FakeTransport::echo(),
        4,
        TapeSetup {
            repo: Some(fx.path()),
            merge_shell_executor: Some(verifier.clone()),
            ..TapeSetup::default()
        },
    )
    .await;

    let result = output(&done);
    assert_eq!(statuses(&result), pairs(&[("a", "verify_failed")]));
    assert_eq!(result["head_sha"], before);
    assert_eq!(fx.git(&["rev-parse", EXISTING_TARGET]), before);
    assert!(result["results"][0].get("sha").is_none());
    let diagnostic = result["results"][0]["stderr_tail"]
        .as_str()
        .expect("verify failure diagnostic");
    assert!(
        diagnostic.starts_with("verify could not run:"),
        "{diagnostic}"
    );
    assert_eq!(verifier.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn a_verify_that_rewrites_tracked_files_does_not_spoil_the_next_merge() {
    let fx = Fixture::new();
    let s = merge_script(
        r#"const a = await mk("a"); const b = await mk("b");
           await put(a, "fa.txt", "A"); await put(b, "a.txt", "B");
           return await ctx.merge({ into, branches: [a, b], verify: "dirty" });"#,
    );

    let done = run(&fx, &s).await;

    assert_eq!(
        statuses(&output(&done)),
        pairs(&[("a", "merged"), ("b", "merged")])
    );
    assert_eq!(fx.git(&["show", "orno/integrate:a.txt"]), "B");
}
