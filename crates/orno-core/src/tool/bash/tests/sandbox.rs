//! Calls denied because no sandbox can protect them.

use super::*;

// Without the feature, a sandboxed call is denied even when a `Bwrap` handle is present.
#[cfg(all(unix, not(feature = "sandbox")))]
#[rstest::rstest]
#[case::without_bwrap(false)]
#[case::with_bwrap(true)]
#[tokio::test]
async fn without_the_feature_a_sandboxed_call_is_denied(#[case] has_bwrap: bool) {
    let dir = TempDir::new().expect("create tempdir");
    let marker = dir.path().join("ran");
    let spec = SandboxSpec {
        ro: vec![],
        rw: vec![dir.path().to_path_buf()],
        network: false,
    };
    let handler = BashHandler::with_sandbox(has_bwrap.then(|| {
        Arc::new(Bwrap::for_test(std::path::Path::new("/nonexistent/bwrap")))
            as Arc<dyn SandboxBackend>
    }));

    let err = handler
        .invoke(
            ToolInvocation {
                sandbox: Some(&spec),
                ..ToolInvocation::for_test("call-1")
            },
            json!({ "command": format!("touch {}", marker.display()) }),
        )
        .await
        .expect_err("a sandboxed call must be denied");

    match err {
        ToolError::Denied {
            code: ToolDenialCode::SandboxUnavailable,
            reason,
        } => assert!(reason.contains("`sandbox` cargo feature"), "{reason}"),
        other => panic!("expected a SandboxUnavailable denial, got {other:?}"),
    }
    assert!(!marker.exists(), "the call ran unconfined");
}

#[tokio::test]
async fn bash_without_a_sandbox_next_to_an_ro_root_is_denied() {
    let dir = TempDir::new().expect("tempdir");
    let vendor = dir.path().join("vendor");
    std::fs::create_dir(&vendor).expect("mkdir");
    let roots = vec![Root::rw(dir.path()), Root::ro(&vendor)];
    let marker = vendor.join("ran");

    let err = BashHandler::default()
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "command": format!("touch {}", marker.display()) }),
        )
        .await
        .expect_err("an unsandboxed shell next to an ro root must be denied");

    match err {
        ToolError::Denied {
            code: ToolDenialCode::ReadOnlyRoot,
            reason,
        } => assert!(reason.contains("needs a `sandbox`"), "{reason}"),
        other => panic!("expected a ReadOnlyRoot denial, got {other:?}"),
    }
    assert!(!marker.exists(), "the call ran unconfined");
}
