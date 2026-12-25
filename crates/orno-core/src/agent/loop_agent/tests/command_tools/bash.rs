//! The `Bash` tool under a caller's deadline, sandbox and redactor.

use super::*;

#[tokio::test]
async fn bash_stops_a_running_child_at_the_callers_deadline() {
    let started = Instant::now();
    let inv = ToolInvocation {
        deadline: Some(started + Duration::from_millis(400)),
        ..ToolInvocation::for_test("c1")
    };

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        BashHandler::default().invoke(
            inv,
            json!({ "command": "printf started; exec sleep 8", "timeout_secs": 10 }),
        ),
    )
    .await
    .expect("the caller deadline must end Bash before the requested timeout");

    assert!(
        matches!(result, Err(ToolError::Recoverable {
            kind: RecoverableKind::Timeout, ref message, ..
        }) if message.contains("started")),
        "{result:?}"
    );
}

#[tokio::test]
async fn bash_does_not_spawn_a_child_after_the_callers_deadline() {
    let (_root, root) = worktree();
    let roots = [Root::rw(&root)];
    let inv = ToolInvocation {
        roots: &roots,
        deadline: Some(Instant::now()),
        ..ToolInvocation::for_test("c1")
    };

    let result = BashHandler::default()
        .invoke(
            inv,
            json!({ "command": "touch marker", "timeout_secs": 60 }),
        )
        .await;

    assert!(
        matches!(result, Err(ToolError::Recoverable { kind: RecoverableKind::Timeout, ref message, .. })
            if message.contains("deadline")),
        "{result:?}"
    );
    assert!(
        !root.join("marker").exists(),
        "Bash launched an expired call"
    );
}

#[rstest]
#[case::resolved_workdir(false)]
#[case::escaped_workdir_diagnostic(true)]
#[tokio::test]
async fn bash_checks_resolved_workdir_identities_with_a_secret_only_redactor(
    #[case] escapes: bool,
) {
    const SECRET: &str = "test-bash-private-directory";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = if escapes { other } else { root.clone() }.join(SECRET);
    std::fs::create_dir(&hidden).expect("hidden directory");
    std::os::unix::fs::symlink(&hidden, root.join("alias")).expect("test alias");
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root)];
    let inv = ToolInvocation {
        redactor: Some(&redactor),
        roots: &roots,
        ..ToolInvocation::for_test("c1")
    };

    let result = BashHandler::default()
        .invoke(inv, json!({ "cwd": "alias", "command": "touch marker" }))
        .await;

    if escapes {
        assert!(
            matches!(
                result,
                Err(ToolError::Denied {
                    code: ToolDenialCode::OutsideRoots,
                    ..
                })
            ),
            "{result:?}"
        );
        assert!(
            !format!("{result:?}").contains(SECRET),
            "jail diagnostic quoted the secret"
        );
    } else {
        assert!(
            matches!(result, Err(ToolError::PrivacyBlocked { .. })),
            "resolved workdir must be privacy blocked"
        );
    }
    assert!(!hidden.join("marker").exists());
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::resolved_mount_identity(true)]
#[case::failed_mount_diagnostic(false)]
#[tokio::test]
async fn bash_protects_sandbox_mounts_and_errors_with_a_secret_only_redactor(#[case] exists: bool) {
    use std::io::{Read as _, Seek as _};
    use tracing::instrument::WithSubscriber as _;

    const SECRET: &str = "test-bash-private-mount";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = other.join(SECRET);
    if exists {
        std::fs::create_dir(&hidden).expect("hidden directory");
    }
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root), Root::ro(&hidden)];
    let sandbox = crate::sandbox::SandboxSpec {
        ro: vec![],
        rw: vec![root.clone()],
        network: false,
    };
    let inv = ToolInvocation {
        roots: &roots,
        sandbox: Some(&sandbox),
        redactor: Some(&redactor),
        ..ToolInvocation::for_test("c1")
    };
    let mut trace = tempfile::tempfile().expect("trace file");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(trace.try_clone().expect("trace writer"))
        .finish();

    let result = async {
        tracing::trace!("capturing sandbox diagnostics");
        BashHandler::with_sandbox(Some(bwrap()))
            .invoke(inv, json!({ "command": "touch marker" }))
            .await
    }
    .with_subscriber(crate::test_support::scoped_dispatch::scoped_dispatch(
        subscriber,
    ))
    .await;

    if exists {
        assert!(
            matches!(result, Err(ToolError::PrivacyBlocked { .. })),
            "resolved mount must be privacy blocked"
        );
    } else {
        assert!(matches!(
            result,
            Err(ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            })
        ));
        assert!(
            !format!("{result:?}").contains(SECRET),
            "sandbox diagnostic quoted the secret"
        );
    }
    trace.rewind().expect("rewind traces");
    let mut traces = String::new();
    trace.read_to_string(&mut traces).expect("read traces");
    assert!(traces.contains("capturing sandbox diagnostics"));
    assert!(
        !traces.contains(SECRET),
        "a trace quoted the sandbox secret"
    );
    assert!(!root.join("marker").exists());
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::default(None, "/tmp")]
#[case::explicit(Some("/tmp/explicit"), "/tmp/explicit")]
#[tokio::test]
async fn sandboxed_bash_uses_a_tmpdir_default_and_honors_explicit_overrides(
    #[case] configured: Option<&str>,
    #[case] expected: &str,
) {
    let (_root, root) = worktree();
    let roots = [Root::ro(&root)];
    let sandbox = crate::sandbox::SandboxSpec {
        ro: vec![root],
        rw: vec![],
        network: false,
    };
    let mut bash_env = crate::pipeline::BashEnv::default();
    if let Some(value) = configured {
        bash_env.set.insert(
            "TMPDIR".into(),
            crate::pipeline::SecretString::Literal(value.into()),
        );
    }
    let inv = ToolInvocation {
        roots: &roots,
        sandbox: Some(&sandbox),
        bash_env: &bash_env,
        ..ToolInvocation::for_test("c1")
    };

    let result = BashHandler::with_sandbox(Some(bwrap()))
        .invoke(
            inv,
            json!({ "command": "printf 'tmpdir=<%s>' \"$TMPDIR\"" }),
        )
        .await
        .expect("probe ran inside bubblewrap");

    assert!(result.contains(&format!("tmpdir=<{expected}>")), "{result}");
}

#[expect(
    clippy::await_holding_lock,
    reason = "the lock serializes global trace capture readers"
)]
#[tokio::test(flavor = "current_thread")]
async fn unsandboxed_bash_does_not_quote_a_secret_root_in_its_denial_or_warning() {
    use crate::test_support::trace_capture::{
        TRACE_CAPTURE_LOCK, capture_drain, install_global_capture,
    };

    const SECRET: &str = "test-bash-private-readonly-root";
    let (_root, root) = worktree();
    let (_other, other) = worktree();
    let hidden = other.join(SECRET);
    std::fs::create_dir(&hidden).expect("hidden directory");
    let redactor = Redactor::new(&BTreeMap::from([("FIXTURE".into(), SECRET.into())]));
    let roots = [Root::rw(&root), Root::ro(&hidden)];
    let inv = ToolInvocation {
        roots: &roots,
        redactor: Some(&redactor),
        ..ToolInvocation::for_test("c1")
    };

    let _capture = TRACE_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let buffer = install_global_capture();
    let result = BashHandler::default()
        .invoke(inv, json!({ "command": "touch marker" }))
        .await;

    assert!(
        !capture_drain(&buffer).contains(SECRET),
        "warning quoted a secret root"
    );
    assert!(
        matches!(
            result,
            Err(ToolError::Denied {
                code: ToolDenialCode::ReadOnlyRoot,
                ..
            })
        ),
        "the Bash invocation must be refused"
    );
    assert!(
        !format!("{result:?}").contains(SECRET),
        "denial quoted a secret root"
    );
    assert!(!root.join("marker").exists());
}
