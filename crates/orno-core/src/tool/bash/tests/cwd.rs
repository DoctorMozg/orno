//! The working directory and the roots.

use super::*;

#[tokio::test]
async fn cwd_denied_when_roots_is_empty() {
    let tmp = TempDir::new().expect("create tempdir");
    let handler = BashHandler::default();
    let result = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "pwd", "cwd": tmp.path().to_str().unwrap() }),
        )
        .await;

    assert!(
        matches!(result, Err(ToolError::Denied { .. })),
        "cwd without a jail boundary must be denied, got {result:?}",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn no_cwd_with_empty_roots_is_allowed() {
    // Regression guard for the deny scope: the empty-roots
    // deny path must fire ONLY when the LLM passes an explicit `cwd`.
    // A bash call without `cwd` has no chdir to jail, so it must
    // continue to succeed even when the agent has no roots
    // configured. Without this test, a future refactor could move
    // the deny check outside the `if let Some(dir) = &cwd` branch
    // and silently break every agent that runs Bash in its default
    // working directory.
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "echo no-cwd-needed" }),
        )
        .await
        .expect("Bash without cwd must succeed regardless of roots");

    assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
    assert!(
        out.contains("no-cwd-needed"),
        "stdout payload missing: {out}",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cwd_outside_root_is_denied_when_root_is_set() {
    // F3 regression: BashHandler must jail the `cwd` field when policy.roots
    // is non-empty. An LLM trying to cd outside the root must get Denied.
    let root = TempDir::new().expect("create root");
    let outside = TempDir::new().expect("create outside");
    let roots = vec![Root::rw(root.path())];

    let handler = BashHandler::default();
    let err = handler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({
                "command": "pwd",
                "cwd": outside.path().to_str().unwrap()
            }),
        )
        .await
        .expect_err("cwd outside root must be denied");

    assert!(
        matches!(err, ToolError::Denied { .. }),
        "expected Denied, got {err:?}",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cwd_escape_is_denied_not_invocation() {
    let root = TempDir::new().expect("create root");
    let roots = vec![Root::rw(root.path())];

    let err = BashHandler::default()
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "command": "pwd", "cwd": "../" }),
        )
        .await
        .expect_err("cwd escaping the root must be refused");

    assert!(matches!(err, ToolError::Denied { .. }), "got {err:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn cwd_inside_root_is_allowed_when_root_is_set() {
    // Companion: cwd inside the declared root must work normally.
    let root = TempDir::new().expect("create root");
    let canonical = root.path().canonicalize().expect("canonicalize");
    let roots = vec![Root::rw(root.path())];

    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({
                "command": "pwd -P",
                "cwd": root.path().to_str().unwrap()
            }),
        )
        .await
        .expect("cwd inside root must succeed");

    let expected = canonical.to_str().expect("utf8");
    assert!(
        out.contains(expected),
        "output should contain root path {expected}: {out}",
    );
}

// A `cwd` is a read: an ro root jails it but does not refuse it. Bash next to an
// ro root needs a sandbox, so this runs under bubblewrap.
#[cfg(all(target_os = "linux", feature = "sandbox"))]
#[tokio::test]
async fn cwd_inside_a_read_only_root_is_allowed() {
    let root = TempDir::new().expect("create root");
    let canonical = root.path().canonicalize().expect("canonicalize");
    let roots = vec![Root::ro(root.path())];
    let sandbox = SandboxSpec {
        ro: Vec::new(),
        rw: Vec::new(),
        network: false,
    };
    let bwrap = Bwrap::locate().expect("bubblewrap is required to run the sandbox tests");

    let out = BashHandler::with_sandbox(Some(Arc::new(bwrap)))
        .invoke(
            ToolInvocation {
                sandbox: Some(&sandbox),
                ..ToolInvocation::for_test_with_roots("call-1", &roots)
            },
            json!({ "command": "pwd -P", "cwd": root.path().to_str().unwrap() }),
        )
        .await
        .expect("cwd in an ro root must succeed");

    assert!(out.contains(canonical.to_str().expect("utf8")), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn without_a_cwd_the_shell_starts_in_the_first_root() {
    let root = TempDir::new().expect("tempdir");
    let roots = [Root::rw(root.path())];

    let out = BashHandler::default()
        .invoke(
            ToolInvocation::for_test_with_roots("call-1", &roots),
            json!({ "command": "pwd -P" }),
        )
        .await
        .expect("pwd runs");

    let want = root.path().canonicalize().expect("canonical");
    assert!(out.contains(&want.to_string_lossy().to_string()), "{out}");
}
