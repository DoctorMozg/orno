//! Command tools next to roots and sandboxes.

use super::*;

/// `vendor`, `vendor/x` and `src` under one canonical temp dir.
fn tree() -> (TempDir, PathBuf) {
    let dir = tmp();
    let base = dir.path().canonicalize().expect("canonical tempdir");
    for sub in ["vendor/x", "src"] {
        std::fs::create_dir_all(base.join(sub)).expect("mkdir");
    }
    (dir, base)
}

#[rstest]
#[case::caller_ro_root(true)]
#[case::ancestor_ro_root(false)]
#[tokio::test]
async fn unsandboxed_command_next_to_an_ro_root_is_denied_without_running(#[case] on_caller: bool) {
    let (_dir, base) = tree();
    let marker = base.join("src/ran");
    let h = handler(
        "touch",
        json!({ "argv": ["touch", marker], "tool": tool_block("mutations", false) }),
    );
    let caller_roots = if on_caller {
        vec![Root::rw(&base), Root::ro(base.join("vendor"))]
    } else {
        vec![Root::rw(&base)]
    };
    let ancestors: Vec<Arc<[Root]>> = if on_caller {
        Vec::new()
    } else {
        vec![Arc::from(vec![Root::ro(base.join("vendor"))])]
    };

    let got = h
        .invoke(
            ToolInvocation {
                ancestor_roots: &ancestors,
                ..ToolInvocation::for_test_with_roots("c1", &caller_roots)
            },
            json!({}),
        )
        .await;

    assert_read_only_root_denial(&got);
    assert!(!marker.exists(), "the command ran unconfined");
}

#[tokio::test]
async fn unsandboxed_command_runs_next_to_rw_roots_only() {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base)];
    let h = handler(
        "echo",
        json!({ "argv": ["echo", "rw-only"], "tool": tool_block("mutations", false) }),
    );

    let out = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await
        .expect("no ro root, nothing to protect");

    assert!(out.contains("rw-only"), "{out}");
}

// Caller roots: rw `base`, ro `base/vendor`. The denial precedes bwrap, so none is needed.
#[rstest]
#[case::rw_equal_to_the_ro_root("vendor")]
#[case::rw_containing_the_ro_root("")]
#[case::rw_inside_the_ro_root("vendor/x")]
#[tokio::test]
async fn sandbox_rw_overlapping_an_ro_root_is_denied(#[case] rw: &str) {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let rw_path = if rw.is_empty() {
        base.clone()
    } else {
        base.join(rw)
    };
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [rw_path], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await;

    assert_read_only_root_denial(&got);
}

#[tokio::test]
async fn sandbox_rw_overlapping_an_ancestor_ro_root_is_denied() {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base)];
    let ancestors: Vec<Arc<[Root]>> = vec![Arc::from(vec![Root::ro(base.join("vendor"))])];
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [base.join("vendor/x")], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(
            ToolInvocation {
                ancestor_roots: &ancestors,
                ..ToolInvocation::for_test_with_roots("c1", &roots)
            },
            json!({}),
        )
        .await;

    assert_read_only_root_denial(&got);
}

// Lexically under `src`, canonically the ro root.
#[tokio::test]
async fn sandbox_rw_symlinked_into_an_ro_root_is_denied() {
    let (_dir, base) = tree();
    std::os::unix::fs::symlink(base.join("vendor"), base.join("src/link")).expect("symlink");
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let h = handler(
        "gen",
        json!({
            "argv": ["true"],
            "sandbox": { "ro": [here()], "rw": [base.join("src/link")], "network": false },
            "tool": tool_block("mutations", false),
        }),
    );

    let got = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await;

    assert_read_only_root_denial(&got);
}

// Caller roots: rw `base`, ro `base/vendor`; neither command can write into `vendor`.
#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[rstest]
#[case::read_only_command(None)]
#[case::rw_beside_the_ro_root(Some("src"))]
#[tokio::test]
async fn sandboxed_command_clear_of_ro_roots_runs(#[case] rw: Option<&str>) {
    let (_dir, base) = tree();
    let roots = vec![Root::rw(&base), Root::ro(base.join("vendor"))];
    let rw: Vec<PathBuf> = rw.map(|sub| base.join(sub)).into_iter().collect();
    let effect = if rw.is_empty() {
        "read_only"
    } else {
        "mutations"
    };
    let h = handler_with(
        "probe",
        json!({
            "argv": ["echo", "sandboxed-ok"],
            "sandbox": { "ro": [here()], "rw": rw, "network": false },
            "tool": tool_block(effect, false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap())),
    );

    let out = h
        .invoke(ToolInvocation::for_test_with_roots("c1", &roots), json!({}))
        .await
        .expect("no rw path touches the ro root");

    assert!(out.contains("sandboxed-ok"), "{out}");
}

// A handler that dropped the sandbox would run `touch` unconfined here.
#[tokio::test]
async fn sandboxed_command_without_bwrap_is_denied_as_sandbox_unavailable() {
    let dir = tmp();
    let marker = dir.path().join("ran");
    let h = handler(
        "touch",
        json!({
            "argv": ["touch", marker],
            "sandbox": { "ro": [here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
    );

    let got = h.invoke(ToolInvocation::for_test("c1"), json!({})).await;

    assert!(
        matches!(
            got,
            Err(ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                ..
            })
        ),
        "expected a sandbox_unavailable denial like Bash's, got {got:?}",
    );
    assert!(!marker.exists(), "the command ran unconfined");
}

#[cfg(all(feature = "sandbox", target_os = "linux"))]
#[tokio::test]
async fn sandboxed_read_only_command_cannot_write_its_ro_path() {
    let dir = tmp();
    let ro = dir.path().canonicalize().expect("canonical tempdir");
    let h = handler_with(
        "scribble",
        json!({
            "argv": ["sh", "-c", "touch \"$1/x\"", "sh", ro],
            // An untranslated EROFS message, whatever the host's LANG.
            "env": { "LC_ALL": "C" },
            "sandbox": { "ro": [ro, here()], "rw": [], "network": false },
            "tool": tool_block("read_only", false),
        }),
        ShellExecutor::default().with_sandbox(Some(bwrap())),
    );

    let (kind, message) =
        expect_recoverable(h.invoke(ToolInvocation::for_test("c1"), json!({})).await);

    assert_eq!(kind, RecoverableKind::ToolReported);
    assert!(message.contains("exit code"), "{message}");
    assert!(message.contains("Read-only file system"), "{message}");
    assert!(!ro.join("x").exists(), "the sandbox let a write through");
}
