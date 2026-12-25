use super::*;
use crate::pipeline::Root;

use serde_json::json;
use tempfile::TempDir;

#[tokio::test]
async fn runs_simple_command_and_captures_stdout() {
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "echo hello" }),
        )
        .await
        .expect("echo should succeed");

    assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
    assert!(
        out.contains("hello"),
        "stdout should contain 'hello': {out}"
    );
}

#[tokio::test]
async fn captures_stderr_output() {
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "echo err 1>&2" }),
        )
        .await
        .expect("stderr redirect should succeed");

    assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
    assert!(out.contains("err"), "stderr should contain 'err': {out}");
}

#[tokio::test]
async fn returns_nonzero_exit_code_in_output_not_as_error() {
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "exit 42" }),
        )
        .await
        .expect("non-zero exit must not be an error");

    assert!(
        out.contains("exit_code: 42"),
        "output should contain exit_code 42: {out}"
    );
}

#[tokio::test]
async fn missing_command_arg_returns_invalid_args() {
    let handler = BashHandler::default();
    let err = handler
        .invoke(ToolInvocation::for_test("call-1"), json!({}))
        .await
        .expect_err("missing command must fail");

    match err {
        ToolError::InvalidArgs { name, message } => {
            assert_eq!(name, "Bash");
            assert!(message.contains("command"), "unexpected message: {message}");
        },
        other => panic!("expected InvalidArgs, got {other:?}"),
    }
}

#[test]
fn schema_contains_expected_fields() {
    let schema = BashHandler::default().schema();

    assert_eq!(
        schema["type"].as_str(),
        Some("object"),
        "schema root must be an object: {schema}"
    );

    let properties = schema["properties"]
        .as_object()
        .expect("schema must expose a properties object");
    for field in ["command", "timeout_secs", "cwd"] {
        assert!(
            properties.contains_key(field),
            "properties missing {field}: {schema}"
        );
    }

    let required: Vec<&str> = schema["required"]
        .as_array()
        .expect("schema must expose a required array")
        .iter()
        .map(|v| v.as_str().expect("required entries are strings"))
        .collect();
    assert!(
        required.contains(&"command"),
        "`command` must be required: {required:?}"
    );
    assert!(
        !required.contains(&"timeout_secs"),
        "`timeout_secs` must remain optional: {required:?}"
    );
    assert!(
        !required.contains(&"cwd"),
        "`cwd` must remain optional: {required:?}"
    );
}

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

/// F16 regression: switching from `try_join!` to `join!` must still
/// drain both pipes to EOF when the child writes to stdout *and*
/// stderr in the same invocation. Both payloads must reach the
/// captured output verbatim.
#[tokio::test]
async fn bash_join_drains_both_pipes_on_eof() {
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({
                "command": "echo out_marker; echo err_marker 1>&2",
            }),
        )
        .await
        .expect("dual-stream write should succeed");

    assert!(out.contains("exit_code: 0"), "unexpected output: {out}");
    assert!(
        out.contains("out_marker"),
        "stdout payload missing from captured output: {out}",
    );
    assert!(
        out.contains("err_marker"),
        "stderr payload missing from captured output: {out}",
    );
}

/// F6 regression: on Unix the child must run in its own process
/// group. The handler spawns `/bin/sh -c <command>`, so `$$` inside
/// the command is the *direct* child's PID. With `process_group(0)`
/// set, that child became its own group leader, so its PGID equals
/// its PID. Without the fix, the child would inherit the test
/// runner's process group and the two would differ.
#[cfg(unix)]
#[tokio::test]
async fn bash_process_group_is_set() {
    let handler = BashHandler::default();
    let out = handler
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({
                "command": "echo $$; ps -o pgid= -p $$",
            }),
        )
        .await
        .expect("pgid query should succeed");

    assert!(out.contains("exit_code: 0"), "unexpected output: {out}");

    // Pull the two whitespace-separated numbers out of stdout: the
    // first is the child shell's PID (`$$`), the second is the PGID
    // reported by `ps`. The handler's output format places stdout
    // after the `stdout:\n` line and before `stderr:`.
    let stdout_section = out
        .split("stdout:\n")
        .nth(1)
        .and_then(|s| s.split("\nstderr:").next())
        .expect("stdout section present");
    let nums: Vec<u32> = stdout_section
        .split_whitespace()
        .filter_map(|s| s.parse::<u32>().ok())
        .collect();
    assert_eq!(
        nums.len(),
        2,
        "expected two numeric tokens (PID, PGID) in {stdout_section:?}",
    );
    assert_eq!(
        nums[0], nums[1],
        "child must be its own process group leader: PID={} PGID={}",
        nums[0], nums[1],
    );
}

#[cfg(unix)]
#[tokio::test]
async fn background_grandchild_does_not_hang_the_tool() {
    let handler = BashHandler::default();
    let call = handler.invoke(
        ToolInvocation::for_test("call-1"),
        json!({ "command": "sleep 100 & echo hi" }),
    );
    let out = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("Bash must not wait for the grandchild")
        .unwrap();
    assert!(out.contains("exit_code: 0") && out.contains("hi"), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn private_bash_omits_a_pipe_closed_by_group_cleanup() {
    let middleware = crate::middleware::ResolvedMiddleware {
        pii: Some(Default::default()),
        ..Default::default()
    };
    let handler = BashHandler::default();
    let command = "printf complete; exec 1>&-; printf partial >&2; sleep 30 &";
    for policy in [None, Some(&middleware)] {
        let mut invocation = ToolInvocation::for_test("call-1");
        invocation.middleware = policy;
        let out = handler
            .invoke(invocation, json!({ "command": command }))
            .await
            .unwrap();
        assert!(out.contains("complete"), "{out}");
        assert_eq!(out.contains("partial"), policy.is_none(), "{out}");
        assert_eq!(out.contains("stderr omitted"), policy.is_some(), "{out}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn bash_with_controls_off_does_not_wait_for_late_background_output() {
    let out = BashHandler::default()
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "printf leader; (sleep 0.35; printf late) &" }),
        )
        .await
        .unwrap();
    assert!(out.contains("leader"), "{out}");
    assert!(!out.contains("late"), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn timeout_is_recoverable_and_keeps_partial_output() {
    let err = BashHandler::default()
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "echo started; sleep 100", "timeout_secs": 1 }),
        )
        .await
        .expect_err("command must time out");
    assert!(
        matches!(
            &err,
            ToolError::Recoverable { kind: RecoverableKind::Timeout, message, .. }
                if message.contains("started")
        ),
        "{err:?}",
    );
}

#[cfg(unix)]
#[tokio::test]
async fn timed_out_command_leaves_no_grandchild() {
    use crate::util::child_guard::test_support::{read_pid_file, wait_until_gone};
    let tmp = TempDir::new().expect("create tempdir");
    let pid_file = tmp.path().join("pid");
    let command = format!("sleep 100 & echo $! > {}; wait", pid_file.display());

    let err = BashHandler::default()
        .invoke(
            ToolInvocation::for_test("call-1"),
            json!({ "command": command, "timeout_secs": 1 }),
        )
        .await
        .expect_err("command must time out");
    assert!(format!("{err:?}").contains("timed out"), "{err:?}");

    let pid = read_pid_file(&pid_file).await;
    assert!(
        wait_until_gone(pid).await,
        "grandchild {pid} survived the timeout"
    );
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

#[cfg(unix)]
async fn capture_large_cargo_failure(stderr_variant: &str, status_width: &str) -> BashCapture {
    let script = r#"
            printf 'running 20001 tests\n'
            i=0
            while [ "$i" -lt 20000 ]; do
                printf 'test fixture::passing_case_%s ... ok\n' "$i"
                if [ "$i" -eq 10000 ]; then
                    row='   Compiling synthetic_fixture_with_a_name_long_enough_to_pad_a_warning v0.1.0'
                    if [ "$1" = warning ]; then
                        diagnostic='warning: gap fixture'
                        printf '%s\n%-*s\n' "$diagnostic" "$((${#row} - ${#diagnostic} - 1))" ' --> tests/gap.rs:19:7' >&2
                    else
                        printf '%s\n' "$row" >&2
                    fi
                fi
                printf '   Compiling synthetic_fixture_%s v0.1.0\n' "$i" >&2
                i=$((i + 1))
            done
            printf '%s\n' 'test fixture::stdout_assertion ... FAILED' 'failures:' '---- fixture::stdout_assertion stdout ----' \
                "thread 'fixture::stdout_assertion' panicked at tests/stdout_fixture.rs:41:9:" 'assertion `left == right` failed: stdout marker' \
                'failures:' '    fixture::stdout_assertion' \
                'test result: FAILED. 20000 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s'
            printf '    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s\n' >&2
            printf '     Running unittests src/lib.rs (target/debug/deps/%0*d)\n' "$2" 0 >&2
            printf '%s\n' "thread 'fixture::stderr_assertion' panicked at tests/stderr_fixture.rs:73:5:" \
                'assertion failed: stderr marker' 'error: test failed, to rerun pass `--lib`' >&2
            exit 101
        "#;
    let mut child = Command::new("/bin/sh");
    child.args(["-c", script, "fixture", stderr_variant, status_width]);
    capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn projects_failure_evidence_beyond_the_prefix_on_both_streams() {
    let captured = capture_large_cargo_failure("progress", "16").await;
    let Finished::Exited(done) = &captured.finished else {
        panic!("fixture timed out")
    };
    assert!(!done.stdout.is_complete() && !done.stderr.is_complete());
    assert_eq!(done.status.code(), Some(101));
    let baseline = captured.render_fallback().unwrap();
    assert!(!baseline.contains("stdout_assertion") && !baseline.contains("stderr_assertion"));
    let expanded = captured.projection(2_000).expect("full diagnostics fit");
    assert!(
        expanded.len() <= 1_000,
        "{} bytes: {expanded}",
        expanded.len()
    );
    let projected = captured.render(Some(1_000)).unwrap();
    assert_eq!(projected, expanded);
    let (header, streams) = projected.split_once("\nstdout:\n").unwrap();
    let (stdout, stderr) = streams.split_once("\nstderr:\n").unwrap();
    assert!(header.starts_with("exit_code: 101\n"), "{header}");
    assert!(header.contains("stdout omitted") && header.contains("stderr omitted"));
    for expected in [
        "fixture::stdout_assertion",
        "tests/stdout_fixture.rs:41:9",
        "assertion `left == right` failed: stdout marker",
        "20000 passed; 1 failed",
    ] {
        assert!(
            stdout.contains(expected),
            "missing {expected:?} in {stdout:?}"
        );
    }
    for expected in [
        "fixture::stderr_assertion",
        "tests/stderr_fixture.rs:73:5",
        "assertion failed: stderr marker",
        "    Finished `test` profile [unoptimized + debuginfo] target(s) in 0.01s",
        "     Running unittests src/lib.rs (target/debug/deps/0000000000000000)",
    ] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in {stderr:?}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn falls_back_when_ambiguous_cargo_status_rows_exceed_cap() {
    let captured = capture_large_cargo_failure("progress", "460").await;
    let expanded = captured.projection(2_000).expect("full diagnostics fit");
    assert!(expanded.len() > 1_000);
    assert!(expanded.contains("Running unittests"), "{expanded}");
    assert!(captured.projection(1_000).is_none());
    assert_eq!(
        captured.render(Some(1_000)).unwrap(),
        captured.render_fallback().unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_stderr_gap_with_warning_inside_identical_windows() {
    let progress = capture_large_cargo_failure("progress", "16").await;
    let warning = capture_large_cargo_failure("warning", "16").await;
    let Finished::Exited(done) = &progress.finished else {
        panic!("fixture timed out")
    };
    let Finished::Exited(with_warning) = &warning.finished else {
        panic!("fixture timed out")
    };
    assert_eq!(with_warning.status.code(), done.status.code());
    assert_eq!(with_warning.stderr.prefix.bytes, done.stderr.prefix.bytes);
    assert_eq!(with_warning.stderr.tail, done.stderr.tail);
    assert_eq!(with_warning.stderr.prefix.total, done.stderr.prefix.total);
    assert_eq!(with_warning.stderr.gap(), done.stderr.gap());
    assert_eq!(with_warning.stderr.reached_eof, done.stderr.reached_eof);
    assert!(progress.projection(1_000).is_some());
    assert!(
        warning.projection(1_000).is_none(),
        "stderr gap hid a diagnostic"
    );
    assert_eq!(
        warning.render(Some(1_000)).unwrap(),
        progress.render_fallback().unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn review_regression_reports_insufficient_evidence_at_tiny_cap() {
    let captured = capture_large_cargo_failure("progress", "16").await;
    assert!(captured.projection(usize::MAX).is_some());
    for cap in [0, 1, 16] {
        let error = captured
            .render_for_model(cap)
            .expect_err("a cap too small for the omission marker must report failure");
        assert!(matches!(error, ToolError::Invocation { .. }), "{error:?}");
        let detail = std::error::Error::source(&error).unwrap().to_string();
        assert!(detail.contains("insufficient output cap"), "{detail}");
        assert!(detail.contains("exit_code: 101"), "{detail}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn review_regression_declined_projection_keeps_bounded_error_prefix() {
    let mut child = Command::new("/bin/sh");
    child.args([
        "-c",
        "printf 'fixture diagnostic: compilation stopped\\n'; printf '%0256d\\n' 0; exit 1",
    ]);
    let captured = capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap();
    assert!(captured.projection(usize::MAX).is_none());
    let rendered = captured.render_for_model(128).unwrap();
    assert!(rendered.starts_with("exit_code: 1\nstdout:\n"));
    assert!(rendered.contains("fixture diagnostic: compilation stopped"));
    assert!(rendered.len() <= 128);
    assert!(rendered.ends_with('…'), "{rendered}");
    assert!(matches!(
        captured.render_for_model(2),
        Err(ToolError::Invocation { .. })
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn ambiguous_command_keeps_bounded_fallback_and_incomplete_metadata() {
    let captured = BashHandler::default()
        .invoke_captured(
            ToolInvocation::for_test("call-1"),
            json!({ "command": "head -c 262145 /dev/zero | tr '\\000' x", "timeout_secs": 5 }),
            true,
        )
        .await
        .unwrap();
    let Finished::Exited(done) = &captured.finished else {
        panic!("fixture timed out")
    };
    assert_eq!(
        done.stdout.gap(),
        MAX_OUTPUT_BYTES_PER_STREAM..MAX_OUTPUT_BYTES_PER_STREAM + 1
    );
    assert!(!done.stdout.is_complete());
    assert!(done.stderr.is_complete());
    assert!(done.stdout.tail.is_empty());
    assert!(captured.projection(900).is_none());
    assert!(
        captured
            .render_fallback()
            .unwrap()
            .starts_with("[stdout truncated at 262144 bytes]")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn signaled_result_keeps_numeric_signal_in_fallback() {
    let mut child = Command::new("/bin/sh");
    child.args(["-c", "kill -TERM $$"]);
    let captured = capture_command(
        &mut child,
        5,
        CommandIdentity::identify("cargo test"),
        false,
    )
    .await
    .unwrap();
    assert!(captured.projection(900).is_none());
    assert!(
        captured
            .render(Some(900))
            .unwrap()
            .starts_with("exit_code: signal (signal: 15)\n")
    );
}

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
        Arc::new(Bwrap::for_test(Path::new("/nonexistent/bwrap"))) as Arc<dyn SandboxBackend>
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

mod bash_env {
    use std::collections::BTreeMap;

    use super::*;
    use crate::events::redactor::REDACTION_MARKER;
    use crate::pipeline::{BashEnv, SecretString};

    const CANARY: &str = "orno-bash-env-canary-7f3a9c2e";

    fn env_of(set: &[(&str, SecretString)], pass: &[&str]) -> BashEnv {
        BashEnv {
            set: set
                .iter()
                .map(|(name, value)| ((*name).to_string(), value.clone()))
                .collect(),
            pass: pass.iter().map(ToString::to_string).collect(),
        }
    }

    async fn run_with_env(env: &BashEnv, command: &str) -> Result<String, ToolError> {
        BashHandler::default()
            .invoke(
                ToolInvocation {
                    bash_env: env,
                    ..ToolInvocation::for_test("call-1")
                },
                json!({ "command": command }),
            )
            .await
    }

    /// Cargo exports the package name to the test process; nothing else sets it.
    fn host_pkg_name() -> String {
        let value = std::env::var("CARGO_PKG_NAME")
            .expect("cargo sets CARGO_PKG_NAME for the test process");
        assert_eq!(value, env!("CARGO_PKG_NAME"));
        value
    }

    #[tokio::test]
    async fn set_value_from_a_secret_is_redacted_in_bash_output() {
        let env = env_of(&[("TOKEN", SecretString::Literal(CANARY.into()))], &[]);
        let redactor = Redactor::new(&BTreeMap::from([("TOKEN".to_string(), CANARY.to_string())]));

        let out = BashHandler::default()
            .invoke(
                ToolInvocation {
                    bash_env: &env,
                    redactor: Some(&redactor),
                    ..ToolInvocation::for_test("call-1")
                },
                json!({ "command": "echo \"len=${#TOKEN}\"; echo $TOKEN" }),
            )
            .await
            .expect("echo must succeed");

        assert!(
            out.contains(&format!("len={}", CANARY.len())),
            "TOKEN did not reach the shell: {out}"
        );
        assert!(out.contains(REDACTION_MARKER), "{out}");
        assert!(!out.contains(CANARY), "secret leaked: {out}");
    }

    #[tokio::test]
    async fn set_extends_the_safe_allowlist() {
        let env = env_of(&[("ORNO_TEST_FOO", "from-set".into())], &[]);
        let host_path = std::env::var("PATH").expect("PATH is set");

        let out = run_with_env(&env, "echo \"foo=$ORNO_TEST_FOO\"; echo \"path=$PATH\"")
            .await
            .unwrap();

        assert!(out.contains("foo=from-set\n"), "{out}");
        assert!(out.contains(&format!("path={host_path}\n")), "{out}");
    }

    #[rstest::rstest]
    #[case::over_the_allowlist(&[], "HOME")]
    #[case::over_pass(&["CARGO_PKG_NAME"], "CARGO_PKG_NAME")]
    #[tokio::test]
    async fn set_wins(#[case] pass: &[&str], #[case] name: &str) {
        let env = env_of(&[(name, "/orno-set-wins".into())], pass);

        let out = run_with_env(&env, &format!("echo \"v=${name}\""))
            .await
            .unwrap();

        assert!(out.contains("v=/orno-set-wins\n"), "{out}");
    }

    #[tokio::test]
    async fn pass_copies_a_host_variable() {
        let expected = host_pkg_name();
        let env = env_of(&[], &["CARGO_PKG_NAME"]);

        let out = run_with_env(&env, "echo \"pkg=[$CARGO_PKG_NAME]\"")
            .await
            .unwrap();

        assert!(out.contains(&format!("pkg=[{expected}]")), "{out}");
    }

    #[tokio::test]
    async fn host_variable_not_passed_stays_invisible() {
        let host_value = host_pkg_name();
        let env = env_of(&[("ORNO_TEST_FOO", "x".into())], &["ORNO_TEST_OTHER"]);

        let out = run_with_env(&env, "echo \"pkg=[$CARGO_PKG_NAME]\"")
            .await
            .unwrap();

        assert!(out.contains("pkg=[]"), "{out}");
        assert!(!out.contains(&host_value), "{out}");
    }

    #[tokio::test]
    async fn passing_a_name_the_host_lacks_leaves_it_unset() {
        let env = env_of(&[], &["ORNO_TEST_SURELY_UNSET_ON_HOST"]);

        let out = run_with_env(&env, "echo \"v=${ORNO_TEST_SURELY_UNSET_ON_HOST-unset}\"")
            .await
            .unwrap();

        assert!(out.contains("v=unset"), "{out}");
    }

    #[tokio::test]
    async fn unresolved_secret_in_set_is_an_error_and_the_command_does_not_run() {
        let dir = TempDir::new().expect("tempdir");
        let marker = dir.path().join("ran");
        let env = env_of(&[("TOKEN", SecretString::secret("API_TOKEN"))], &[]);

        let err = run_with_env(&env, &format!("touch {}", marker.display()))
            .await
            .expect_err("an unresolved secret handle must not run silently");

        let ToolError::Invocation { name, source } = &err else {
            panic!("expected ToolError::Invocation, got {err:?}");
        };
        assert_eq!(name, "Bash");
        // The variable is `TOKEN`; `API_TOKEN` is only the secret it refers to.
        let message = format!("{err}: {source}");
        assert!(
            message.replace("API_TOKEN", "").contains("TOKEN"),
            "{message}"
        );
        assert!(!marker.exists(), "the command ran without TOKEN");
    }

    #[rstest::rstest]
    #[case::literal(SecretString::Literal("v".into()))]
    #[case::unresolved(SecretString::secret("API_TOKEN"))]
    #[tokio::test]
    async fn read_only_root_refusal_comes_before_env_setup(#[case] value: SecretString) {
        let dir = TempDir::new().expect("tempdir");
        let vendor = dir.path().join("vendor");
        std::fs::create_dir(&vendor).expect("mkdir");
        let roots = vec![Root::rw(dir.path()), Root::ro(&vendor)];
        let env = env_of(&[("TOKEN", value)], &["CARGO_PKG_NAME"]);

        let err = BashHandler::default()
            .invoke(
                ToolInvocation {
                    bash_env: &env,
                    ..ToolInvocation::for_test_with_roots("call-1", &roots)
                },
                json!({ "command": "true" }),
            )
            .await
            .expect_err("an unsandboxed shell next to an ro root must be denied");

        assert!(
            matches!(
                err,
                ToolError::Denied {
                    code: ToolDenialCode::ReadOnlyRoot,
                    ..
                }
            ),
            "got {err:?}"
        );
    }

    // The refusal sits in bind derivation, before bwrap runs, so no sandbox is ever entered.
    #[cfg(all(target_os = "linux", feature = "sandbox"))]
    #[rstest::rstest]
    #[case::literal(SecretString::Literal("v".into()))]
    #[case::unresolved(SecretString::secret("API_TOKEN"))]
    #[tokio::test]
    async fn dotdot_root_refusal_comes_before_env_setup(#[case] value: SecretString) {
        let dir = TempDir::new().expect("tempdir");
        for sub in ["a", "b"] {
            std::fs::create_dir(dir.path().join(sub)).expect("mkdir");
        }
        let roots = vec![Root::rw(dir.path()), Root::rw(dir.path().join("a/../b"))];
        let sandbox = SandboxSpec {
            ro: Vec::new(),
            rw: Vec::new(),
            network: false,
        };
        let bwrap = Bwrap::locate().expect("bubblewrap is required to run the sandbox tests");
        let env = env_of(&[("TOKEN", value)], &["CARGO_PKG_NAME"]);
        let marker = dir.path().join("b/ran");

        let err = BashHandler::with_sandbox(Some(Arc::new(bwrap)))
            .invoke(
                ToolInvocation {
                    sandbox: Some(&sandbox),
                    bash_env: &env,
                    ..ToolInvocation::for_test_with_roots("call-1", &roots)
                },
                json!({ "command": format!("touch {}", marker.display()) }),
            )
            .await
            .expect_err("a root with `..` must be refused");

        match err {
            ToolError::Denied {
                code: ToolDenialCode::SandboxUnavailable,
                reason,
            } => assert!(reason.contains("`..`"), "{reason}"),
            other => panic!("expected the `..` refusal, got {other:?}"),
        }
        assert!(!marker.exists(), "the command ran");
    }

    #[cfg(all(target_os = "linux", feature = "sandbox"))]
    #[tokio::test]
    async fn set_and_pass_apply_inside_the_sandbox() {
        let root = TempDir::new().expect("create root");
        let roots = vec![Root::rw(root.path())];
        let sandbox = SandboxSpec {
            ro: Vec::new(),
            rw: Vec::new(),
            network: false,
        };
        let bwrap = Bwrap::locate().expect("bubblewrap is required to run the sandbox tests");
        let expected = host_pkg_name();
        let env = env_of(&[("ORNO_TEST_FOO", "from-set".into())], &["CARGO_PKG_NAME"]);

        let out = BashHandler::with_sandbox(Some(Arc::new(bwrap)))
            .invoke(
                ToolInvocation {
                    sandbox: Some(&sandbox),
                    bash_env: &env,
                    ..ToolInvocation::for_test_with_roots("call-1", &roots)
                },
                json!({ "command": "echo \"foo=$ORNO_TEST_FOO pkg=$CARGO_PKG_NAME\"" }),
            )
            .await
            .expect("sandboxed echo must succeed");

        assert!(
            out.contains(&format!("foo=from-set pkg={expected}")),
            "{out}"
        );
    }
}
