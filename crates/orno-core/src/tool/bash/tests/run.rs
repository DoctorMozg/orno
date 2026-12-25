//! Running a command: output, exit codes and arguments.

use super::*;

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
            json!({ "command": "echo oops 1>&2" }),
        )
        .await
        .expect("stderr redirect should succeed");

    assert_eq!(out, "exit_code: 0\nstdout:\n\nstderr:\noops\n");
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
