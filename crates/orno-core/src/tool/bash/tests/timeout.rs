//! Timeouts and what they leave running.

use super::*;
use crate::error::RecoverableKind;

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
