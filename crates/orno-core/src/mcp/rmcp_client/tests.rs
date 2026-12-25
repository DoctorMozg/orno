use super::config::missing_mcp_auth_message;
use super::process::StderrReader;

#[tokio::test]
async fn shutdown_joins_or_aborts_stderr_reader() {
    for hung in [false, true] {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (finished, mut dropped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _finish_on_drop = finished;
            entered.send(()).unwrap();
            if hung {
                std::future::pending::<()>().await;
            }
        });
        started.await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), StderrReader(task).join())
            .await
            .expect("reader teardown is bounded");
        assert!(matches!(
            dropped.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
    }
}

// Runs in the default build, where the refusal itself is compiled out.
#[rstest::rstest]
#[case::client_secret("oauth_client_secret")]
#[case::private_key_jwt("oauth_private_key_jwt")]
fn missing_mcp_auth_message_names_server_kind_and_feature(#[case] auth_kind: &str) {
    let message = missing_mcp_auth_message("search-api", auth_kind);

    assert!(message.contains("search-api"), "{message}");
    assert!(message.contains(auth_kind), "{message}");
    assert!(message.contains("mcp-auth"), "{message}");
    assert!(
        !message.to_lowercase().contains("rmcp"),
        "the refusal must not leak the transport crate: {message}"
    );
}
