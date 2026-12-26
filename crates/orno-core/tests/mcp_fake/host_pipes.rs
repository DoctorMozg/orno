//! Servers started by the host and handed over as pipes.

use super::*;

/// The fake server spawned by the test itself, as an embedder would; `env`
/// adds the fake's knobs. Killed on drop so a failed assertion leaks nothing.
fn host_spawned_server(env: &[(&str, &str)]) -> tokio::process::Child {
    tokio::process::Command::new("python3")
        .args(["-c", FAKE_MCP_SCRIPT])
        .envs(env.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("python3 spawns")
}

fn client_over_host_pipes(server: &str, child: &mut tokio::process::Child) -> RmcpClient {
    let stdout = child.stdout.take().expect("stdout is piped");
    let stdin = child.stdin.take().expect("stdin is piped");
    RmcpClient::from_pipes(server.to_string(), stdout, stdin)
}

fn assert_spent_pipes(err: &McpError, server: &str) {
    match err {
        McpError::SpawnFailed {
            server: named,
            source,
        } => {
            assert_eq!(named, server, "{err:?}");
            assert!(
                source.to_string().to_lowercase().contains("pipe"),
                "the refusal should say the host pipes were used: {source}"
            );
        },
        other => panic!("a second initialize on spent host pipes must be SpawnFailed: {other:?}"),
    }
}

#[tokio::test]
async fn rmcp_client_from_pipes_serves_a_host_spawned_server_without_signaling_it() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let mut child = host_spawned_server(&[]);
    let client = client_over_host_pipes("host", &mut child);

    let tools = client
        .initialize()
        .await
        .expect("initialize over host pipes");
    assert_eq!(
        tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["echo"]
    );
    let result = client
        .call_tool("echo", serde_json::json!({"message": "via host pipes"}))
        .await
        .expect("echo over host pipes");
    assert!(result.ok, "{result:?}");
    assert_eq!(result.content, "via host pipes");
    client.shutdown().await.expect("shutdown");

    // The fake leaves its stdin loop on EOF and exits 0; a signal would mean orno killed it.
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("the server exits once orno closes its end of stdin")
        .expect("wait on the host's child");
    assert_eq!(status.code(), Some(0), "{status:?}");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        assert_eq!(status.signal(), None, "orno signaled a host-owned server");
    }
}

#[tokio::test]
async fn rmcp_client_from_pipes_are_spent_after_a_failed_handshake() {
    // An immediate EOF fails the handshake without any server process.
    let client = RmcpClient::from_pipes("spent".to_string(), tokio::io::empty(), tokio::io::sink())
        .with_startup_timeout(Some(Duration::from_secs(2)))
        .expect("a non-zero startup timeout is accepted");

    let first = tokio::time::timeout(Duration::from_secs(10), client.initialize())
        .await
        .expect("a closed pipe fails the handshake promptly");
    assert!(first.is_err(), "EOF cannot complete a handshake: {first:?}");

    let second = client
        .initialize()
        .await
        .expect_err("the host pipes were already used");
    assert_spent_pipes(&second, "spent");
}

#[tokio::test]
async fn rmcp_client_from_pipes_handshake_is_bounded_by_the_startup_timeout() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let mut child = host_spawned_server(&[("FAKE_MCP_NEVER_ANSWER", "1")]);
    let client = client_over_host_pipes("host-silent", &mut child)
        .with_startup_timeout(Some(Duration::from_secs(1)))
        .expect("a non-zero startup timeout is accepted");

    let started = Instant::now();
    let err = client
        .initialize()
        .await
        .expect_err("a server that never answers cannot start");

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        startup_limit(&err).map(|(secs, _)| secs),
        Some(1),
        "{err:?}"
    );
    let again = client
        .initialize()
        .await
        .expect_err("timed-out pipes are spent");
    assert_spent_pipes(&again, "host-silent");
}
