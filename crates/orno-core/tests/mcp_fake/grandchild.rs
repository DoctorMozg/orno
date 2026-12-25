//! A server's helper processes, which must die with it on every client exit path.

use super::{fake_server_config, tool_available};
use orno_core::error::McpError;
use orno_core::mcp::{McpClient, RmcpClient};
use orno_core::pipeline::schema::McpStdioConfig;
use std::path::Path;
use std::time::Duration;

/// SIGKILLs the helper on drop so a failed assertion leaks no `sleep 300`.
struct ReapOnDrop(u32);

impl Drop for ReapOnDrop {
    fn drop(&mut self) {
        // A non-zero exit just means the helper is already gone (the passing case).
        if let Err(e) = std::process::Command::new("kill")
            .args(["-9", &self.0.to_string()])
            .output()
        {
            eprintln!("cannot run kill for grandchild {}: {e}", self.0);
        }
    }
}

fn grandchild_config(pid_file: &Path, exit_before_handshake: bool) -> McpStdioConfig {
    let mut cfg = fake_server_config();
    cfg.env.insert(
        "FAKE_MCP_GRANDCHILD_PID_FILE".to_string(),
        pid_file.display().to_string().into(),
    );
    if exit_before_handshake {
        cfg.env
            .insert("FAKE_MCP_EXIT_BEFORE_HANDSHAKE".to_string(), "1".into());
    }
    cfg
}

async fn read_pid(path: &Path) -> ReapOnDrop {
    ReapOnDrop(read_raw_pid(path).await)
}

async fn read_raw_pid(path: &Path) -> u32 {
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(path)
            && let Ok(pid) = text.trim().parse()
        {
            return pid;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("pid file {} never appeared", path.display());
}

/// True once `pid` has no `ps` row or is a zombie (reaping is up to init).
async fn pid_gone(pid: u32) -> bool {
    for _ in 0..100 {
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", &pid.to_string()])
            .output()
            .expect("ps available");
        let stat = String::from_utf8_lossy(&out.stdout);
        if !out.status.success() || stat.trim().is_empty() || stat.trim().starts_with('Z') {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn stdio_shutdown_kills_grandchild() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("grandchild.pid");

    let client = RmcpClient::new_stdio(
        "fake".to_string(),
        &grandchild_config(&pid_file, false),
        None,
    )
    .expect("client builds");
    client.initialize().await.expect("initialize");
    let helper = read_pid(&pid_file).await;

    client.shutdown().await.expect("shutdown");

    assert!(
        pid_gone(helper.0).await,
        "grandchild {} still alive after clean shutdown",
        helper.0
    );
}

#[tokio::test]
async fn dropped_client_kills_grandchild() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("grandchild.pid");

    let client = RmcpClient::new_stdio(
        "fake".to_string(),
        &grandchild_config(&pid_file, false),
        None,
    )
    .expect("client builds");
    client.initialize().await.expect("initialize");
    let helper = read_pid(&pid_file).await;

    drop(client);

    // pid_gone yields to the runtime, so any drop-spawned cleanup task runs.
    assert!(
        pid_gone(helper.0).await,
        "grandchild {} still alive after client drop",
        helper.0
    );
}

/// `ps` state of `pid`, empty once it has no row.
fn ps_stat(pid: u32) -> String {
    let out = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .expect("ps available");
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[tokio::test]
async fn crashed_server_pid_stays_reserved_until_shutdown() {
    // Reaping the leader before the group kill would free its pid for
    // reuse, and the kill could then hit an unrelated process group.
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("grandchild.pid");
    let server_pid_file = dir.path().join("server.pid");
    let mut cfg = grandchild_config(&pid_file, false);
    cfg.env.insert(
        "FAKE_MCP_SERVER_PID_FILE".to_string(),
        server_pid_file.display().to_string().into(),
    );
    cfg.env
        .insert("FAKE_MCP_EXIT_ON_CALL".to_string(), "1".to_string().into());

    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    client.initialize().await.expect("initialize");
    let helper = read_pid(&pid_file).await;
    // Not `ReapOnDrop`: once reaped, this pid may belong to someone else.
    let server = read_raw_pid(&server_pid_file).await;
    client
        .call_tool("echo", serde_json::json!({"message": "x"}))
        .await
        .expect_err("server exits instead of answering");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let stat = ps_stat(server);
    assert!(
        stat.starts_with('Z'),
        "crashed server {server} was reaped before shutdown (ps stat {stat:?})"
    );

    client.shutdown().await.expect("shutdown");
    assert!(
        ps_stat(server).is_empty(),
        "server {server} not reaped by shutdown"
    );
    assert!(
        pid_gone(helper.0).await,
        "grandchild {} still alive after shutdown of a crashed server",
        helper.0
    );
}

#[tokio::test]
async fn startup_timeout_fails_a_silent_server_and_kills_its_group() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("grandchild.pid");
    let mut cfg = grandchild_config(&pid_file, false);
    cfg.env
        .insert("FAKE_MCP_NEVER_ANSWER".to_string(), "1".into());
    cfg.startup_timeout_secs = Some(1);
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");

    let started = std::time::Instant::now();
    let err = client
        .initialize()
        .await
        .expect_err("a server that never answers cannot start");
    let helper = read_pid(&pid_file).await;

    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        super::startup_limit(&err),
        Some((1, "startup_timeout_secs")),
        "{err:?}"
    );
    assert!(
        std::error::Error::source(&err).is_some_and(|s| s.to_string()
            == "MCP server `fake` did not start within 1s (`startup_timeout_secs`)"),
        "{err:?}"
    );
    assert!(
        pid_gone(helper.0).await,
        "grandchild {} still alive after a startup timeout",
        helper.0
    );
}

#[tokio::test]
async fn handshake_failure_kills_grandchild() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let pid_file = dir.path().join("grandchild.pid");

    let client = RmcpClient::new_stdio(
        "fake".to_string(),
        &grandchild_config(&pid_file, true),
        None,
    )
    .expect("client builds");
    let err = client
        .initialize()
        .await
        .expect_err("server exits before answering initialize");
    let helper = read_pid(&pid_file).await;

    assert!(
        matches!(err, McpError::HandshakeFailed { .. }),
        "expected HandshakeFailed, got: {err:?}"
    );
    assert!(
        pid_gone(helper.0).await,
        "grandchild {} still alive after failed handshake",
        helper.0
    );
}
