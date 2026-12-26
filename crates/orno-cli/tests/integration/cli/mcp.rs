//! MCP servers started for a run.

use super::*;

#[test]
fn mcp_init_crash_emits_run_started_and_run_finished() {
    // When MCP init fails the CLI owns the lifecycle pair, so a stream
    // consumer still sees a well-bracketed run even when nothing executed.
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("broken") },
        "mcp_servers": { "broken": {
            "transport": "stdio", "command": ["/nonexistent-mcp-server-xyz-12345"],
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno_with_dummy_transport()
        .args(["run", &path])
        .assert()
        .failure();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(stdout.contains(r#""type":"run_started""#), "{stdout}");
    assert!(
        stdout.contains(r#""type":"mcp_server_crashed""#),
        "{stdout}"
    );
    assert!(
        stdout.contains(r#""type":"run_finished""#) && stdout.contains(r#""ok":false"#),
        "{stdout}"
    );
    assert!(
        stdout.contains(r#""error":{"kind":"mcp_server_failed","server":"broken""#),
        "run_finished must name the server that failed: {stdout}"
    );
}

#[test]
fn credentials_in_an_mcp_url_are_refused_without_echoing_them() {
    let spec = json!({
        "budget": budget(),
        "mcp_servers": { "remote": {
            "transport": "http",
            "url": "https://user:s3cr3tv@mcp.invalid/",
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno().args(["run", &path]).assert().failure();
    let output = assert.get_output();
    let stdout = String::from_utf8(output.stdout.clone()).expect("utf8");
    let stderr = String::from_utf8(output.stderr.clone()).expect("utf8");
    assert!(
        stderr.contains("pipeline plan validation failed"),
        "stderr: {stderr}"
    );
    assert!(!stdout.contains("s3cr3tv"), "stdout: {stdout}");
    assert!(!stderr.contains("s3cr3tv"), "stderr: {stderr}");
}

/// Minimal stdio MCP server that records the `TOKEN` env var it was
/// spawned with, then answers the handshake.
#[cfg(unix)]
const ENV_RECORDING_MCP: &str = r#"
import sys, json, os
with open(sys.argv[1], "w") as f:
    f.write(os.environ.get("TOKEN", "<unset>"))
for raw in sys.stdin:
    msg = json.loads(raw)
    m, mid = msg.get("method", ""), msg.get("id")
    if m == "initialize":
        res = {"protocolVersion": "2024-11-05", "capabilities": {}, "serverInfo": {"name": "f", "version": "0"}}
    elif m == "tools/list":
        res = {"tools": []}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}), flush=True)
"#;

#[cfg(unix)]
#[test]
fn mcp_stdio_env_secret_reaches_the_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("server.py");
    let out = dir.path().join("token.txt");
    std::fs::write(&script, ENV_RECORDING_MCP).expect("write script");
    let spec = json!({
        "budget": budget(),
        "agents": { "user": mcp_user("fake") },
        "mcp_servers": { "fake": {
            "transport": "stdio",
            "command": ["python3", script, out],
            "env": { "TOKEN": { "$secret": "MCP_TOKEN" } },
        } },
    });
    let (_script_dir, path) = write_script(&["MCP_TOKEN"], &spec, "return 1;");

    let assert = orno()
        .env("MCP_TOKEN", "real-mcp-token-value")
        .args(["run", &path])
        .assert()
        .success();
    let stdout = String::from_utf8(assert.get_output().stdout.clone()).expect("utf8");
    assert!(!stdout.contains("real-mcp-token-value"), "stdout: {stdout}");
    assert_eq!(
        std::fs::read_to_string(&out).expect("server recorded its env"),
        "real-mcp-token-value",
        "the server must receive the resolved secret, not the handle",
    );
}

#[test]
fn an_unreferenced_mcp_server_is_never_started() {
    let spec = json!({
        "budget": budget(),
        "mcp_servers": { "idle": {
            "transport": "stdio", "command": ["/nonexistent-mcp-server-xyz-12345"],
        } },
    });
    let (_dir, path) = write_script(&[], &spec, "return 1;");

    let assert = orno().args(["run", &path]).assert().success();

    let events = stdout_events(&assert);
    assert!(
        events.iter().all(|e| e["event"]["server"] != "idle"),
        "{events:?}"
    );
    let finished = events.last().expect("events");
    assert_eq!(finished["event"]["type"], "run_finished");
    assert_eq!(finished["event"]["ok"], true);
}

/// Stdio MCP server that never answers the handshake.
#[cfg(unix)]
const SILENT_MCP: &str = "import time\ntime.sleep(60)\n";

/// Runs a pipeline whose one MCP server never handshakes and returns the
/// `run_finished` error and how long the run took.
#[cfg(unix)]
fn run_with_a_silent_server(
    timeout_secs: u64,
    startup_timeout_secs: Option<u64>,
) -> (Value, std::time::Duration) {
    let dir = tempfile::tempdir().expect("tempdir");
    let script = dir.path().join("silent.py");
    std::fs::write(&script, SILENT_MCP).expect("write script");
    let mut server = json!({ "transport": "stdio", "command": ["python3", script] });
    if let Some(secs) = startup_timeout_secs {
        server["startup_timeout_secs"] = json!(secs);
    }
    let spec = json!({
        "budget": { "max_agent_calls": 1, "timeout_secs": timeout_secs },
        "agents": { "user": mcp_user("silent") },
        "mcp_servers": { "silent": server },
    });
    let (_script_dir, path) = write_script(&[], &spec, "return 1;");

    let started = std::time::Instant::now();
    let assert = orno().args(["run", &path]).assert().failure();
    let elapsed = started.elapsed();
    let finished = stdout_events(&assert)
        .into_iter()
        .find(|e| e["event"]["type"] == "run_finished")
        .expect("run_finished");
    (finished["event"]["error"].clone(), elapsed)
}

#[cfg(unix)]
#[test]
fn a_server_that_misses_its_startup_timeout_fails_the_run() {
    let (error, elapsed) = run_with_a_silent_server(60, Some(1));

    assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(error["kind"], "mcp_server_failed");
    assert_eq!(error["server"], "silent");
    assert_eq!(
        error["reason"],
        "MCP server `silent` did not start within 1s (`startup_timeout_secs`)"
    );
}

#[cfg(unix)]
#[test]
fn the_run_deadline_clamps_a_longer_startup_timeout() {
    let (error, elapsed) = run_with_a_silent_server(1, None);

    assert!(elapsed < std::time::Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(error["kind"], "mcp_server_failed");
    assert_eq!(
        error["reason"],
        "MCP server `silent` did not start within 1s (`budget.timeout_secs`)"
    );
}
