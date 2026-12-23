//! Integration tests for `RmcpClient` using a minimal in-process fake MCP
//! server written as an inline Python3 script. The script speaks the MCP
//! stdio protocol (newline-delimited JSON-RPC 2.0) and exposes one fake
//! tool called `echo`.
//!
//! Tests requiring a live server (real npm packages, etc.) live in
//! `mcp_real.rs` and are gated behind `#[ignore]`.
#![cfg(feature = "mcp")]
#![allow(clippy::print_stderr)] // skip-tracing in integration tests

use orno_core::error::McpError;
use orno_core::mcp::{InvalidMcpTimeout, McpClient, RmcpClient};
use orno_core::pipeline::schema::{McpDefaults, McpHttpConfig, McpStdioConfig};
use rstest::rstest;
use std::process::Stdio;
use std::time::{Duration, Instant};

/// A minimal Python3 MCP server. Handles `initialize`, the
/// `notifications/initialized` notification, `tools/list`, and `tools/call`.
const FAKE_MCP_SCRIPT: &str = r#"
import sys, json, os, time, subprocess

EXTRA = os.environ.get("FAKE_EXTRA_TOOLS") == "1"

# A server helper (think `npx` -> `node`) that stays in our process group
# but holds none of the stdio pipes, so it outlives the server's own exit.
PID_FILE = os.environ.get("FAKE_MCP_GRANDCHILD_PID_FILE")
if PID_FILE:
    helper = subprocess.Popen(["sleep", "300"], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    with open(PID_FILE + ".tmp", "w") as f:
        f.write(str(helper.pid))
    os.rename(PID_FILE + ".tmp", PID_FILE)

SERVER_PID_FILE = os.environ.get("FAKE_MCP_SERVER_PID_FILE")
if SERVER_PID_FILE:
    with open(SERVER_PID_FILE + ".tmp", "w") as f:
        f.write(str(os.getpid()))
    os.rename(SERVER_PID_FILE + ".tmp", SERVER_PID_FILE)

if os.environ.get("FAKE_MCP_EXIT_BEFORE_HANDSHAKE") == "1":
    sys.exit(1)

if os.environ.get("FAKE_MCP_NEVER_ANSWER") == "1":
    time.sleep(300)

DELAY = float(os.environ.get("FAKE_MCP_RESPONSE_DELAY", "0"))
CALL_LOG = os.environ.get("FAKE_MCP_CALL_LOG")

def send(msg):
    line = json.dumps(msg)
    sys.stdout.write(line + "\n")
    sys.stdout.flush()

for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    mid = msg.get("id")

    if method == "tools/call" and CALL_LOG:
        with open(CALL_LOG, "a") as f:
            f.write(msg["params"]["name"] + "\n")
            f.flush()

    if method == "initialize":
        time.sleep(DELAY)
        send({"jsonrpc":"2.0","id":mid,"result":{
            "protocolVersion":"2024-11-05",
            "capabilities":{},
            "serverInfo":{"name":"fake","version":"0.1"}
        }})
    elif method == "notifications/initialized":
        pass  # notification, no response
    elif method == "tools/list":
        tools = [{
            "name":"echo",
            "description":"Echo the message back",
            "inputSchema":{"type":"object","properties":{"message":{"type":"string"}},"required":["message"]}
        }]
        if EXTRA:
            for name in ("image", "slow"):
                tools.append({"name":name,"description":name,"inputSchema":{"type":"object"}})
        time.sleep(DELAY)
        send({"jsonrpc":"2.0","id":mid,"result":{"tools":tools}})
    elif method == "tools/call" and os.environ.get("FAKE_MCP_EXIT_ON_CALL") == "1":
        sys.exit(0)
    elif method == "tools/call" and msg["params"]["name"] == "image":
        send({"jsonrpc":"2.0","id":mid,"result":{
            "content":[{"type":"image","data":"aGk=","mimeType":"image/png"}],
            "isError":False
        }})
    elif method == "tools/call" and msg["params"]["name"] == "slow":
        time.sleep(3)
        send({"jsonrpc":"2.0","id":mid,"result":{"content":[],"isError":False}})
    elif method == "tools/call":
        args = msg.get("params",{}).get("arguments",{})
        text = args.get("message","(no message)")
        send({"jsonrpc":"2.0","id":mid,"result":{
            "content":[{"type":"text","text":text}],
            "isError":False
        }})
    elif method == "notifications/cancelled" or method == "notifications/progress":
        pass
"#;

/// True when ``bin --version`` succeeds. Under CI a missing tool is a hard
/// failure, so these tests cannot pass there by silently skipping.
fn tool_available(bin: &str) -> bool {
    let found = std::process::Command::new(bin)
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success());
    assert!(
        found || std::env::var_os("CI").is_none(),
        "{bin} is required when CI is set"
    );
    found
}

fn fake_server_config() -> McpStdioConfig {
    McpStdioConfig::new(vec![
        "python3".to_string(),
        "-c".to_string(),
        FAKE_MCP_SCRIPT.to_string(),
    ])
}

#[tokio::test]
async fn metadata_only_pool_silences_startup_and_requires_host_filter_for_spawned_traces() {
    use std::sync::Mutex;

    use tracing_subscriber::EnvFilter;

    if !tool_available("python3") {
        return;
    }

    let trace = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Mutex::new(trace.reopen().unwrap()))
        .with_env_filter("trace")
        .with_filter_reloading();
    let filter = subscriber.reload_handle();
    tracing::subscriber::set_global_default(subscriber.finish()).unwrap();

    call_metadata_only_pool("unfiltered-reply-canary").await;
    let raw = std::fs::read_to_string(trace.path()).unwrap();
    assert!(
        raw.lines()
            .any(|line| line.contains("PeerMessage") && line.contains("unfiltered-reply-canary")),
        "rmcp's spawned service uses the host subscriber"
    );
    assert!(
        !raw.lines()
            .any(|line| line.contains("Service initialized as client")
                && line.contains("metadata-handshake-canary")),
        "rmcp's inline handshake must be quiet"
    );

    filter.reload(EnvFilter::new("trace,rmcp=off")).unwrap();
    call_metadata_only_pool("filtered-reply-canary").await;
    let filtered = std::fs::read_to_string(trace.path()).unwrap();
    assert!(!filtered[raw.len()..].contains("filtered-reply-canary"));
}

async fn call_metadata_only_pool(marker: &str) {
    use std::sync::Arc;

    use orno_core::events::{InMemorySink, Redactor};
    use orno_core::mcp::{McpSessionConfig, McpSessionPool};
    use orno_core::pipeline::{BashEnv, PipelineSpec};
    use orno_core::tool::ToolInvocation;
    use serde_json::json;

    let mut spec = PipelineSpec::from_plan_value(json!({
        "budget":{"max_agent_calls":1,"timeout_secs":20},
        "agents":{"a":{
            "provider":"openai","model":"fixture","allowed_tools":["mcp.fake.*"],
            "policy":{"max_iterations":1,"max_total_tokens":1000,"max_tool_calls":1,
                      "max_subagent_depth":0,"allow_mutations":false,"allow_network":false}
        }},
        "mcp_servers":{"fake":{"transport":"stdio","effect":"read_only","command":[
            "python3","-c",FAKE_MCP_SCRIPT.replace(r#""name":"fake""#, r#""name":"metadata-handshake-canary""#)
        ]}}
    }), &[]).unwrap();
    let mut pool = McpSessionPool::start(
        &mut spec,
        McpSessionConfig {
            run_id: "run_fixture".into(),
            started_at: tokio::time::Instant::now(),
            sink: Arc::new(InMemorySink::new()),
            redactor: Arc::new(Redactor::default()),
            body_excerpt_max_bytes: 128,
            metadata_only: true,
        },
        std::future::pending(),
    )
    .await
    .unwrap();
    let handlers = pool.take_tool_handlers();
    assert_eq!(
        handlers[0]
            .invoke(
                ToolInvocation::new("run_fixture", "a#1", "trace-fixture", &BashEnv::default()),
                json!({"message": marker})
            )
            .await
            .unwrap(),
        marker
    );
    pool.shutdown().await;
}

#[tokio::test]
async fn rmcp_client_initialize_returns_tools() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    let tools = client
        .initialize()
        .await
        .expect("initialize should succeed");

    assert_eq!(tools.len(), 1, "fake server advertises exactly one tool");
    assert_eq!(tools[0].name, "echo");
    assert!(!tools[0].description.is_empty());

    client.shutdown().await.expect("shutdown should succeed");
}

#[tokio::test]
async fn rmcp_client_call_tool_returns_content() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    client
        .initialize()
        .await
        .expect("initialize should succeed");

    let args = serde_json::json!({"message": "hello from test"});
    let result = client
        .call_tool("echo", args)
        .await
        .expect("call_tool should succeed");

    assert!(result.ok, "echo tool should succeed: {result:?}");
    assert_eq!(result.content, "hello from test");

    client.shutdown().await.expect("shutdown should succeed");
}

fn extra_tools_config(call_timeout_secs: Option<u64>) -> McpStdioConfig {
    let mut cfg = fake_server_config();
    cfg.env
        .insert("FAKE_EXTRA_TOOLS".to_string(), "1".to_string().into());
    cfg.call_timeout_secs = call_timeout_secs;
    cfg
}

/// The limit a startup timeout reports, or `None` for any other failure.
fn startup_limit(err: &McpError) -> Option<(u64, &'static str)> {
    std::error::Error::source(err)?
        .downcast_ref::<orno_core::McpStartupTimeout>()
        .map(|timeout| (timeout.limit_secs, timeout.limit))
}

#[tokio::test]
async fn startup_timeout_bounds_handshake_and_tool_listing_together() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    // Each step answers within the limit; only their sum overruns it.
    let slow_steps = |limit_secs| {
        let mut cfg = fake_server_config();
        cfg.env
            .insert("FAKE_MCP_RESPONSE_DELAY".to_string(), "0.7".into());
        cfg.startup_timeout_secs = Some(limit_secs);
        cfg
    };

    let tight = RmcpClient::new_stdio("fake".to_string(), &slow_steps(1), None).expect("builds");
    let err = tight
        .initialize()
        .await
        .expect_err("1.4s of steps overrun 1s");
    assert_eq!(
        startup_limit(&err),
        Some((1, "startup_timeout_secs")),
        "{err:?}"
    );

    let roomy = RmcpClient::new_stdio("fake".to_string(), &slow_steps(5), None).expect("builds");
    roomy.initialize().await.expect("1.4s of steps fit in 5s");
    roomy.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_non_object_args_return_error() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");
    client.initialize().await.expect("initialize");

    for bad in [serde_json::json!("hi"), serde_json::json!([1, 2])] {
        let err = client
            .call_tool("echo", bad.clone())
            .await
            .expect_err("non-object args must be rejected");
        let source = std::error::Error::source(&err).expect("source").to_string();
        assert!(
            source.contains("must be a JSON object"),
            "args {bad}: unexpected source: {source}"
        );
    }

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_image_only_result_yields_placeholder() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(None), None)
        .expect("client builds");
    client.initialize().await.expect("initialize");

    let result = client
        .call_tool("image", serde_json::json!({}))
        .await
        .expect("call_tool");

    assert!(result.ok);
    assert_eq!(result.content, "[image content omitted]");

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_repeated_initialize_returns_cached_tools() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");
    let first = client.initialize().await.expect("first initialize");
    let second = client.initialize().await.expect("second initialize");

    assert_eq!(first.len(), 1);
    assert_eq!(
        second.iter().map(|t| &t.name).collect::<Vec<_>>(),
        first.iter().map(|t| &t.name).collect::<Vec<_>>(),
    );

    client.shutdown().await.expect("shutdown");
}

/// `(server, tool, after_secs)` of a call timeout, or `None` for any other error.
fn call_timed_out(err: &McpError) -> Option<(&str, &str, u64)> {
    match err {
        McpError::CallTimedOut {
            server,
            tool,
            after_secs,
            ..
        } => Some((server.as_str(), tool.as_str(), *after_secs)),
        _ => None,
    }
}

#[tokio::test]
async fn rmcp_client_call_timeout_is_configurable() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(Some(1)), None)
        .expect("client builds");
    client.initialize().await.expect("initialize");

    let started = Instant::now();
    let err = client
        .call_tool("slow", serde_json::json!({}))
        .await
        .expect_err("slow tool must hit the 1s call timeout");

    assert_eq!(call_timed_out(&err), Some(("fake", "slow", 1)), "{err:?}");
    assert!(err.to_string().contains("timed out after 1s"), "got: {err}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "timeout fired late: {:?}",
        started.elapsed()
    );

    client.shutdown().await.expect("shutdown");
}

/// Both transports resolve the per-call limit at construction: server, then plan default, then 30s.
/// Nothing is spawned or contacted; the resolved limit shows in the client's `Debug`.
#[rstest]
#[case::plan_default_applies_without_server_value(None, Some(2), 2)]
#[case::server_value_wins_over_a_larger_default(Some(1), Some(2), 1)]
#[case::server_value_wins_over_a_smaller_default(Some(2), Some(1), 2)]
#[case::builtin_default_without_either(None, None, 30)]
fn mcp_client_resolves_the_call_timeout_for_both_transports(
    #[case] server_secs: Option<u64>,
    #[case] default_secs: Option<u64>,
    #[case] expected_secs: u64,
) {
    let mut defaults = McpDefaults::default();
    defaults.call_timeout_secs = default_secs;
    let mut http_cfg = McpHttpConfig::new("http://127.0.0.1:9/mcp");
    http_cfg.call_timeout_secs = server_secs;
    let stdio = RmcpClient::new_stdio(
        "fake".to_string(),
        &extra_tools_config(server_secs),
        Some(&defaults),
    )
    .expect("stdio client builds");
    let http = RmcpClient::new_http("fake-http".to_string(), &http_cfg, Some(&defaults))
        .expect("http client builds");

    let needle = format!("call_timeout: {expected_secs}s");
    for client in [format!("{stdio:?}"), format!("{http:?}")] {
        assert!(client.contains(&needle), "expected {needle}: {client}");
    }
}

/// Calls the 3s `slow` tool under the given limits and returns the error and
/// how long the call took. The deadline, if any, starts after the handshake.
async fn time_out_slow_call(
    server_secs: Option<u64>,
    default_secs: Option<u64>,
    deadline_in: Option<Duration>,
) -> (McpError, Duration) {
    let mut defaults = McpDefaults::default();
    defaults.call_timeout_secs = default_secs;
    let mut client = RmcpClient::new_stdio(
        "fake".to_string(),
        &extra_tools_config(server_secs),
        Some(&defaults),
    )
    .expect("client builds");
    client.initialize().await.expect("initialize");
    // Set after the handshake so a slow interpreter start cannot eat the window.
    if let Some(deadline_in) = deadline_in {
        client = client.with_run_deadline(Instant::now() + deadline_in);
    }

    let started = Instant::now();
    let err = client
        .call_tool("slow", serde_json::json!({}))
        .await
        .expect_err("the 3s slow tool must be cut by the effective limit");
    let elapsed = started.elapsed();
    client.shutdown().await.expect("shutdown");
    (err, elapsed)
}

#[rstest]
#[case::plan_default_applies_without_server_value(None, Some(2), 2)]
#[case::server_value_wins_over_plan_default(Some(1), Some(2), 1)]
#[tokio::test]
async fn mcp_defaults_call_timeout_applies_unless_the_server_sets_one(
    #[case] server_secs: Option<u64>,
    #[case] default_secs: Option<u64>,
    #[case] expected_secs: u64,
) {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let (err, elapsed) = time_out_slow_call(server_secs, default_secs, None).await;

    assert_eq!(
        call_timed_out(&err),
        Some(("fake", "slow", expected_secs)),
        "{err:?}"
    );
    assert!(
        elapsed >= Duration::from_secs(expected_secs).saturating_sub(Duration::from_millis(500)),
        "timeout fired before {expected_secs}s: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "timeout fired late: {elapsed:?}"
    );
}

/// Every case's effective limit is at most 1s, reported as `after_secs: 1`
/// (a sub-second remainder rounds up).
#[rstest]
#[case::deadline_cuts_the_plan_default(None, Some(30), Duration::from_secs(1))]
#[case::deadline_cuts_the_server_value(Some(30), None, Duration::from_secs(1))]
#[case::sub_second_remainder_reports_one_second(None, Some(30), Duration::from_millis(400))]
#[case::later_deadline_keeps_the_server_value(Some(1), None, Duration::from_mins(1))]
#[tokio::test]
async fn mcp_call_is_clamped_to_the_remaining_run_deadline(
    #[case] server_secs: Option<u64>,
    #[case] default_secs: Option<u64>,
    #[case] deadline_in: Duration,
) {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }

    let (err, elapsed) = time_out_slow_call(server_secs, default_secs, Some(deadline_in)).await;

    assert_eq!(call_timed_out(&err), Some(("fake", "slow", 1)), "{err:?}");
    assert!(
        elapsed < Duration::from_millis(2500),
        "call outlived its 1s effective limit: {elapsed:?}"
    );
}

/// Tool names the fake server logged as received `tools/call` requests; no log means none.
fn recorded_calls(log: &std::path::Path) -> Vec<String> {
    match std::fs::read_to_string(log) {
        Ok(text) => text.lines().map(str::to_string).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("cannot read call log {}: {e}", log.display()),
    }
}

#[tokio::test]
async fn mcp_call_after_run_deadline_never_reaches_the_server() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let logged_client = |log: &std::path::Path| {
        let mut cfg = fake_server_config();
        cfg.env.insert(
            "FAKE_MCP_CALL_LOG".to_string(),
            log.display().to_string().into(),
        );
        RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds")
    };
    let args = || serde_json::json!({"message": "x"});

    // Control: an empty log below only proves something if the recorder sees a real call.
    let control_log = dir.path().join("control.log");
    let control = logged_client(&control_log);
    control.initialize().await.expect("initialize");
    assert!(control.has_time_left().await);
    control
        .call_tool("echo", args())
        .await
        .expect("control call");
    control.shutdown().await.expect("shutdown");
    assert_eq!(recorded_calls(&control_log), ["echo"]);

    let late_log = dir.path().join("late.log");
    let late = logged_client(&late_log);
    late.initialize().await.expect("initialize");
    let late = late.with_run_deadline(Instant::now());
    assert!(
        !late.has_time_left().await,
        "a passed run deadline must leave no time"
    );
    let err = late
        .call_tool("echo", args())
        .await
        .expect_err("no time is left for the call");
    late.shutdown().await.expect("shutdown");

    assert_eq!(call_timed_out(&err), Some(("fake", "echo", 0)), "{err:?}");
    let shown = err.to_string();
    assert!(!shown.contains("after 0s"), "got: {shown}");
    assert!(shown.to_lowercase().contains("time budget"), "got: {shown}");
    assert!(
        recorded_calls(&late_log).is_empty(),
        "a call past the run deadline must not be sent: {:?}",
        recorded_calls(&late_log)
    );
}

#[tokio::test]
async fn mcp_server_exiting_mid_call_is_call_failed_not_a_timeout() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let mut cfg = extra_tools_config(Some(30));
    cfg.env
        .insert("FAKE_MCP_EXIT_ON_CALL".to_string(), "1".to_string().into());
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");
    client.initialize().await.expect("initialize");

    let err = client
        .call_tool("echo", serde_json::json!({"message": "x"}))
        .await
        .expect_err("server exits instead of answering");

    assert!(
        matches!(&err, McpError::CallFailed { server, tool, .. } if server == "fake" && tool == "echo"),
        "a dropped connection must stay CallFailed: {err:?}"
    );

    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_call_tool_before_initialize_returns_error() {
    let cfg = fake_server_config();
    let client = RmcpClient::new_stdio("fake".to_string(), &cfg, None).expect("client builds");

    let err = client
        .call_tool("echo", serde_json::json!({"message": "x"}))
        .await
        .unwrap_err();

    let msg = err.to_string();
    assert!(msg.contains("fake"), "error should name the server: {msg}");
}

#[tokio::test]
async fn rmcp_client_empty_command_returns_spawn_error() {
    let cfg = McpStdioConfig::new(vec![]);
    let client = RmcpClient::new_stdio("empty".to_string(), &cfg, None).expect("client builds");
    let err = client.initialize().await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("empty") || msg.to_lowercase().contains("spawn") || msg.contains("command"),
        "error should mention the server or spawn failure: {msg}"
    );
}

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

/// Each of the two startup steps waits `delay_secs`, under a config `startup_timeout_secs`.
fn slow_start_config(delay_secs: &str, config_secs: u64) -> McpStdioConfig {
    let mut cfg = fake_server_config();
    cfg.env
        .insert("FAKE_MCP_RESPONSE_DELAY".to_string(), delay_secs.into());
    cfg.startup_timeout_secs = Some(config_secs);
    cfg
}

#[tokio::test]
async fn rmcp_client_timeout_off_startup_setter_wins_over_the_config() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let client = RmcpClient::new_stdio("fake".to_string(), &slow_start_config("1.5", 30), None)
        .expect("client builds")
        .with_startup_timeout(Some(Duration::from_secs(1)))
        .expect("a non-zero startup timeout is accepted");

    let started = Instant::now();
    let err = client
        .initialize()
        .await
        .expect_err("3s of startup steps overrun the 1s embedder limit");

    assert_eq!(
        startup_limit(&err).map(|(secs, _)| secs),
        Some(1),
        "{err:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn rmcp_client_timeout_sub_second_startup_reports_whole_second() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let client = RmcpClient::new_stdio("fake".to_string(), &slow_start_config("1.5", 30), None)
        .expect("client builds")
        .with_startup_timeout(Some(Duration::from_millis(500)))
        .expect("a sub-second startup timeout is accepted");

    let err = client
        .initialize()
        .await
        .expect_err("a 1.5s initialize reply overruns the 500ms limit");

    assert!(
        matches!(&err, McpError::HandshakeFailed { server, .. } if server == "fake"),
        "{err:?}"
    );
    // Rounded up, so a sub-second limit never reads as `0s`.
    assert_eq!(
        startup_limit(&err),
        Some((1, "startup_timeout_secs")),
        "{err:?}"
    );
}

#[tokio::test]
async fn rmcp_client_timeout_off_startup_none_lets_a_slow_server_start() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    // The config's 1s alone would fail this start (see the startup_timeout test above).
    let client = RmcpClient::new_stdio("fake".to_string(), &slow_start_config("0.7", 1), None)
        .expect("client builds")
        .with_startup_timeout(None)
        .expect("None switches the startup timeout off");

    let tools = client
        .initialize()
        .await
        .expect("no startup timeout wraps the 1.4s handshake");
    assert_eq!(tools.len(), 1);
    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_timeout_off_call_none_waits_for_the_slow_tool() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(Some(1)), None)
        .expect("client builds")
        .with_call_timeout(None)
        .expect("None switches the call timeout off");
    client.initialize().await.expect("initialize");

    let result = client
        .call_tool("slow", serde_json::json!({}))
        .await
        .expect("no call timeout cuts the 3s tool");

    assert!(result.ok, "{result:?}");
    client.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn rmcp_client_timeout_off_call_setter_wins_over_a_longer_config() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(Some(30)), None)
        .expect("client builds")
        .with_call_timeout(Some(Duration::from_secs(1)))
        .expect("a non-zero call timeout is accepted");
    client.initialize().await.expect("initialize");

    let started = Instant::now();
    let err = client
        .call_tool("slow", serde_json::json!({}))
        .await
        .expect_err("the 1s embedder limit cuts the 3s tool");
    let elapsed = started.elapsed();
    client.shutdown().await.expect("shutdown");

    assert_eq!(call_timed_out(&err), Some(("fake", "slow", 1)), "{err:?}");
    assert!(elapsed < Duration::from_millis(2500), "{elapsed:?}");
}

#[tokio::test]
async fn rmcp_client_timeout_off_call_is_still_cut_by_the_run_deadline() {
    if !tool_available("python3") {
        eprintln!("skipping mcp_fake: python3 not available");
        return;
    }
    let client = RmcpClient::new_stdio("fake".to_string(), &extra_tools_config(Some(30)), None)
        .expect("client builds")
        .with_call_timeout(None)
        .expect("None switches the call timeout off");
    client.initialize().await.expect("initialize");
    let client = client.with_run_deadline(Instant::now() + Duration::from_secs(1));

    let started = Instant::now();
    let err = client
        .call_tool("slow", serde_json::json!({}))
        .await
        .expect_err("the run deadline still bounds an unlimited call");
    let elapsed = started.elapsed();
    client.shutdown().await.expect("shutdown");

    assert_eq!(call_timed_out(&err), Some(("fake", "slow", 1)), "{err:?}");
    assert!(elapsed < Duration::from_millis(2500), "{elapsed:?}");
}

fn assert_zero_refused(err: &InvalidMcpTimeout, setting: &str, other: &str) {
    let shown = err.to_string();
    assert!(shown.contains(setting), "should name `{setting}`: {shown}");
    assert!(!shown.contains(other), "names the wrong setting: {shown}");
    assert!(
        shown.contains("None"),
        "should say None switches it off: {shown}"
    );
    let _: &dyn std::error::Error = err;
}

#[test]
fn rmcp_client_timeout_off_rejects_zero_call_timeout() {
    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");

    let err = client
        .with_call_timeout(Some(Duration::ZERO))
        .expect_err("zero is neither a limit nor `off`");

    assert_zero_refused(&err, "call_timeout", "startup_timeout");
}

#[test]
fn rmcp_client_timeout_off_rejects_zero_startup_timeout() {
    let client = RmcpClient::new_stdio("fake".to_string(), &fake_server_config(), None)
        .expect("client builds");

    let err = client
        .with_startup_timeout(Some(Duration::ZERO))
        .expect_err("zero is neither a limit nor `off`");

    assert_zero_refused(&err, "startup_timeout", "call_timeout");
}

// `wiremock` cannot fake the full streamable-HTTP handshake, so these tests
// pin the wire-level contract instead: the right URL and headers go out and
// config errors surface as `HandshakeFailed`. Wiremock returns 500, which
// fails the handshake right after the first POST. End-to-end coverage lives
// in `mcp_real.rs`.

mod http_transport {
    use orno_core::mcp::{McpClient, RmcpClient};
    use orno_core::pipeline::schema::{McpAuthConfig, McpHttpConfig};
    use std::collections::BTreeMap;
    use std::error::Error as _;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A 500 response is the simplest way to short-circuit the rmcp
    /// streamable-HTTP handshake: the transport bails with `OtherStatus`
    /// before content-type negotiation, which propagates up to
    /// `HandshakeFailed`. That's exactly the failure mode we want — we
    /// only care that the request was sent, not that the handshake
    /// completed.
    fn fail_with_500() -> ResponseTemplate {
        ResponseTemplate::new(500)
    }

    #[tokio::test]
    async fn http_initialize_posts_to_configured_url() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/mcp"))
            .respond_with(fail_with_500())
            .expect(1u64..)
            .mount(&server)
            .await;

        let cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));

        let client =
            RmcpClient::new_http("http-server".to_string(), &cfg, None).expect("client builds");
        let err = client
            .initialize()
            .await
            .expect_err("500 from server must surface as a handshake error");

        let msg = err.to_string();
        assert!(
            msg.contains("handshake failed") && msg.contains("http-server"),
            "expected HandshakeFailed naming the server, got: {msg}"
        );
    }

    #[tokio::test]
    async fn http_initialize_sends_bearer_auth_header() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/mcp"))
            .and(header("authorization", "Bearer test-token-abc"))
            .respond_with(fail_with_500())
            .expect(1u64..)
            .mount(&server)
            .await;

        let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
        cfg.auth = Some(McpAuthConfig::Bearer {
            token: "test-token-abc".into(),
        });

        let client =
            RmcpClient::new_http("http-bearer".to_string(), &cfg, None).expect("client builds");
        // We expect the handshake to fail (server returned 500). The real
        // assertion is on `MockServer::drop` — the `.expect(1u64..)` matcher
        // panics if no request with the right Authorization header arrived.
        assert!(
            client.initialize().await.is_err(),
            "500 from server must surface as an error"
        );
    }

    #[tokio::test]
    async fn http_initialize_forwards_custom_headers() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/mcp"))
            .and(header("x-orno-test", "demo-123"))
            .respond_with(fail_with_500())
            .expect(1u64..)
            .mount(&server)
            .await;

        let mut headers = BTreeMap::new();
        headers.insert("X-Orno-Test".to_string(), "demo-123".into());

        let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
        cfg.headers = headers;

        let client =
            RmcpClient::new_http("http-headers".to_string(), &cfg, None).expect("client builds");
        assert!(
            client.initialize().await.is_err(),
            "500 from server must surface as an error"
        );
    }

    #[tokio::test]
    async fn http_initialize_sends_basic_auth_header() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/mcp"))
            .and(header("authorization", "Basic dTpw"))
            .respond_with(fail_with_500())
            .expect(1u64..)
            .mount(&server)
            .await;

        let mut cfg = McpHttpConfig::new(format!("{}/mcp", server.uri()));
        cfg.auth = Some(McpAuthConfig::Basic {
            user: "u".to_string(),
            password: "p".into(),
        });

        let client =
            RmcpClient::new_http("http-basic".to_string(), &cfg, None).expect("client builds");
        assert!(
            client.initialize().await.is_err(),
            "500 from server must surface as an error"
        );
    }

    #[tokio::test]
    async fn http_invalid_header_name_returns_handshake_failed() {
        // A space inside the header name is invalid per RFC 7230 and
        // `HeaderName::try_from` will reject it before we ever spawn a
        // request.
        let mut headers = BTreeMap::new();
        headers.insert("Bad Header".to_string(), "value".into());

        let mut cfg = McpHttpConfig::new("http://127.0.0.1:1/mcp".to_string());
        cfg.headers = headers;

        let client =
            RmcpClient::new_http("http-bad-header".to_string(), &cfg, None).expect("client builds");
        let err = client
            .initialize()
            .await
            .expect_err("invalid header name must surface as a HandshakeFailed");

        let top = err.to_string();
        assert!(
            top.contains("handshake failed") && top.contains("http-bad-header"),
            "top-level error should be HandshakeFailed naming the server: {top}"
        );

        let source = err
            .source()
            .expect("HandshakeFailed should carry the validation error as its source");
        let inner = source.to_string();
        assert!(
            inner.contains("invalid http header name") && inner.contains("Bad Header"),
            "source error should name the offending header: {inner}"
        );
    }
}

// MS9: an MCP server's helpers must die with it on every client exit path.
#[cfg(unix)]
mod grandchild {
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
}

#[cfg(feature = "script")]
mod managed_http_close {
    use std::collections::BTreeMap;
    use std::future::pending;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, OnceLock};

    use async_trait::async_trait;
    use orno_core::agent::cancel_pair;
    use orno_core::events::{Event, EventSink, InMemorySink, Redactor};
    use orno_core::execution::{
        OnMiss, PreparedRun, ReplayTape, RunBindings, RunBuilder, RunCompletion, ScriptRef,
        ScriptTape, TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapePhase, TapeRecorder, new_run_id,
    };
    use orno_core::llm::ScriptedTransport;
    use orno_core::pipeline::PipelineSpec;
    use orno_core::script::{ScriptLimits, ScriptVm};
    use serde_json::json;
    use tokio::process::Command;
    use tokio::time::{Instant, sleep, timeout};

    use super::{Duration, rstest, tool_available};

    const STEP: Duration = Duration::from_secs(8);
    // Give lifecycle publication one second of the five-second drain grace.
    const MIN_HELD_DRAIN: Duration = Duration::from_secs(4);
    const SERVER: &str = r#"
import json, pathlib, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

root = pathlib.Path(sys.argv[1])
session = "fixture-stateful-session"

class Handler(BaseHTTPRequestHandler):
    def respond(self, status, body=None):
        self.send_response(status)
        if body is not None:
            data = json.dumps(body).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Mcp-Session-Id", session)
        self.end_headers()
        if body is not None:
            self.wfile.write(data)

    def do_POST(self):
        msg = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method = msg["method"]
        if method == "initialize":
            # This fixture exercises stateful DELETE. MCP 2026-07-28 removed sessions.
            result = {"protocolVersion": "2025-11-25",
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "fixture", "version": "1"}}
        else:
            assert self.headers["Mcp-Session-Id"] == session
            if method == "notifications/initialized":
                self.respond(202)
                return
            assert method == "tools/list", method
            (root / "tools-listed").touch()
            result = {"tools": []}
        self.respond(200, {"jsonrpc": "2.0", "id": msg["id"], "result": result})

    def do_GET(self):
        self.respond(405)

    def do_DELETE(self):
        assert self.headers["Mcp-Session-Id"] == session
        (root / "delete-entered").touch()
        deadline = time.monotonic() + 15
        while not (root / "release-delete").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        self.send_response(204)
        (root / "delete-responding").touch()
        self.end_headers()

    def log_message(self, *_):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
(root / "port").write_text(str(server.server_port))
server.serve_forever()
"#;

    async fn wait_for_file(path: &Path) {
        timeout(STEP, poll_for_file(path))
            .await
            .unwrap_or_else(|_| panic!("HTTP fixture did not create {}", path.display()));
    }

    async fn poll_for_file(path: &Path) {
        while !path.exists() {
            sleep(Duration::from_millis(5)).await;
        }
    }

    fn lifecycle(event: &Event) -> Option<&'static str> {
        match event {
            Event::McpServerShuttingDown { server, .. } if server == "fixture" => Some("shutdown"),
            Event::McpServerExited { server, .. } if server == "fixture" => Some("exit"),
            Event::RunFinished { .. } => Some("terminal"),
            _ => None,
        }
    }

    #[derive(Default)]
    struct DrainSink {
        events: InMemorySink,
        started: OnceLock<Instant>,
        exited: OnceLock<(Instant, bool)>,
        response: PathBuf,
    }

    #[async_trait]
    impl EventSink for DrainSink {
        async fn record(&self, event: Event) {
            match lifecycle(&event) {
                Some("shutdown") => {
                    self.started.get_or_init(Instant::now);
                },
                Some("exit") => {
                    self.exited
                        .get_or_init(|| (Instant::now(), self.response.exists()));
                },
                _ => {},
            }
            self.events.record(event).await;
        }
    }

    #[rstest]
    #[case::held_delete(true)]
    #[case::prompt_delete(false)]
    #[tokio::test]
    async fn stateful_http_close_pairs_lifecycle_before_terminal(#[case] held: bool) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let server = Command::new("python3")
            .args(["-c", SERVER])
            .arg(&root)
            .kill_on_drop(true)
            .spawn();
        let mut server = match server {
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound && !tool_available("python3") =>
            {
                eprintln!("skipping mcp_fake: python3 not available");
                return;
            },
            server => server.expect("start HTTP fixture"),
        };
        let assertions = tokio::spawn(async move { check_http_close(&root, held).await }).await;
        let cleanup = timeout(STEP, server.kill()).await;
        cleanup.expect("HTTP fixture was reaped").unwrap();
        if let Err(error) = assertions {
            std::panic::resume_unwind(error.into_panic());
        }
    }

    async fn check_http_close(root: &Path, held: bool) {
        wait_for_file(&root.join("port")).await;
        let port = timeout(STEP, async {
            loop {
                if let Ok(port) = std::fs::read_to_string(root.join("port"))
                    .unwrap()
                    .parse::<u16>()
                {
                    break port;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let sink = Arc::new(DrainSink {
            response: root.join("delete-responding"),
            ..DrainSink::default()
        });
        let (run, vm) = prepare_http_run(root, port, &sink).await;
        let done = complete_http_run(root, run, &vm, held).await;
        if held {
            let started = *sink.started.get().expect("HTTP drain started");
            let exited = sink
                .exited
                .get()
                .map_or_else(Instant::now, |&(time, _)| time);
            let elapsed = exited.duration_since(started);
            assert!(
                elapsed >= MIN_HELD_DRAIN,
                "held HTTP close returned before its cutoff after {elapsed:?}"
            );
            assert!(!sink.response.exists(), "held DELETE began responding");
            std::fs::write(root.join("release-delete"), "").unwrap();
        } else {
            assert_eq!(
                sink.exited.get().map(|&(_, responding)| responding),
                Some(true),
                "HTTP exit was published before DELETE began responding",
            );
        }

        assert!(done.outcome.ok, "{done:?}");
        assert_eq!(done.outcome.output, Some(json!("done")));
        assert!(done.recording_error.is_none());
        let live = sink.events.snapshot();
        assert_eq!(
            live.iter()
                .filter_map(|item| lifecycle(&item.event))
                .collect::<Vec<_>>(),
            ["shutdown", "exit", "terminal"],
        );
        let recorded = ReplayTape::load(&root.join("http.ndjson"), OnMiss::Fail).unwrap();
        assert_eq!(
            recorded
                .run_events(TapePhase::Drain)
                .filter_map(lifecycle)
                .collect::<Vec<_>>(),
            ["shutdown", "exit"],
        );
    }

    fn http_plan(port: u16) -> serde_json::Value {
        json!({
            "budget": {"max_agent_calls": 1, "timeout_secs": 30},
            "agents": {"worker": {
                "provider": "openai", "model": "fixture", "allowed_tools": ["mcp.fixture.*"],
                "policy": {"max_iterations": 1, "max_total_tokens": 100, "max_tool_calls": 1,
                           "max_subagent_depth": 0, "allow_mutations": false, "allow_network": false}
            }},
            "mcp_servers": {"fixture": {
                "transport": "http", "effect": "read_only", "url": format!("http://127.0.0.1:{port}/mcp")
            }}
        })
    }

    async fn prepare_http_run(
        root: &Path,
        port: u16,
        sink: &Arc<DrainSink>,
    ) -> (PreparedRun, ScriptVm) {
        let declaration = http_plan(port);
        let script = root.join("pipeline.js");
        std::fs::write(
            &script,
            format!("export function plan() {{ return {declaration}; }} export async function run() {{ return 'done'; }}"),
        )
        .unwrap();
        let vm = ScriptVm::load_async(&script, &ScriptLimits::default())
            .await
            .unwrap();
        let spec = PipelineSpec::from_plan_value(declaration, &[]).unwrap();
        let prep = RunBuilder::new(spec, sink.clone(), Arc::new(Redactor::default()))
            .with_transport(Arc::new(ScriptedTransport::new(vec![])))
            .preflight(&BTreeMap::new())
            .unwrap();
        let run_id = new_run_id();
        let tape = root.join("http.ndjson");
        let recorder = TapeRecorder::create(
            &tape,
            TapeHeader {
                format_version: TAPE_FORMAT_VERSION,
                host: TapeHost::Cli,
                workflow: None,
                script: Some(ScriptRef {
                    path: "pipeline.js".to_owned(),
                    blake3: vm.entry_blake3().to_owned(),
                }),
                run_id: run_id.clone(),
                clock_ms: 0.0,
                env: BTreeMap::new(),
                policy_digest: None,
                refused: None,
            },
            sink.clone(),
        )
        .await
        .unwrap();
        let run = timeout(
            STEP,
            prep.start(
                RunBindings {
                    run_id,
                    env: BTreeMap::new(),
                    clock_ms: 0.0,
                    started_at: Instant::now(),
                    tape: ScriptTape {
                        recorder: Some(recorder),
                        replay: None,
                    },
                },
                pending(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(root.join("tools-listed").exists());
        (run, vm)
    }

    async fn complete_http_run(
        root: &Path,
        run: PreparedRun,
        vm: &ScriptVm,
        held: bool,
    ) -> RunCompletion {
        let (_, signal) = cancel_pair();
        let delete_entered = root.join("delete-entered");
        // DELETE entry and completion share the five-second grace plus three seconds.
        let done = timeout(STEP, async {
            let mut completion = std::pin::pin!(run.run(vm, &signal));
            tokio::select! {
                early = &mut completion => panic!("managed run returned before DELETE release: {early:?}"),
                () = poll_for_file(&delete_entered) => {},
            }
            if !held {
                std::fs::write(root.join("release-delete"), "").unwrap();
            }
            completion.await
        })
        .await
        .expect("HTTP drain reached DELETE and completed within its deadline");
        assert!(delete_entered.exists());
        done
    }
}
