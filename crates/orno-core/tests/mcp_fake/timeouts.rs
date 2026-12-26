//! Startup and call timeouts, and the run deadline.

use super::*;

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
