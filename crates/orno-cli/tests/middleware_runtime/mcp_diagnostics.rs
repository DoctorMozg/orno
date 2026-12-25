//! MCP errors, stderr and excerpts.

use super::*;

#[test]
fn mcp_stderr_drains_invalid_and_oversized_lines() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "stderr_invalid");
    plan["mcp_servers"]["fake"]["startup_timeout_secs"] = json!(3);
    let result = run(
        upstream,
        &plan,
        vec![
            tool("stderr", "mcp_fake_echo", &json!({"message":"hi"})),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert!(result.stderr.contains("bad � line"));
    assert!(result.stderr.contains("STDERR_AFTER_INVALID"));
    assert!(!result.stderr.contains("OVERSIZED_STDERR_TAIL"));
    assert!(result.stderr.lines().all(|line| line.len() < 16 * 1024));
    assert_eq!(result.events("mcp_server_exited").len(), 1);
}

#[test]
fn mcp_error_echoing_literal_env_credentials_is_masked() {
    const TOKEN: &str = "ghp_literalFixtureToken42";
    const OPAQUE: &str = "k9Fq2LzP0wXa7RtY";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "env_error");
    plan["mcp_servers"]["fake"]["env"] = json!({"GITHUB_TOKEN": TOKEN, "UPSTREAM_ID": OPAQUE});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("env-call", "mcp_fake_echo", &json!({"message":"hi"})),
            text("done", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    let output = result.events("mcp_tool_call_completed")[0]["output_excerpt"]
        .as_str()
        .unwrap();
    assert_eq!(output, "credentials rejected: *** and ***");
    assert!(!result.stdout.contains(TOKEN) && !result.stdout.contains(OPAQUE));
}

fn excerpted_mcp_run(
    mode: &str,
    pipeline_pii: Option<Value>,
    agent_pii: Option<Value>,
    protect_other_agent: bool,
) -> (Run, Value) {
    let cap = if mode == "protocol_error" { 256 } else { 96 };
    excerpted_mcp_run_with_cap(mode, pipeline_pii, agent_pii, protect_other_agent, cap)
}

#[test]
fn agent_only_mcp_privacy_covers_sent_received_rejected_and_unattributed_diagnostics() {
    for (mode, fragment) in [("success", "returned-"), ("tool_error", "rejected-")] {
        let (legacy, raw) = excerpted_mcp_run(mode, None, None, false);
        legacy.require_success();
        assert!(legacy.stderr.contains("server-stderr-canary@example.test"));
        assert!(legacy.stderr.lines().any(|line| {
            line.contains(r#""target":"rmcp::service""#) && line.contains(fragment)
        }));
        assert!(
            raw["message"]
                .as_str()
                .unwrap()
                .ends_with("sent-mcp-canary@example.test")
        );
        let input = legacy.events("mcp_tool_call_sent")[0]["input_excerpt"]
            .as_str()
            .unwrap();
        let output = legacy.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(input.ends_with("sent-mcp-c…"), "{input}");
        assert!(output.ends_with(&format!("{fragment}…")), "{output}");

        let (result, received) = excerpted_mcp_run(mode, None, Some(email_pii()), false);
        result.require_success();
        assert_protected_mcp_call(&result, mode);
        assert_eq!(
            received["message"],
            format!("{} [REDACTED:EMAIL]", "x".repeat(70))
        );
        assert_eq!(received["zz_credential"], "safe *** suffix");
        result.excludes(&[
            "sent-mcp-c",
            fragment,
            "server-stderr-canary",
            "safe@example.test",
            FIXTURE_SECRET,
        ]);
    }
}

#[test]
fn blocked_mcp_result_never_reaches_attributable_excerpts() {
    for (mode, fragment) in [("success", "returned-"), ("tool_error", "rejected-")] {
        let (legacy, sent_args) = excerpted_mcp_run(mode, None, None, false);
        legacy.require_success();
        let canary = format!("{fragment}mcp-canary@example.test");
        assert!(tool_result(&legacy.requests[1], "mcp-call").contains(&canary));
        let legacy_excerpt = legacy.events("mcp_tool_call_completed")[0]["output_excerpt"]
            .as_str()
            .unwrap();
        assert!(legacy_excerpt.ends_with(&format!("{fragment}…")));

        let pii = json!({"recognizers":[{
            "id":"fixture_mcp_result","kind":"regex","action":"block",
            "pattern":format!(r"{fragment}mcp-canary@example\.test")
        }]});
        let (protected, observed_args) = excerpted_mcp_run(mode, None, Some(pii), false);
        assert_eq!(observed_args["message"], sent_args["message"]);
        let [sent]: [&Value; 1] = protected.events("mcp_tool_call_sent").try_into().unwrap();
        assert_eq!(sent["call_id"], "mcp-call");
        assert_eq!(sent["server"], "fake");
        assert_eq!(sent["tool"], "echo");
        protected.require_privacy_failure();
        assert_eq!(protected.requests.len(), 1);
        let [completed]: [&Value; 1] = protected
            .events("mcp_tool_call_completed")
            .try_into()
            .unwrap();
        assert_eq!(completed["call_id"], "mcp-call");
        assert_eq!(completed["server"], "fake");
        assert_eq!(completed["tool"], "echo");
        assert_eq!(completed["ok"], false);
        assert_eq!(completed["output_excerpt"], "");
        protected.excludes(&[fragment, &canary, &"x".repeat(83)]);
    }
}

fn assert_protected_mcp_call(result: &Run, mode: &str) {
    assert_eq!(result.requests.len(), 2, "{mode}");
    let sent = result.events("mcp_tool_call_sent");
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(sent.len(), 1, "{mode}");
    assert_eq!(completed.len(), 1, "{mode}");
    for (field, expected) in [
        ("server", "fake"),
        ("tool", "echo"),
        ("call_id", "mcp-call"),
    ] {
        assert_eq!(sent[0][field], expected, "{mode}");
        assert_eq!(completed[0][field], expected, "{mode}");
    }
    let input = sent[0]["input_excerpt"].as_str().unwrap();
    assert!(
        input.starts_with(&format!(r#"{{"message":"{} [REDACTED:"#, "x".repeat(70))),
        "{mode}: {input}"
    );
    assert!(input.ends_with('…') && input.len() <= 96, "{mode}: {input}");
    assert_eq!(completed[0]["ok"], mode == "success");
    let safe_prefix = "x".repeat(83);
    let safe_payload = format!("{safe_prefix} [REDACTED:EMAIL]");
    let provider_result = tool_result(&result.requests[1], "mcp-call");
    assert!(
        provider_result.contains(&safe_payload),
        "{mode}: {provider_result}"
    );
    let output = completed[0]["output_excerpt"].as_str().unwrap();
    assert!(
        output.starts_with(&format!("{safe_prefix} [REDACTED")),
        "{mode}: {output}"
    );
    assert!(
        output.ends_with('…') && output.len() <= 96,
        "{mode}: {output}"
    );
}

#[test]
fn protocol_mcp_error_keeps_failure_identity_without_raw_diagnostics() {
    let (legacy, _) = excerpted_mcp_run("protocol_error", None, None, false);
    assert!(legacy.stderr.contains("rpc-reject-canary@example.test"));
    let (protected, received) = excerpted_mcp_run("protocol_error", None, Some(email_pii()), false);
    assert_eq!(
        received["message"],
        format!("{} [REDACTED:EMAIL]", "x".repeat(70))
    );
    for result in [&legacy, &protected] {
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 1);
        let completed = result.events("mcp_tool_call_completed");
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0]["call_id"], "mcp-call");
        assert_eq!(completed[0]["server"], "fake");
        assert_eq!(completed[0]["tool"], "echo");
        assert_eq!(completed[0]["ok"], false);
        assert!(
            completed[0]["output_excerpt"]
                .as_str()
                .unwrap()
                .contains("failed")
        );
        assert_eq!(
            result.events("node_finished")[0]["failure"]["kind"],
            "executor_error"
        );
        assert_eq!(result.events("run_finished")[0]["ok"], false);
    }
    let protected_excerpt = protected.events("mcp_tool_call_completed")[0]["output_excerpt"]
        .as_str()
        .unwrap();
    assert!(protected_excerpt.contains("safe context for [REDACTED:EMAIL] before retry"));
    protected.excludes(&[
        "rpc-reject-canary",
        "server-stderr-canary",
        "sent-mcp-c",
        FIXTURE_SECRET,
    ]);
    assert_protocol_error_is_protected_before_excerpt_cap(protected_excerpt);
}

fn assert_protocol_error_is_protected_before_excerpt_cap(wide: &str) {
    const MARKER: &str = "[REDACTED:EMAIL]";
    let end_marker = wide.find(MARKER).unwrap() + MARKER.len();
    let cap = u32::try_from(end_marker + '…'.len_utf8()).unwrap();
    let (protected, _) =
        excerpted_mcp_run_with_cap("protocol_error", None, Some(email_pii()), false, cap);
    let completed = protected.events("mcp_tool_call_completed");
    assert_eq!(completed[0]["ok"], false);
    assert_eq!(
        completed[0]["output_excerpt"],
        format!("{}…", &wide[..end_marker])
    );
    assert_eq!(
        protected.events("node_finished")[0]["failure"]["kind"],
        "executor_error"
    );
    protected.excludes(&["rpc-reject-canary", "server-stderr-canary"]);
}

#[test]
fn completed_mcp_calls_keep_shared_stderr_metadata_under_both_privacy_scopes() {
    let (legacy, _) = excerpted_mcp_run("success", None, None, false);
    legacy.require_success();
    assert!(legacy.stderr.contains(MCP_STDERR_SENTINEL));
    assert!(legacy.stderr.lines().any(|line| {
        line.contains(r#""target":"rmcp::transport::async_rw""#)
            && line.contains("malformed-decoder-canary@example.test")
    }));

    for (pipeline, agent, protect_other_agent) in [
        (None, email_pii(), false),
        (Some(email_pii()), json!(false), false),
        (None, json!(false), true),
    ] {
        let caller_opts_out = agent == json!(false);
        let (result, received) =
            excerpted_mcp_run("success", pipeline, Some(agent), protect_other_agent);
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert_eq!(result.events("mcp_tool_call_completed")[0]["ok"], true);
        assert_metadata_only_mcp_stderr(&result);
        assert!(!result.stderr.lines().any(|line| {
            line.contains(r#""target":"rmcp::"#)
                && (line.contains("sent-mcp-canary") || line.contains("returned-mcp-canary"))
        }));
        if caller_opts_out {
            assert!(
                tool_result(&result.requests[1], "mcp-call")
                    .contains("returned-mcp-canary@example.test")
            );
            assert!(
                received["message"]
                    .as_str()
                    .unwrap()
                    .ends_with("sent-mcp-canary@example.test")
            );
        }
        result.excludes(&[
            MCP_STDERR_SENTINEL,
            "server-stderr-canary",
            "malformed-decoder-canary",
        ]);
    }
}

#[test]
fn agent_only_pii_suppresses_free_text_in_shared_mcp_discovery_failure() {
    let legacy = shared_mcp_discovery_failure(None, None);
    assert!(legacy.stderr.contains("DISCOVERY_DIAGNOSTIC_SENTINEL"));
    shared_mcp_discovery_failure(None, Some(email_pii()))
        .excludes(&["DISCOVERY_DIAGNOSTIC_SENTINEL", "server-stderr-canary"]);
}

#[test]
fn pipeline_pii_suppresses_shared_mcp_diagnostics_when_sole_agent_opts_out() {
    shared_mcp_discovery_failure(Some(email_pii()), Some(json!(false)))
        .excludes(&["DISCOVERY_DIAGNOSTIC_SENTINEL", "server-stderr-canary"]);
}

fn shared_mcp_discovery_failure(pipeline_pii: Option<Value>, agent_pii: Option<Value>) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "discovery_error");
    if let Some(pii) = pipeline_pii {
        plan["middleware"]["pii"] = pii;
    }
    if let Some(pii) = agent_pii {
        plan["agents"]["a"]["middleware"]["pii"] = pii;
    }
    let result = run_with_options(
        upstream,
        &plan,
        Vec::new(),
        dir.path(),
        RunOptions {
            trace_filter: MCP_TRACE_FILTER,
            ..RunOptions::default()
        },
    );
    assert!(!result.status.success());
    assert!(result.requests.is_empty());
    assert!(!dir.path().join("mcp.jsonl").exists());
    assert!(
        result.stderr.contains("fake"),
        "failure has server identity"
    );
    let crashed = result.events("mcp_server_crashed");
    assert_eq!(crashed.len(), 1);
    assert_eq!(crashed[0]["server"], "fake");
    let finished = result.events("run_finished");
    assert_eq!(finished[0]["ok"], false);
    assert_eq!(finished[0]["error"]["kind"], "mcp_server_failed");
    assert_eq!(finished[0]["error"]["server"], "fake");
    assert!(result.events("mcp_server_handshaked").is_empty());
    result
}
