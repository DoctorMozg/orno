//! Which policy applies to the root agent and its children.

use super::*;

const PRIVATE_FETCH_HOST: &str = "privacy-host-canary.test";
const PRIVATE_FETCH_PATTERN: &str = r"privacy-host-canary\.test";

fn refused_url() -> Value {
    json!({"url":format!("http://{PRIVATE_FETCH_HOST}/start")})
}

#[test]
fn root_pipeline_privacy_precedes_initial_domain_denial() {
    assert_root_fetch_privacy(PRIVATE_FETCH_PATTERN, None, true);
}

#[test]
fn root_enforces_its_own_privacy_rule() {
    assert_root_fetch_privacy(
        "pipeline-only-canary",
        Some(host_privacy("root_destination", PRIVATE_FETCH_PATTERN)),
        true,
    );
}

#[test]
fn root_privacy_replaces_pipeline_rules() {
    assert_root_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        Some(host_privacy("root_destination", "unrelated-canary")),
        false,
    );
}

fn assert_root_fetch_privacy(pipeline_pattern: &str, root_privacy: Option<Value>, protects: bool) {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["WebFetch"]);
    plan["agents"]["a"]["policy"]["allowed_domains"] = json!(["allowed.test"]);
    plan["middleware"]["pii"] = host_privacy("pipeline_destination", pipeline_pattern);
    if let Some(pii) = root_privacy {
        plan["agents"]["a"]["middleware"]["pii"] = pii;
    }

    let result = run(
        upstream,
        &plan,
        vec![
            tool("fetch", "WebFetch", &refused_url()),
            text("root done", 4, 2),
        ],
        dir.path(),
    );

    if !protects {
        result.require_success();
        assert_eq!(result.output()["text"], "root done");
        assert_eq!(result.requests.len(), 2);
        let denials = result.events("tool_denied");
        assert_eq!(denials.len(), 1);
        assert!(
            denials[0]["reason"]
                .as_str()
                .unwrap()
                .contains("allowed_domains"),
            "{denials:?}"
        );
        return;
    }
    assert!(!result.status.success(), "{}", result.stdout);
    assert_eq!(result.requests.len(), 1);
    let node_finished = result.events("node_finished");
    assert_eq!(node_finished.len(), 1);
    assert_eq!(node_finished[0]["failure"]["kind"], "privacy_blocked");
    assert!(
        result.stderr.contains("privacy policy"),
        "{}",
        result.stderr
    );
    assert_eq!(result.events("tool_call_recorded").len(), 0);
    result.excludes(&[PRIVATE_FETCH_HOST]);
}

#[test]
fn child_inherits_pipeline_policy_instead_of_parent_override() {
    assert_child_fetch_privacy(PRIVATE_FETCH_PATTERN, "parent-only-canary", None, true);
}

#[test]
fn child_can_disable_pipeline_privacy() {
    assert_child_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        PRIVATE_FETCH_PATTERN,
        Some(json!(false)),
        false,
    );
}

#[test]
fn child_privacy_replaces_pipeline_rules() {
    assert_child_fetch_privacy(
        PRIVATE_FETCH_PATTERN,
        PRIVATE_FETCH_PATTERN,
        Some(host_privacy("child_destination", "unrelated-canary")),
        false,
    );
}

#[test]
fn child_enforces_its_own_privacy_rule() {
    assert_child_fetch_privacy(
        "pipeline-only-canary",
        "parent-only-canary",
        Some(host_privacy("child_destination", PRIVATE_FETCH_PATTERN)),
        true,
    );
}

fn assert_child_fetch_privacy(
    pipeline_pattern: &str,
    parent_pattern: &str,
    child_privacy: Option<Value>,
    protects: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["subagent.child"]);
    plan["middleware"]["pii"] = host_privacy("pipeline_destination", pipeline_pattern);

    let mut child = plan["agents"]["a"].clone();
    child["allowed_tools"] = json!(["WebFetch"]);
    child["policy"]["allowed_domains"] = json!(["allowed.test"]);
    if let Some(pii) = child_privacy {
        child["middleware"]["pii"] = pii;
    }
    plan["agents"]["child"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    plan["agents"]["a"]["middleware"]["pii"] = host_privacy("parent_destination", parent_pattern);

    let mut replies = vec![
        tool(
            "delegate",
            "subagent_child",
            &json!({"prompt":"check destination"}),
        ),
        tool("fetch", "WebFetch", &refused_url()),
    ];
    if protects {
        replies.push(text("parent done", 4, 2));
    } else {
        replies.push(text("child done", 4, 2));
    }
    replies.push(text("parent done", 4, 2));
    let result = run(upstream, &plan, replies, dir.path());

    result.require_success();
    assert_eq!(result.output()["text"], "parent done");
    if protects {
        assert_eq!(result.requests.len(), 3);
        let failures = result.events("subagent_failed");
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0]["child_agent"], "child");
        assert!(failures[0]["error"].as_str().unwrap().contains("privacy"));
        assert!(result.events("tool_denied").is_empty());
        result.excludes(&[PRIVATE_FETCH_HOST]);
    } else {
        assert_eq!(result.requests.len(), 4);
        assert_eq!(result.events("subagent_completed").len(), 1);
        let denials = result.events("tool_denied");
        assert_eq!(denials.len(), 1);
        assert!(
            denials[0]["reason"]
                .as_str()
                .unwrap()
                .contains("allowed_domains"),
            "{denials:?}"
        );
        assert!(
            result.requests[2]["messages"]
                .to_string()
                .contains("allowed_domains")
        );
    }
}

#[test]
fn recursive_children_use_their_own_policy_and_receive_sanitized_handoff() {
    const RETURN_CANARY: &str = "child-return@example.test";
    const PARENT_ONLY_MATCH: &str = "PARENT_OVERRIDE_PAYLOAD";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(
        &upstream.url,
        &["subagent.child_enabled", "subagent.child_disabled"],
    );
    plan["middleware"] = json!({
        "pii":email_pii(),"cache_telemetry":{},"context_budget":context(1500, 71)
    });
    let mut child = plan["agents"]["a"].clone();
    child["allowed_tools"] = json!([]);
    child["system"] = json!(format!(
        "Child system enabled@example.test {PARENT_ONLY_MATCH}"
    ));
    plan["agents"]["child_enabled"] = child.clone();
    plan["agents"]["child_enabled"]["middleware"]["context_budget"] = context(1500, 39);
    child["system"] = json!("Child system disabled@example.test");
    child["middleware"] = json!({"pii":false,"cache_telemetry":false});
    plan["agents"]["child_disabled"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    let mut parent_pii = email_pii();
    parent_pii["recognizers"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id":"parent_only","kind":"regex","action":"redact","pattern":PARENT_ONLY_MATCH
        }));
    plan["agents"]["a"]["middleware"] =
        json!({"pii":parent_pii,"context_budget":context(1500, 73)});
    plan["agents"]["a"]["system"] = json!(format!("Parent system {PARENT_ONLY_MATCH}"));
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "enabled-child",
                "subagent_child_enabled",
                &json!({"prompt":"enabled task delegate1@example.test"}),
            ),
            text("enabled child finished", 4, 2),
            tool(
                "disabled-child",
                "subagent_child_disabled",
                &json!({"prompt":"disabled task delegate2@example.test"}),
            ),
            text(&format!("disabled child finished {RETURN_CANARY}"), 4, 2),
            text("parent finished", 4, 2),
        ],
        dir.path(),
    );
    result.require_success();
    assert_recursive_child_policies(&result);
    assert_parent_policy_override(&result, PARENT_ONLY_MATCH);
    assert_protected_parent_handoff(&result, RETURN_CANARY);
}

fn assert_parent_policy_override(result: &Run, parent_only: &str) {
    let parent = result.requests[0]["messages"].to_string();
    assert!(parent.contains("Parent system [REDACTED:REGEX]"));
    assert!(!parent.contains(parent_only));
    assert!(
        result.requests[1]["messages"]
            .to_string()
            .contains(parent_only)
    );
}

#[test]
fn opted_out_child_failure_is_sanitized_at_the_parent_boundary() {
    const RAW: &str = "/answer: true";
    const CHILD_SYSTEM: &str = "Opted-out child system child-local@example.test";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["subagent.child_disabled"]);
        plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
        plan["middleware"]["context_budget"] = context(1500, 71);
        if protect {
            let mut pii = email_pii();
            pii["recognizers"].as_array_mut().unwrap().push(json!({
                "id":"child_failure","kind":"regex","action":"redact","pattern":RAW
            }));
            plan["middleware"]["pii"] = pii;
        }
        let mut child = plan["agents"]["a"].clone();
        child["policy"]["max_subagent_depth"] = json!(0);
        child["system"] = json!(CHILD_SYSTEM);
        child["allowed_tools"] = json!([]);
        child["middleware"] = json!({"pii":false});
        child["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]});
        plan["agents"]["child_disabled"] = child;
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "failed-child",
                    "subagent_child_disabled",
                    &json!({"prompt":"perform child task"}),
                ),
                text("first missing Respond", 4, 2),
                text("second missing Respond", 4, 2),
                tool("terminal-answer", "Respond", &json!({"answer":true})),
                text("parent recovered", 4, 2),
            ],
            dir.path(),
        );
        assert_opted_out_child_failure(&result, protect, RAW, CHILD_SYSTEM);
    }
}

fn assert_opted_out_child_failure(result: &Run, protect: bool, raw: &str, child_system: &str) {
    result.require_success();
    assert_eq!(result.requests.len(), 5);
    assert_eq!(result.output()["text"], "parent recovered");
    assert!(
        result.requests[1]["messages"]
            .to_string()
            .contains(child_system)
    );
    assert!(result.events("subagent_completed").is_empty());
    let [failed]: [&Value; 1] = result.events("subagent_failed").try_into().unwrap();
    let recorded = result.events("tool_call_recorded");
    let parent_call = recorded
        .into_iter()
        .find(|event| event["call_id"] == "failed-child")
        .unwrap();
    let paired = tool_result(&result.requests[4], "failed-child");
    assert_eq!(failed["child_agent"], "child_disabled");
    assert_eq!(failed["depth"], 1);
    assert_eq!(failed["run_id"], parent_call["run_id"]);
    assert_eq!(failed["parent_node_id"], parent_call["node_id"]);
    assert_eq!(parent_call["output_excerpt"], paired);
    assert!(paired.starts_with("error: subagent `child_disabled` failed:"));
    let cause = failed["error"].as_str().unwrap();
    let expected = if protect { "[REDACTED:REGEX]" } else { raw };
    for failure in [cause, paired] {
        assert!(failure.contains("agent output did not match output_schema"));
        assert!(failure.contains(&format!(r#"{expected} is not of type "integer""#)));
    }
    if protect {
        let first_child_event = result
            .envelopes
            .iter()
            .position(|envelope| envelope["event"]["type"] == "subagent_started")
            .unwrap();
        let failed_event = result
            .envelopes
            .iter()
            .position(|envelope| envelope["event"] == *failed)
            .unwrap();
        assert!(first_child_event < failed_event);
        for envelope in result.envelopes[..=first_child_event]
            .iter()
            .chain(&result.envelopes[failed_event..])
        {
            assert!(!envelope.to_string().contains(raw), "{envelope}");
        }
        for index in [0, 4] {
            assert!(!result.requests[index].to_string().contains(raw));
        }
        assert_parent_trace_after_child(&result.stderr, parent_call, raw);
    }
}

fn assert_recursive_child_policies(result: &Run) {
    assert_eq!(result.requests.len(), 5);
    for (request, reserve) in result.requests.iter().zip([73, 39, 73, 71, 73]) {
        assert_provider_cap(request, reserve, 1500);
    }
    let enabled_child = result.requests[1]["messages"].to_string();
    assert!(enabled_child.contains("Child system") && enabled_child.contains("enabled task"));
    let disabled_child = result.requests[3]["messages"].to_string();
    assert!(
        disabled_child.contains("disabled@example.test")
            && disabled_child.contains("disabled task")
    );
    result.excludes(&[
        "enabled@example.test",
        "delegate1@example.test",
        "delegate2@example.test",
        "safe@example.test",
    ]);
    let responses = result.events("llm_response_received");
    assert_eq!(responses.len(), 5);
    assert_eq!(responses[1]["reported_usage"]["cache_read_tokens"], 0);
    assert!(responses[3].get("reported_usage").is_none());
    assert_eq!(result.events("subagent_completed").len(), 2);
}

fn assert_protected_parent_handoff(run: &Run, canary: &str) {
    for index in [0, 2, 4] {
        assert!(!run.requests[index].to_string().contains(canary));
    }
    let safe_result = "disabled child finished [REDACTED:EMAIL]";
    assert!(tool_result(&run.requests[4], "disabled-child").contains(safe_result));
    let recorded = run.events("tool_call_recorded");
    let parent_result = recorded
        .iter()
        .find(|event| event["call_id"] == "disabled-child")
        .expect("the parent records the disabled child's tool result");
    assert!(
        parent_result["output_excerpt"]
            .as_str()
            .unwrap()
            .contains(safe_result)
    );

    // Subagents share the parent's node ID, so attribute events by the nested lifecycle.
    let child_boundary = |kind| {
        run.envelopes
            .iter()
            .position(|envelope| {
                let event = &envelope["event"];
                event["type"] == kind && event["child_agent"] == "child_disabled"
            })
            .expect("the disabled child has a lifecycle boundary")
    };
    let start = child_boundary("subagent_started");
    let end = child_boundary("subagent_completed");
    assert!(run.envelopes[start + 1..end].iter().any(|envelope| {
        let event = &envelope["event"];
        event["type"] == "llm_response_received"
            && event["content_excerpt"] == format!("disabled child finished {canary}")
    }));
    for envelope in run.envelopes[..=start].iter().chain(&run.envelopes[end..]) {
        assert!(!envelope.to_string().contains(canary), "{envelope}");
    }
    assert_parent_trace_after_child(&run.stderr, parent_result, canary);
}

fn assert_parent_trace_after_child(stderr: &str, parent_result: &Value, canary: &str) {
    let mut saw_disabled_child_fit = false;
    let mut saw_parent_fit_after_child = false;
    for line in stderr.lines() {
        let Ok(record) = serde_json::from_str::<Value>(line) else {
            assert!(!line.contains(canary), "unattributed diagnostic: {line}");
            continue;
        };
        let spans = record["spans"].as_array().map_or(&[][..], Vec::as_slice);
        let in_child_loop = spans.iter().any(|span| span["agent.depth"] == 1);
        let from_disabled_child = in_child_loop
            && spans
                .iter()
                .any(|span| span["subagent.child"] == "child_disabled");
        assert!(
            from_disabled_child || !line.contains(canary),
            "parent or unattributed diagnostic: {line}"
        );
        let in_parent_run = spans.iter().any(|span| {
            span["agent.depth"] == 0
                && span["pipeline.run_id"] == parent_result["run_id"]
                && span["node.id"] == parent_result["node_id"]
        });
        if in_parent_run && record["fields"]["estimated_input_tokens"].is_u64() {
            saw_disabled_child_fit |= from_disabled_child;
            saw_parent_fit_after_child |= saw_disabled_child_fit && !in_child_loop;
        }
    }
    assert!(
        saw_parent_fit_after_child,
        "the context-fit trace must return to the same parent run and node after the opted-out child"
    );
}

#[test]
#[cfg(unix)]
fn opted_out_child_mcp_traffic_stays_local_to_the_child() {
    const SENT: &str = "child-mcp-arg@example.test";
    const RETURNED: &str = "returned-mcp-canary@example.test";
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "success");
    let mut child = plan["agents"]["a"].clone();
    child["middleware"]["pii"] = json!(false);
    plan["agents"]["child_disabled"] = child;
    plan["agents"]["a"]["allowed_tools"] = json!(["subagent.child_disabled"]);
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    plan["middleware"] = json!({"pii":email_pii(),"context_budget":context(1500, 71)});
    let args = json!({"message":format!("synthetic request {SENT}")});
    let result = run_with_options(
        upstream,
        &plan,
        vec![
            tool(
                "mcp-child",
                "subagent_child_disabled",
                &json!({"prompt":"get fixture result"}),
            ),
            tool("child-mcp", "mcp_fake_echo", &args),
            text(&format!("child returns MCP result {RETURNED}"), 4, 2),
            text("parent finished", 4, 2),
        ],
        dir.path(),
        RunOptions {
            trace_filter: MCP_TRACE_FILTER,
            ..RunOptions::default()
        },
    );
    result.require_success();
    assert_eq!(result.requests.len(), 4);
    let received: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("mcp.jsonl")).unwrap())
            .unwrap();
    assert_eq!(received, args);
    assert!(tool_result(&result.requests[2], "child-mcp").contains(RETURNED));
    assert!(result.request_bodies[2].contains(SENT));

    assert_opted_out_mcp_handoff(&result, SENT, RETURNED);
}

#[cfg(unix)]
fn assert_opted_out_mcp_handoff(result: &Run, sent: &str, returned: &str) {
    let child_lifecycle = |kind: &str| {
        result
            .envelopes
            .iter()
            .position(|envelope| {
                let event = &envelope["event"];
                event["type"] == kind && event["child_agent"] == "child_disabled"
            })
            .unwrap()
    };
    let start = child_lifecycle("subagent_started");
    let end = child_lifecycle("subagent_completed");
    let attributable = &result.envelopes[start + 1..end];
    for (kind, excerpt, expected) in [
        ("mcp_tool_call_sent", "input_excerpt", sent),
        ("mcp_tool_call_completed", "output_excerpt", returned),
    ] {
        let child_event = attributable
            .iter()
            .map(|envelope| &envelope["event"])
            .find(|event| event["type"] == kind && event["call_id"] == "child-mcp")
            .unwrap();
        assert!(child_event[excerpt].as_str().unwrap().contains(expected));
    }
    let recorded = result.events("tool_call_recorded");
    let parent = recorded
        .iter()
        .find(|event| event["call_id"] == "mcp-child")
        .unwrap();
    let safe = "child returns MCP result [REDACTED:EMAIL]";
    let paired = tool_result(&result.requests[3], "mcp-child");
    assert!(paired.contains(safe));
    assert_eq!(parent["output_excerpt"], paired);
    for raw in [sent, returned] {
        for envelope in result.envelopes[..=start]
            .iter()
            .chain(&result.envelopes[end..])
        {
            assert!(!envelope.to_string().contains(raw), "{envelope}");
        }
        for index in [0, 3] {
            assert!(!result.request_bodies[index].contains(raw));
        }
        assert_parent_trace_after_child(&result.stderr, parent, raw);
    }
    assert_metadata_only_mcp_stderr(result);
    result.excludes(&[MCP_STDERR_SENTINEL, "server-stderr-canary@example.test"]);
}
