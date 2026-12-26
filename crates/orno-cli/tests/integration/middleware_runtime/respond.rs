//! Tool selection and structured output through `respond`.

use super::*;

#[test]
fn tool_selection_preserves_required_respond_and_legacy_dispatch_authority() {
    let mut denied = Vec::new();
    for selected in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["SetState"]);
        plan["agents"]["a"]["policy"]["allow_context_writes"] = json!(true);
        plan["agents"]["a"]["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
        if selected {
            plan["middleware"]["context_budget"] =
                json!({"window_tokens":1000,"completion_reserve":31,"tools":[]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool(
                    "state-call",
                    "SetState",
                    &json!({"key":"visible","value":true}),
                ),
                tool("produce-answer", "Respond", &json!({"answer":"done"})),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.output()["state"], json!({"visible":true}));
        assert_eq!(result.output()["json"], json!({"answer":"done"}));
        denied.push(unlisted_bash_failure(dir.path(), &mut plan));
        let names: Vec<_> = result.requests[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["function"]["name"].as_str().unwrap())
            .collect();
        assert!(names.contains(&"Respond"));
        assert_eq!(names.contains(&"SetState"), !selected);
    }
    assert_eq!(denied[0], denied[1]);
}

fn unlisted_bash_failure(cwd: &Path, plan: &mut Value) -> Value {
    let upstream = Upstream::start();
    plan["agents"]["a"]["base_url"] = json!(upstream.url);
    let marker = cwd.join("unexpected-effect");
    let denied = run(
        upstream,
        plan,
        vec![tool("unlisted-call", "Bash", &marker_command(&marker))],
        cwd,
    );
    assert!(
        !denied.status.success(),
        "unlisted tool terminates the call"
    );
    assert_eq!(denied.requests.len(), 1);
    assert!(!marker.exists());
    for envelope in &denied.envelopes {
        let tool_denial = envelope["event"]["type"] == "tool_denied"
            || envelope["event"]["failure"]["kind"] == "tool_denied";
        let v10 = V10_EVENTS.contains(&envelope["event"]["type"].as_str().unwrap());
        let expected = if tool_denial {
            9
        } else if v10 {
            10
        } else {
            7
        };
        assert_eq!(envelope["schema_version"], expected, "{envelope}");
    }
    assert_eq!(
        denied.events("tool_denied"),
        vec![&json!({
            "type":"tool_denied","run_id":denied.events("run_started")[0]["run_id"],
            "node_id":"a#1","tool_name":"Bash","reason":"tool is not listed in allowed_tools",
            "reason_code":"not_listed","terminal":true
        })]
    );
    let failure = &denied.events("node_finished")[0]["failure"];
    assert_eq!(
        failure,
        &json!({
            "kind":"tool_denied","tool_name":"Bash",
            "reason":"tool is not listed in allowed_tools","reason_code":"not_listed"
        })
    );
    failure.clone()
}

#[test]
fn nonempty_selection_advertises_only_selected_schema_and_respond() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["SetState", "WebFetch"]);
    let agent = &mut plan["agents"]["a"];
    agent["policy"]["allow_context_writes"] = json!(true);
    agent["output_schema"] = json!({"type":"object","required":["answer"],
        "properties":{"answer":{"type":"string"}}});
    plan["middleware"]["context_budget"] =
        json!({"window_tokens":1000,"completion_reserve":31,"tools":["WebFetch"]});
    let run = run(
        upstream,
        &plan,
        vec![tool("answer", "Respond", &json!({"answer":"done"}))],
        dir.path(),
    );
    run.require_success();
    assert_eq!(run.requests.len(), 1);
    let names: Vec<_> = run.requests[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["function"]["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["WebFetch", "Respond"]);
    assert_eq!(
        run.requests[0]["tools"][1]["function"]["parameters"],
        plan["agents"]["a"]["output_schema"]
    );
    assert_eq!(run.output()["json"], json!({"answer":"done"}));
}

#[test]
fn correction_is_fitted_and_final_respond_is_sanitized_then_revalidated() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, replies) = missing_respond_fixture(&upstream.url);
    plan["middleware"] = json!({"context_budget":context(1000, 47),"pii":email_pii()});
    let result = run(upstream, &plan, replies, dir.path());
    result.require_success();
    assert_eq!(result.requests.len(), 2);
    for request in &result.requests {
        assert_provider_cap(request, 47, 1000);
        assert_eq!(request["tools"][0]["function"]["name"], "Respond");
        assert_eq!(
            request["tools"][0]["function"]["parameters"],
            plan["agents"]["a"]["output_schema"]
        );
    }
    let answer = result.output()["json"]["answer"].as_str().unwrap();
    assert_eq!(answer, "[REDACTED:EMAIL]");
    let [start, response, correction_start, correction_response]: [&Value; 4] =
        result.llm_lifecycle().try_into().unwrap();
    for (start, response) in [(start, response), (correction_start, correction_response)] {
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(response["type"], "llm_response_received");
        for field in ["run_id", "node_id"] {
            assert_eq!(start[field], response[field]);
        }
        assert_eq!(start["run_id"], result.events("run_started")[0]["run_id"]);
        assert_eq!(start["node_id"], "a#1");
        assert_eq!(start["prompt_excerpt"], "Synthetic task [REDACTED:EMAIL]");
        assert_eq!(start["system_excerpt"], "Synthetic runtime fixture.");
    }
    assert_eq!(
        response["content_excerpt"],
        "text that needs correction [REDACTED:EMAIL]"
    );
    assert_eq!(correction_response["content_excerpt"], "");
    result.excludes(&[
        "safe@example.test",
        "output@example.test",
        "success-text@example.test",
    ]);
}

#[test]
fn privacy_sanitizes_generated_missing_respond_correction() {
    const MATCH: &str = "was not delivered";
    const INSTRUCTION: &str = "Call the `Respond` tool with your final answer.";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let (mut plan, replies) = missing_respond_fixture(&upstream.url);
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"missing_respond_instruction","kind":"regex","action":"redact","pattern":MATCH
            }]});
        }
        let result = run(upstream, &plan, replies, dir.path());
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert_eq!(
            result.output()["json"],
            json!({"answer":"output@example.test"})
        );
        assert!(!result.request_bodies[0].contains(MATCH));
        let wire = &result.request_bodies[1];
        assert_eq!(
            wire.contains(MATCH),
            !protect,
            "second HTTP request: {wire}"
        );
        assert!(wire.contains(INSTRUCTION));
        let correction = result.requests[1]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        assert_eq!(correction["role"], "user");
        let replacement = if protect { "[REDACTED:REGEX]" } else { MATCH };
        assert_eq!(
            correction["content"],
            format!("Your answer {replacement}. {INSTRUCTION}")
        );
        if protect {
            result.excludes(&[MATCH]);
        }
    }
}

#[test]
fn privacy_refuses_respond_invalidated_by_redaction() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, _) = missing_respond_fixture(&upstream.url);
    plan["middleware"]["pii"] = email_pii();
    plan["agents"]["a"]["output_schema"]["properties"]["answer"]["format"] = json!("email");
    plan["agents"]["a"]["output_schema"]["properties"]["answer"]["pattern"] = json!("@");
    let invalidated = run(
        upstream,
        &plan,
        vec![tool(
            "only-raw-valid",
            "Respond",
            &json!({"answer":"output@example.test"}),
        )],
        dir.path(),
    );
    assert_eq!(invalidated.requests.len(), 1);
    invalidated.excludes(&["output@example.test"]);
    invalidated.require_privacy_failure();
}

#[test]
fn privacy_sanitizes_synthesized_invalid_respond_feedback() {
    const MATCH: &str = "/answer: true";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["output_schema"] = json!({"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]});
        if protect {
            plan["middleware"]["context_budget"] = context(1000, 47);
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"correction_only","kind":"regex","action":"redact","pattern":MATCH
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("invalid-answer", "Respond", &json!({"answer":true})),
                tool("fixed-answer", "Respond", &json!({"answer":42})),
            ],
            dir.path(),
        );
        result.require_success();
        assert_eq!(result.requests.len(), 2);
        assert!(!result.requests[0].to_string().contains(MATCH));
        let feedback = tool_result(&result.requests[1], "invalid-answer");
        let recorded = result.events("tool_call_recorded");
        assert_eq!(recorded[0]["call_id"], "invalid-answer");
        assert_eq!(recorded[0]["output_excerpt"], feedback);
        assert!(feedback.starts_with("error: arguments do not match the output schema:"));
        assert!(feedback.ends_with("Call `Respond` again with corrected arguments."));
        assert_eq!(result.output()["json"], json!({"answer":42}));
        if protect {
            assert!(feedback.contains(r#"[REDACTED:REGEX] is not of type "integer""#));
            for request in &result.requests {
                assert_provider_cap(request, 47, 1000);
            }
            result.excludes(&[MATCH]);
        } else {
            assert!(feedback.contains(r#"/answer: true is not of type "integer""#));
        }
    }
}

#[test]
fn exhausted_respond_keeps_its_typed_failure_with_safe_diagnostics() {
    const RAW: &str = "/answer: true";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let (mut plan, _) = missing_respond_fixture(&upstream.url);
        plan["agents"]["a"]["output_schema"]["properties"]["answer"]["type"] = json!("integer");
        if protect {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"terminal_validation","kind":"regex","action":"redact","pattern":RAW
            }]});
        }
        let result = run(
            upstream,
            &plan,
            vec![
                text("missing the first Respond", 4, 2),
                text("missing the second Respond", 4, 2),
                tool("terminal-invalid", "Respond", &json!({"answer":true})),
            ],
            dir.path(),
        );
        assert!(!result.status.success());
        assert_eq!(result.requests.len(), 3);
        let node = &result.events("node_finished")[0]["failure"];
        assert_eq!(node["kind"], "output_schema_violation");
        let subject = if protect { "[REDACTED:REGEX]" } else { RAW };
        let expected = format!(r#"{subject} is not of type "integer""#);
        assert_eq!(node["errors"], json!([expected]));
        let propagated = &result.events("run_finished")[0]["error"];
        assert_eq!(propagated["kind"], "exception");
        assert!(propagated["message"].as_str().unwrap().contains(&expected));
        assert!(result.stderr.contains("run failed:"));
        assert!(result.stderr.contains(subject));
        if protect {
            result.excludes(&[RAW]);
        }
    }
}

#[test]
#[cfg(unix)]
fn correction_selects_respond_and_compresses_paired_tool_history() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = mcp_plan(&upstream.url, dir.path(), "repeat");
    plan["middleware"] = json!({
        "context_budget":{"window_tokens":1000,"completion_reserve":47,"tools":[]},
        "compression":{},"pii":email_pii()
    });
    plan["agents"]["a"]["output_schema"] =
        json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
    plan["agents"]["a"]["policy"]["max_parse_retries"] = json!(1);
    let result = run(
        upstream,
        &plan,
        vec![
            tool(
                "omitted-call",
                "mcp_fake_echo",
                &json!({"message":"collect evidence"}),
            ),
            text("ordinary answer correction-canary@example.test", 4, 2),
            tool(
                "respond-corrected",
                "Respond",
                &json!({"answer":"accepted"}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 3);
    let completed = result.events("mcp_tool_call_completed");
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["call_id"], "omitted-call");
    assert_eq!(completed[0]["ok"], true);
    assert_only_respond_advertised(&result.requests);
    let correction = &result.requests[2];
    assert_provider_cap(correction, 47, 1000);
    assert!(
        correction["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_str()
                        .unwrap()
                        .contains("Call the `Respond` tool")
            })
    );
    assert_eq!(
        tool_history_wire_order(correction),
        [("call", "omitted-call"), ("result", "omitted-call")]
    );
    let history = tool_result(correction, "omitted-call");
    assert_eq!(history.matches(MCP_HEARTBEAT).count(), 1);
    assert!(history.contains("89 identical lines"));
    assert!(history.contains(MCP_NOVEL_LINE));
    assert_eq!(result.output()["json"], json!({"answer":"accepted"}));
    result.excludes(&["correction-canary@example.test"]);
}
