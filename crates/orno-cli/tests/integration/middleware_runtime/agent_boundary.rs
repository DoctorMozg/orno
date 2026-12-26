//! Text that crosses from a tool or a child to its agent.

use super::*;

#[test]
fn agent_boundary_respond_retries_and_exhaustion_protect_instance_fields() {
    const PRIVATE: &str = "RESPOND_SYNTHETIC_ID";
    for protect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["output_schema"] = json!({
            "type":"object","properties":{"answer":{"type":"integer"}}
        });
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = field_pii("/answer/private_id", "redact");
        }
        let answer = json!({"answer":{"private_id":PRIVATE,"label":"safe answer sibling"}});
        let replies = ["invalid-first", "invalid-second", "invalid-last"]
            .map(|id| tool(id, "Respond", &answer));
        let result = run(upstream, &plan, replies.into(), dir.path());
        assert_eq!(result.requests.len(), 3);
        let failure = &result.events("node_finished")[0]["failure"];
        assert_eq!(failure["kind"], "output_schema_violation");
        let feedback = tool_result(&result.requests[1], "invalid-first");
        let args = result.requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|message| message["tool_calls"][0]["function"]["arguments"].as_str())
            .expect("retry retains the original tool-call pairing");
        let args: Value = serde_json::from_str(args).unwrap();
        assert_eq!(args["answer"]["label"], "safe answer sibling");
        assert_eq!(
            args["answer"]["private_id"],
            if protect { "[REDACTED:FIELD]" } else { PRIVATE }
        );
        assert!(feedback.contains("integer") || feedback.contains("/type"));
        assert!(failure["errors"][0].as_str().unwrap().contains("type"));
        if protect {
            result.excludes(&[PRIVATE]);
        } else {
            assert!(feedback.contains(PRIVATE));
            assert!(failure["errors"][0].as_str().unwrap().contains(PRIVATE));
        }
    }
}

#[test]
fn agent_boundary_respond_diagnoses_the_original_schema_violation() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &[]);
    plan["agents"]["a"]["middleware"]["pii"] = email_pii();
    plan["agents"]["a"]["output_schema"] = json!({
        "type":"object",
        "properties":{"contact":{"type":"string","pattern":"@"},"count":{"type":"integer"}}
    });
    let args = json!({"contact":"respond-fixture@example.test","count":"invalid count"});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("invalid-answer", "Respond", &args),
            tool(
                "fixed-answer",
                "Respond",
                &json!({"contact":"safe@","count":2}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    let retry = tool_result(&result.requests[1], "invalid-answer");
    assert!(retry.contains("#/properties/count/type"), "{retry}");
    assert!(!retry.contains("contact"), "{retry}");
    result.excludes(&["respond-fixture@example.test"]);
}

#[test]
#[cfg(unix)]
fn agent_boundary_mcp_protocol_error_protects_data_and_keeps_siblings() {
    const PRIVATE: &str = "RPC_SYNTHETIC_ID";
    for action in [None, Some("redact"), Some("block")] {
        let policy = action.map(|action| field_pii("/private_id", action));
        let (result, _) =
            excerpted_mcp_run_with_cap("protocol_error_fields", None, policy, false, 512);
        assert_eq!(result.requests.len(), 1);
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        assert_eq!(completed["call_id"], "mcp-call");
        assert_eq!(completed["ok"], false);
        let excerpt = completed["output_excerpt"].as_str().unwrap();
        if action == Some("block") {
            result.require_privacy_failure();
            assert_eq!(excerpt, "");
            result.excludes(&[PRIVATE, "safe RPC sibling"]);
        } else {
            assert_eq!(
                result.events("node_finished")[0]["failure"]["kind"],
                "executor_error"
            );
            if action.is_some() {
                assert_eq!(excerpt, "MCP server `fake` tool call `echo` failed");
                assert!(!result.stdout.contains("safe RPC sibling"));
                assert!(result.stderr.contains("safe RPC sibling"));
                assert!(result.stderr.contains("[REDACTED:FIELD]"));
                result.excludes(&[PRIVATE]);
            } else {
                assert_eq!(excerpt, "MCP server `fake` tool call `echo` failed");
                assert!(result.stderr.contains(PRIVATE));
                assert!(result.stderr.contains("safe RPC sibling"));
            }
        }
    }
}

fn run_typed_subagent_fixture(
    protect: bool,
    output_schema: Value,
    output_cap: Option<u32>,
    replies: Vec<Value>,
) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["subagent.child"]);
    let mut child = spec(&upstream.url, &[])["agents"]["a"].clone();
    child["middleware"]["pii"] = json!(false);
    child["output_schema"] = output_schema;
    plan["agents"]["child"] = child;
    plan["agents"]["a"]["policy"]["max_subagent_depth"] = json!(1);
    if let Some(cap) = output_cap {
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
    }
    if protect {
        plan["agents"]["a"]["middleware"]["pii"] = field_pii("/private_id", "redact");
    }
    run(upstream, &plan, replies, dir.path())
}

fn assert_typed_child_feedback(result: &Run, private_id: &str, capped: bool) {
    result.require_success();
    assert_eq!(result.requests.len(), 3);
    let feedback = tool_result(&result.requests[2], "parent-call");
    let full = json!({"private_id":private_id,"label":"safe child sibling"}).to_string();
    if capped {
        assert_eq!(feedback, format!("{}…", &full[..27]));
    } else {
        assert_eq!(feedback, full);
    }
    assert!(
        result
            .events("tool_call_recorded")
            .iter()
            .any(|event| { event["call_id"] == "parent-call" && event["output_excerpt"] == full })
    );
}

#[test]
fn agent_boundary_subagent_output_uses_parent_fields_before_parent_feedback() {
    const PRIVATE: &str = "CHILD_SYNTHETIC_ID";
    for (protect, constrained, capped) in [
        (false, true, false),
        (false, false, true),
        (true, false, false),
        (true, true, false),
        (true, false, true),
    ] {
        let mut schema = json!({
            "type":"object","properties":{"private_id":{"type":"string"},"label":{"type":"string"}},
            "required":["private_id","label"]
        });
        if constrained {
            schema["properties"]["private_id"]["pattern"] = json!("^CHILD_");
        }
        let answer = json!({"private_id":PRIVATE,"label":"safe child sibling"});
        let result = run_typed_subagent_fixture(
            protect,
            schema,
            capped.then_some(30),
            vec![
                tool(
                    "parent-call",
                    "subagent_child",
                    &json!({"prompt":"return fixture"}),
                ),
                tool("child-respond", "Respond", &answer),
                text("parent done", 4, 2),
            ],
        );
        let events = result.events("tool_call_recorded");
        assert!(
            events
                .iter()
                .any(|event| event["call_id"] == "child-respond")
        );
        if protect && (constrained || capped) {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 2);
            assert!(events.iter().all(|event| event["call_id"] != "parent-call"));
            assert_eq!(result.events("subagent_completed").len(), 1);
        } else {
            let expected = if protect { "[REDACTED:FIELD]" } else { PRIVATE };
            assert_typed_child_feedback(&result, expected, capped);
        }
        if protect {
            assert!(
                result
                    .requests
                    .iter()
                    .all(|request| !request.to_string().contains(PRIVATE))
            );
        }
    }
}

#[test]
fn agent_boundary_subagent_schema_failure_uses_safe_parent_metadata() {
    const PRIVATE: &str = "CHILD_INVALID_SYNTHETIC_ID";
    for protect in [false, true] {
        let schema = json!({
            "type":"object","properties":{"private_id":{"type":"integer"}},
            "required":["private_id"]
        });
        let args = json!({"private_id":PRIVATE});
        let result = run_typed_subagent_fixture(
            protect,
            schema,
            None,
            vec![
                tool(
                    "child-invalid",
                    "subagent_child",
                    &json!({"prompt":"return fixture"}),
                ),
                tool("invalid-1", "Respond", &args),
                tool("invalid-2", "Respond", &args),
                tool("invalid-3", "Respond", &args),
                text("parent done", 4, 2),
            ],
        );
        result.require_success();
        assert_eq!(result.requests.len(), 5);
        assert!(tool_result(&result.requests[2], "invalid-1").contains(PRIVATE));
        let failed = result.events("subagent_failed");
        assert_eq!(failed.len(), 1);
        let error = failed[0]["error"].as_str().unwrap();
        let feedback = tool_result(&result.requests[4], "child-invalid");
        assert!(feedback.contains(error));
        assert_eq!(error.contains(PRIVATE), !protect);
        assert!(error.contains("output_schema"));
    }
}

#[test]
fn agent_boundary_grep_protects_full_matching_line_before_clipping() {
    const PATH_PART: &str = "synthetic-root@example.test";
    const CHILD_DIR: &str = "subdirectory@example.test";
    const OVERSIZED: &str = "oversized-fixture@example.test";
    const LINE: &str = "split-search-canary@example.test";
    let separator = std::path::MAIN_SEPARATOR;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(PATH_PART);
    std::fs::create_dir(&root).unwrap();
    let prefix = format!("needle {}", "x".repeat(475));
    std::fs::write(
        root.join("fixture.txt"),
        format!("{prefix} {LINE}\nneedle safe sibling\n"),
    )
    .unwrap();
    std::fs::create_dir(root.join(CHILD_DIR)).unwrap();
    std::fs::write(
        root.join(CHILD_DIR).join("child.txt"),
        "needle nested sibling\n",
    )
    .unwrap();
    std::fs::File::create(root.join(OVERSIZED))
        .unwrap()
        .set_len(11 * 1024 * 1024)
        .unwrap();

    for protect in [false, true] {
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &["Grep"]);
        plan["agents"]["a"]["policy"]["roots"] = json!([root]);
        if protect {
            plan["agents"]["a"]["middleware"]["pii"] = email_pii();
        }
        let result = run(
            upstream,
            &plan,
            vec![
                tool("grep-fixture", "Grep", &json!({"pattern":"needle"})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        result.require_success();
        let feedback = tool_result(&result.requests[1], "grep-fixture");
        assert!(feedback.contains("fixture.txt:2:needle safe sibling"));
        if protect {
            assert!(feedback.starts_with(&format!("fixture.txt:1:{prefix} [REDACTED:EMAIL]")));
            assert!(feedback.contains(&format!(
                "[REDACTED:EMAIL]{separator}child.txt:1:needle nested sibling"
            )));
            result.excludes(&[PATH_PART, CHILD_DIR, OVERSIZED, "split-search-"]);
        } else {
            assert!(feedback.starts_with(&format!("fixture.txt:1:{prefix} split-search-")));
            assert!(feedback.contains("[line truncated]"));
            assert!(feedback.contains(&format!(
                "{CHILD_DIR}{separator}child.txt:1:needle nested sibling"
            )));
            assert!(result.stderr.contains(PATH_PART));
            assert!(result.stderr.contains(OVERSIZED));
        }
    }
}
