//! Tool errors with a prefix, and their size cap.

use super::*;

#[test]
fn mcp_tool_feedback_refuses_shape_changing_prefix_redaction() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_prefixed_json","kind":"regex","action":"redact",
            "pattern":r"\Aerror: \{"
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_error", None, Some(pii), false, 512);
    result.require_privacy_failure();
    assert_eq!(result.requests.len(), 1);
    assert!(result.events("tool_call_recorded").is_empty());

    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    assert_eq!(completed["call_id"], "mcp-call");
    assert_eq!(completed["ok"], false);
    let safe: Value = serde_json::from_str(completed["output_excerpt"].as_str().unwrap()).unwrap();
    assert_eq!(
        safe,
        json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"})
    );
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
fn mcp_tool_feedback_keeps_json_when_only_the_prefix_is_redacted() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_error_prefix","kind":"regex","action":"redact","pattern":r"\Aerror: "
        }]
    });
    let (result, _) =
        excerpted_mcp_run_with_cap("field_compact_error", None, Some(pii), false, 512);
    result.require_success();
    let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    let safe = completed["output_excerpt"].as_str().unwrap();
    let expected = format!("[REDACTED:REGEX]{safe}");
    assert_eq!(recorded["output_excerpt"], expected);
    assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
    let json: Value = serde_json::from_str(safe).unwrap();
    assert_eq!(json["private_id"], "[REDACTED:FIELD]");
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
fn mcp_tool_feedback_keeps_json_when_prefix_and_prose_are_redacted() {
    let pii = json!({
        "fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}],
        "recognizers":[{
            "id":"fixture_error_prose","kind":"regex","action":"redact","pattern":r"\Aerror: plain"
        }]
    });
    let (result, _) = excerpted_mcp_run_with_cap("field_json_error", None, Some(pii), false, 512);
    result.require_success();
    let [recorded]: [&Value; 1] = result.events("tool_call_recorded").try_into().unwrap();
    let feedback = tool_result(&result.requests[1], "mcp-call");
    assert_eq!(recorded["output_excerpt"], feedback);
    let body = feedback
        .strip_prefix("[REDACTED:REGEX] neighbor\n")
        .unwrap();
    let document: Value = serde_json::from_str(body).unwrap();
    assert_eq!(document["label"], "text neighbor");
    assert_eq!(document["private_id"], "[REDACTED:FIELD]");
    result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
}

#[test]
fn mcp_tool_feedback_cap_preserves_complete_json_or_refuses() {
    let expected = json!({"label":"text neighbor","private_id":"[REDACTED:FIELD]"});
    let exact_cap = format!("error: {expected}").len();
    for (cap, fits) in [(exact_cap, true), (exact_cap - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "field_compact_error");
        plan["agents"]["a"]["middleware"]["pii"] =
            json!({"fields":[{"id":"fixture_reply_id","pointer":"/private_id","action":"redact"}]});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 512,
                ..RunOptions::default()
            },
        );
        let [completed]: [&Value; 1] = result.events("mcp_tool_call_completed").try_into().unwrap();
        let output: Value =
            serde_json::from_str(completed["output_excerpt"].as_str().unwrap()).unwrap();
        assert_eq!(output, expected);
        if fits {
            result.require_success();
            let feedback = tool_result(&result.requests[1], "mcp-call");
            assert_eq!(feedback.len(), cap);
            let doc: Value =
                serde_json::from_str(feedback.strip_prefix("error: ").unwrap()).unwrap();
            assert_eq!(doc, expected);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                feedback
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
        result.excludes(&["MCP_SYNTHETIC_TEXT_ID"]);
    }
}

#[test]
fn mcp_tool_feedback_cap_checks_scalar_after_prefix_redaction() {
    let scalar = r#""fixture scalar payload for exact cap""#;
    let expected = format!("[REDACTED:REGEX]or: {scalar}");
    for (cap, fits) in [(expected.len(), true), (expected.len() - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), "field_scalar_error");
        plan["agents"]["a"]["middleware"]["pii"] = json!({"recognizers":[{
            "id":"fixture_scalar_prefix","kind":"regex","action":"redact","pattern":r"\Aerr"
        }]});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run_with_options(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
            RunOptions {
                excerpt_bytes: 512,
                ..RunOptions::default()
            },
        );
        assert_eq!(
            result.events("mcp_tool_call_completed")[0]["output_excerpt"],
            scalar
        );
        if fits {
            result.require_success();
            assert_eq!(tool_result(&result.requests[1], "mcp-call"), expected);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                expected
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
    }
}

#[test]
fn mcp_tool_feedback_cap_cannot_change_a_numeric_reply() {
    assert_mcp_numeric_feedback("field_numeric_scalar", "123", "123");
}

#[test]
fn mcp_tool_feedback_cap_preserves_exact_decimal() {
    let decimal = "9007199254740993.0";
    assert_mcp_numeric_feedback("field_decimal_scalar", decimal, decimal);
}

#[test]
fn mcp_tool_feedback_cap_checks_an_already_prefixed_error() {
    assert_mcp_numeric_feedback(
        "field_prefixed_numeric_error",
        "error: 123",
        "error: error: 123",
    );
}

fn assert_mcp_numeric_feedback(mode: &str, completion: &str, feedback: &str) {
    for (cap, fits) in [(feedback.len(), true), (feedback.len() - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = mcp_plan(&upstream.url, dir.path(), mode);
        plan["agents"]["a"]["middleware"]["pii"] = json!({});
        plan["agents"]["a"]["policy"]["max_tool_output_bytes"] = json!(cap);
        let result = run(
            upstream,
            &plan,
            vec![
                tool("mcp-call", "mcp_fake_echo", &json!({"message":"fixture"})),
                text("done", 4, 2),
            ],
            dir.path(),
        );
        assert_eq!(
            result.events("mcp_tool_call_completed")[0]["output_excerpt"],
            completion
        );
        if fits {
            result.require_success();
            assert_eq!(tool_result(&result.requests[1], "mcp-call"), feedback);
            assert_eq!(
                result.events("tool_call_recorded")[0]["output_excerpt"],
                feedback
            );
        } else {
            result.require_privacy_failure();
            assert_eq!(result.requests.len(), 1);
            assert!(result.events("tool_call_recorded").is_empty());
        }
    }
}
