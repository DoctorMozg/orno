//! Secrets registered after a reply was built.

use super::*;

#[tokio::test]
async fn sdk_reply_rechecks_protected_fields_after_settlement() {
    let late_token = "tok-ABC123";
    let settled = json!({"text": "safe", "state": {}, "finish_reason": late_token});
    let reply = reply_after_registration(settled, None, &[late_token]).await;
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
    assert!(reply["value"]["message"].is_string());
    assert_eq!(reply["value"]["node_id"], "helper#1");
}

#[tokio::test]
async fn sdk_reply_redacts_editable_transcript_content_after_settlement() {
    let late_token = "tok-ABC123";
    let settled = json!({
        "text": "safe", "state": {},
        "transcript": [{"role": "user", "content": format!("Use {late_token}")}],
    });
    let reply = reply_after_registration(settled, None, &[late_token]).await;
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"]["text"], "safe");
    assert_eq!(
        reply["value"]["transcript"],
        json!([{"role": "user", "content": "Use ***"}])
    );
}

#[tokio::test]
async fn sdk_reply_rejects_a_late_secret_in_transcript_identity() {
    let late_token = "tok-ABC123";
    let settled = json!({
        "text": "safe", "state": {},
        "transcript": [
            {"role": "tool_calls",
                "calls": [{"call_id": late_token, "fn_name": "Read", "fn_arguments": {}}]},
            {"role": "tool_result", "call_id": late_token, "content": "safe"},
        ],
    });
    let reply = reply_after_registration(settled, None, &[late_token]).await;
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
    assert_eq!(reply["value"]["node_id"], "helper#1");
}

#[tokio::test]
async fn sdk_reply_drops_signed_reasoning_with_late_secret() {
    let late_token = "tok-ABC123";
    let call = json!({"call_id": "call-17", "fn_name": "Read", "fn_arguments": {}});
    let safe_turn = json!({
        "role": "tool_calls", "calls": [call],
        "reasoning": [{"type": "text", "text": "clean reasoning"},
            {"type": "signature", "signature": "clean signature"}],
    });
    let mut unsafe_turn = safe_turn.clone();
    unsafe_turn["reasoning"][0]["text"] = json!(late_token);
    let settled = json!({
        "text": "safe", "state": {}, "transcript": [safe_turn, unsafe_turn],
    });
    let reply = reply_after_registration(settled, None, &[late_token]).await;
    assert_eq!(reply["ok"], true);
    assert_eq!(
        reply["value"]["transcript"],
        json!([safe_turn, {"role": "tool_calls", "calls": [call]}])
    );
}

#[tokio::test]
async fn sdk_reply_rechecks_the_output_schema_after_settlement() {
    let late_token = "tok-ABC123";
    let schema = json!({
        "type": "object",
        "required": ["answer"],
        "properties": {"answer": {"const": late_token}},
    });
    let settled = json!({"text": "safe", "state": {}, "json": {"answer": late_token}});
    assert!(valid_output_schema(&schema, &settled["json"]));
    let reply = reply_after_registration(settled, Some(schema), &[late_token]).await;
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
}

#[tokio::test]
async fn sdk_reply_preserves_equivalent_structured_text_after_registration() {
    let schema = json!({"type": "object", "required": ["answer"]});
    let answer = json!({"answer": "clean"});
    let settled = json!({"text": answer.to_string(), "state": {}, "json": answer});
    let cases = [
        (r#""answer":"#, answer.clone()),
        (r#"\"answer\":"#, answer.clone()),
        (r#"clean""#, answer),
        ("clean", json!({"answer": "***"})),
    ];
    for (late_token, admitted) in cases {
        let reply =
            reply_after_registration(settled.clone(), Some(schema.clone()), &[late_token]).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["json"], admitted);
        let text = reply["value"]["text"].as_str().expect("structured text");
        assert!(!text.contains(late_token));
        assert_eq!(
            serde_json::from_str::<Value>(text).expect("valid structured text"),
            admitted
        );
    }
}

#[test]
fn sdk_reply_keeps_clean_command_output_within_fifo_after_wire_repair() {
    command_output_within_fifo(&[r#"true,"type""#], &"x".repeat(1500));
}

#[test]
fn sdk_reply_finds_an_alternate_scalar_within_fifo() {
    command_output_within_fifo(&[r#"fixturetail""#, r"\u0066ixture"], "fixturetail");
}

#[test]
fn sdk_reply_uses_a_single_edit_for_overlapping_matches_within_fifo() {
    command_output_within_fifo(&[r#""x***"#, r#"***y""#], "x***y");
}

fn command_output_within_fifo(late_tokens: &[&str], stdout: &str) {
    let redactor = Redactor::default();
    for token in late_tokens {
        redactor.register(token);
    }
    let captured = CapturedFrames::default();
    let value = json!({"ok": true, "stdout": stdout, "stderr": "y".repeat(1500)});
    let canonical =
        serde_json::to_string(&EngineFrame::reply(fixture_id(41), true, &value)).unwrap();
    assert!(late_tokens.iter().any(|token| canonical.contains(token)));
    // Allow the newline and one alternate scalar escape above the compact reply size.
    let out = SdkOut::new(captured.clone(), canonical.len() + 6).expect("start writer");
    let mut in_flight = InFlight::default();
    in_flight.calls.insert(
        fixture_id(41),
        PendingCall {
            kind: HostKind::Cmd,
            node_id: Arc::from("fixture#1"),
            structured_reply: None,
            agent: None,
        },
    );
    in_flight
        .queue_reply(
            &out,
            &redactor,
            ExternalReply {
                id: fixture_id(41),
                ok: true,
                value: value.clone(),
            },
        )
        .expect("command reply");
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);
    let bytes = captured.0.lock().unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(!late_tokens.iter().any(|token| wire.contains(token)));
    let reply: Value = serde_json::from_str(wire).expect("single reply");
    assert_eq!(
        reply,
        json!({"type": "reply", "id": 41, "ok": true, "value": value})
    );
}

#[tokio::test]
async fn sdk_reply_can_redact_late_text_with_a_null_output_schema() {
    let late_token = "tok-ABC123";
    let settled = json!({"text": late_token, "state": {}});
    let reply = reply_after_registration(settled, Some(Value::Null), &[late_token]).await;
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"], json!({"text": "***", "state": {}}));
}

#[tokio::test]
async fn sdk_reply_repairs_marker_collisions_with_different_escapes_in_one_frame() {
    let canaries = [r#"*"}"#, r#"*"]"#, r#"\u002A"}"#, r#"\u002a"]"#];
    let settled = json!({
        "text": "safe", "state": {},
        "json": {"left": {"part": "***"}, "right": ["***"]},
    });
    let reply = reply_after_registration(settled.clone(), None, &canaries).await;
    assert_eq!(reply["id"], 41);
    assert_eq!(reply["ok"], true);
    assert_eq!(reply["value"], settled);
}

#[tokio::test]
async fn sdk_late_structured_reply_uses_resolved_agent_policy() {
    let secret = "fixture-register-late";
    let settled = json!({
        "text": "rebuild from structured output",
        "state": {},
        "json": {"protected": "[REDACTED:FIELD]", "other": secret},
    });
    let schema = json!({"type": "object", "properties": {
        "protected": {"type": "string"}, "other": {"type": "string"}
    }, "required": ["protected", "other"]});
    let defaults = json!({"pii": {"fields": [
        {"id": "forbid-other", "pointer": "/json/other", "action": "block"}
    ]}});
    let override_ = json!({"pii": {"fields": [
        {"id": "mask-protected", "pointer": "/json/protected", "action": "redact"}
    ]}});
    for (agent_policy, succeeds) in [
        (override_.clone(), true),
        (json!({}), false),
        (json!({"pii": false}), true),
    ] {
        let reply = policy_reply_after_registration(
            settled.clone(),
            Some(schema.clone()),
            &defaults,
            &agent_policy,
            &[secret],
        )
        .await;
        assert_eq!(reply["ok"], succeeds, "{reply}");
        if succeeds {
            let text = reply["value"]["text"].as_str().unwrap();
            let parsed: Value = serde_json::from_str(text).unwrap();
            assert_eq!(reply["value"]["json"], parsed);
            assert_eq!(
                parsed,
                json!({"protected": "[REDACTED:FIELD]", "other": "***"})
            );
        } else {
            assert_eq!(reply["value"]["kind"], "privacy_blocked");
        }
    }

    let mut strict_schema = schema;
    strict_schema["properties"]["other"]["const"] = json!(secret);
    let reply = policy_reply_after_registration(
        settled,
        Some(strict_schema),
        &defaults,
        &override_,
        &[secret],
    )
    .await;
    assert_eq!(reply["ok"], false);
    assert_eq!(reply["value"]["kind"], "privacy_blocked");
}

async fn reply_after_registration(
    settled: Value,
    schema: Option<Value>,
    late_tokens: &[&str],
) -> Value {
    policy_reply_after_registration(settled, schema, &json!({}), &json!({}), late_tokens).await
}

async fn policy_reply_after_registration(
    mut settled: Value,
    schema: Option<Value>,
    defaults: &Value,
    agent_policy: &Value,
    late_tokens: &[&str],
) -> Value {
    use orno_core::middleware::{ResolvedMiddleware, privacy::Boundary};

    let frames = NotifyingFrames::default();
    let out = SdkOut::new(frames.clone(), 4096).expect("start writer");
    let (mut session, requests) = session_with_output(out.clone());
    session.set_structured_replies(
        &reply_fixture_plan(schema, defaults, agent_policy),
        RunnerConfig::default().max_output_bytes,
    );
    let redactor = Arc::new(Redactor::default());
    let request = serde_json::from_value(json!({
        "type": "call", "id": 41, "kind": "agent", "name": "helper",
        "payload": {"prompt": "hello"},
    }))
    .expect("agent call");
    requests.try_send(Ok(request)).expect("queue call");

    let (mut script, handle) = start_bridge(session, &redactor);
    let call = next_call(&mut script).await;
    let boundary = Boundary::Structured {
        protected: &["/usage", "/finish_reason"],
        is_valid: &|value| value.get("text").is_some() && value.get("state").is_some(),
    };
    assert!(redactor.protect_json(&mut settled, &ResolvedMiddleware::default(), boundary));
    call.resolve(&settled);
    for token in late_tokens {
        redactor.register(token);
    }

    {
        let ended = std::pin::pin!(script.next());
        beside(ended, "the bridge", frames.wait_for_reply_ids(&[41])).await;
    }
    requests
        .try_send(Ok(Incoming::Finish { output: None }))
        .expect("queue finish");
    let output = bridge_result(script, handle).await;
    assert!(output.expect("bridge finished").is_none());
    assert_eq!(out.shutdown(), sdk_out::Drain::Clean);

    let bytes = frames.captured.0.lock().unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(
        !late_tokens.iter().any(|token| wire.contains(token)),
        "stale protected field reached stdout"
    );
    let reply = wire
        .strip_prefix(std::str::from_utf8(STARTED_LINE).unwrap())
        .expect("the started frame comes first");
    let reply: Value = serde_json::from_str(reply).expect("single reply");
    assert_eq!(reply["type"], "reply");
    reply
}

#[test]
fn sdk_privacy_fallback_keeps_a_safe_core_failure_identity() {
    let captured = CapturedFrames::default();
    let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
    let redactor = Arc::new(Redactor::default());
    let mut in_flight = InFlight::default();
    in_flight
        .calls
        .insert(fixture_id(41), prepare_test_agent(&out, &redactor, false));
    redactor.register("cancelled");
    in_flight
        .queue_reply(
            &out,
            &redactor,
            ExternalReply {
                id: fixture_id(41),
                ok: false,
                value: json!({
                    "kind": "cancelled", "reason": "host decision", "message": "host decision",
                    "node_id": "privacy-refusal:41",
                }),
            },
        )
        .expect("reply");
    let frames = drain_captured_frames(&out, &captured);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0]["value"]["kind"], "privacy_blocked");
    assert_eq!(frames[0]["value"]["node_id"], "privacy-refusal:41");
}
