use std::sync::Arc;

use serde_json::{Value, json};

use super::{CompressionSettings, apply};
use crate::llm::{LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall};

fn result(call_id: &str, content: String) -> OrnoChatMessage {
    OrnoChatMessage::tool_result(call_id, content)
}

fn request(messages: Vec<OrnoChatMessage>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt("offline", "test-model", "Keep the task verbatim");
    request.system = Some(Arc::from("Keep the instructions verbatim"));
    request.messages = Arc::new(messages);
    request
}

fn compress(content: &str) -> String {
    let mut request = request(vec![result("call", content.into())]);
    apply(&mut request, CompressionSettings {}, 0, |_| false);
    let OrnoChatMessage::ToolResult { content, .. } = &request.messages[0] else {
        panic!("expected paired tool result");
    };
    content.clone()
}

#[test]
fn collapses_exact_log_runs_in_place_and_keeps_diagnostics() {
    let info = "INFO scheduler checked worker availability\r\n";
    let error = "ERROR worker failed at src/worker.rs:72:3\r\n";
    let location = "INFO dispatch detail src/dispatch.rs:77:4\r\n";
    let original = format!(
        "{}{error}{error}{}{}{location}{location}INFO unique tail",
        info.repeat(4),
        info.repeat(3),
        "INFO next step scheduled for the processing queue\r\n".repeat(2),
    );
    let compressed = compress(&original);
    assert_eq!(
        compressed,
        format!(
            "{info}[orno: omitted 3 identical lines]\r\n{error}{error}{info}\
                 [orno: omitted 2 identical lines]\r\n\
                 INFO next step scheduled for the processing queue\r\n\
                 [orno: omitted 1 identical lines]\r\n{location}{location}INFO unique tail"
        )
    );
}

#[test]
fn collapses_json_runs_with_counts_and_keeps_ordered_evidence() {
    let item = json!({"message": "worker processed another synthetic heartbeat for the scheduler"});
    let error = json!({"status": "error", "location": "src/worker.rs:72"});
    let source = json!({"file": "runner.rs", "line": 72, "message": "scheduler branch checkpoint"});
    let distinct = json!({"message": "worker advanced to phase two"});
    let data = json!([
        item, item, item, error, error, source, source, distinct, item, distinct, item
    ]);
    let original = serde_json::to_string_pretty(&data).unwrap();
    let compressed = compress(&original);
    let actual: Value = serde_json::from_str(&compressed).unwrap();
    assert_eq!(
        actual,
        json!([
            item, {"_orno_omitted_repeats": 2}, error, error, source, source, distinct, item,
            distinct, item
        ])
    );
    assert!(compressed.len() < original.len());
    assert_eq!(compress(&compressed), compressed);
}

#[test]
fn keeps_malformed_ambiguous_and_non_log_payloads_verbatim() {
    let info = "INFO this repeated entry should stay in malformed JSON\n";
    let duplicate_key =
        r#"{"id":1,"id":2,"text":"duplicate keys must stay visible in the payload"}"#;
    let unequal = [
        r#"{"status":"active","message":"a record with extended synthetic context"}"#,
        r#"{"message":"a record with extended synthetic context","status":"active"}"#,
    ];
    for original in [
        format!("[\n{}]", info.repeat(8)),
        format!("{{\n{}", info.repeat(8)),
        format!("[{duplicate_key},{duplicate_key}]"),
        format!("[{},{}]", unequal[0], unequal[1]),
        "untagged evidence from an unknown format\n".repeat(8),
        format!("[orno: omitted synthetic marker]\n{}", info.repeat(8)),
    ] {
        assert_eq!(compress(&original), original);
    }
}

#[test]
fn keeps_structured_text_with_log_shaped_lines() {
    let line = "  INFO production scheduler checked worker availability\n";
    let yaml = format!("description: |\n{}", line.repeat(4));
    assert_eq!(compress(&yaml), yaml);
    let mapping = "INFO next checkpoint: waiting for available worker capacity\n".repeat(4);
    assert_eq!(compress(&mapping), mapping);
}

#[test]
fn preserves_log_shaped_file_reads() {
    let text = "INFO production scheduler checked worker availability\n".repeat(4);
    let mut request = request(vec![
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: "read".into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "fixture.txt"}),
            }],
            Vec::new(),
        ),
        result("read", text.clone()),
    ]);
    assert_eq!(
        apply(&mut request, CompressionSettings {}, 1, |name| {
            use crate::tool::{ReadHandler, ToolHandler};
            let handler = ReadHandler;
            name == handler.name() && handler.skip_output_compression()
        }),
        0
    );
    let OrnoChatMessage::ToolResult { content, .. } = &request.messages[1] else {
        panic!("expected paired file result");
    };
    assert_eq!(*content, text);
}

#[test]
fn keeps_repeated_numeric_and_structured_failure_signals() {
    let message = "Service unavailable while contacting upstream";
    for diagnostic in [
        json!({"message": message, "status": 503}),
        json!({"message": message, "statusCode": 503}),
        json!({"message": message, "status": 503.0}),
        json!({"message": message, "response": {"http_status": "429"}}),
        json!({"message": "HTTP 503 Service unavailable while contacting upstream"}),
        json!({"message": "Upstream reported status=503 while allocating worker capacity"}),
        json!({"message": "worker stopped during the scheduler checkpoint", "exit_status": 17}),
        json!({"message": "worker stopped during the scheduler checkpoint", "returncode": 17}),
        json!({"message": "Worker completed with exit status 17 after the scheduler checkpoint"}),
        json!({"message": "Worker completed with return code 17 after the scheduler checkpoint"}),
        json!({"message": "queue dropped", "severity": "critical"}),
    ] {
        let data = vec![diagnostic; 4];
        let original = serde_json::to_string(&data).unwrap();
        assert_eq!(compress(&original), original);
    }
    for label in ["HTTP 503", "HTTP status=503", "response status [503]"] {
        let http_log =
            format!("INFO {label} Service unavailable while contacting upstream\n").repeat(4);
        assert_eq!(compress(&http_log), http_log);
    }
    for label in ["exit status 17", "return code 17", "exit_status=17"] {
        let log = format!("INFO Worker completed with {label} after the scheduler checkpoint\n")
            .repeat(4);
        assert_eq!(compress(&log), log);
    }
}

#[test]
fn keeps_explicit_nonzero_status_in_paired_tool_results() {
    for message in [
        "Worker completed with return status 17 after the scheduler checkpoint",
        "Worker completed with exit  status 17 after the scheduler checkpoint",
        "Worker exited with status 17 after the scheduler checkpoint",
        "The observed status was -17 after the scheduler checkpoint",
    ] {
        for payload in [
            format!("INFO {message}\n").repeat(4),
            json!(vec![json!({"message": message}); 4]).to_string(),
        ] {
            let mut request = request(vec![
                OrnoChatMessage::tool_calls(
                    vec![OrnoChatToolCall {
                        call_id: "status".into(),
                        fn_name: "mcp_fixture_status".into(),
                        fn_arguments: json!({}),
                    }],
                    Vec::new(),
                ),
                result("status", payload),
            ]);
            let original = serde_json::to_vec(&request).unwrap();
            assert_eq!(
                apply(&mut request, CompressionSettings {}, 0, |_| false),
                0,
                "{message}"
            );
            assert_eq!(serde_json::to_vec(&request).unwrap(), original);
        }
    }
}

#[test]
fn keeps_delimited_tool_exports_verbatim() {
    for separator in [
        ',', ':', ';', '\t', '|', '\u{001c}', '\u{001d}', '\u{001e}', '\u{001f}', '\u{0085}',
        '\u{2028}', '\u{2029}',
    ] {
        let rows = format!("INFO worker availability{separator}waiting for allocated capacity\n")
            .repeat(4);
        let mut request = request(vec![
            OrnoChatMessage::tool_calls(
                vec![OrnoChatToolCall {
                    call_id: "export".into(),
                    fn_name: "mcp_fixture_export".into(),
                    fn_arguments: json!({}),
                }],
                Vec::new(),
            ),
            result("export", rows),
        ]);
        let original = serde_json::to_vec(&request).unwrap();
        assert_eq!(apply(&mut request, CompressionSettings {}, 0, |_| false), 0);
        assert_eq!(serde_json::to_vec(&request).unwrap(), original);
    }
}

#[test]
fn keeps_unique_and_alternating_lines_and_whole_diffs() {
    let first = "INFO first phase report is unique\n";
    let second = "INFO second phase report is distinct\n";
    let alternating = format!("{first}{second}").repeat(5);
    assert_eq!(compress(&alternating), alternating);
    let context = format!(" {second}").repeat(3);
    let diff = format!(
        "diff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n\
             @@ -1,2 +1,4 @@\n-old\n+new\n {first}{context}",
    );
    assert_eq!(compress(&diff), diff);
}

#[test]
fn requires_strict_byte_gain_and_no_estimated_input_growth() {
    let shorter_than_marker = "INFO x\n".repeat(3);
    assert_eq!(compress(&shorter_than_marker), shorter_than_marker);
    let barely_smaller_in_bytes = "INFO 漢字漢字漢字\n".repeat(3);
    assert_eq!(compress(&barely_smaller_in_bytes), barely_smaller_in_bytes);
    let enough_unicode = "INFO 健康確認 worker availability ✅\n".repeat(8);
    let compressed = compress(&enough_unicode);
    assert_eq!(
        compressed,
        "INFO 健康確認 worker availability ✅\n[orno: omitted 7 identical lines]\n"
    );
    assert_eq!(compress(&enough_unicode), compressed);
    assert_eq!(compress(&compressed), compressed);
}

#[test]
fn keeps_json_if_omission_escaping_grows_the_serialized_payload() {
    let item = "[1234567890,1234567890,1234]";
    let original = format!("[{item},{item}]");
    let replacement = format!(r#"[{item},{{"_orno_omitted_repeats":1}}]"#);
    assert!(replacement.len() < original.len());
    assert!(
        serde_json::to_vec(&replacement).unwrap().len()
            > serde_json::to_vec(&original).unwrap().len()
    );
    assert_eq!(compress(&original), original);
}

#[test]
fn only_changes_unprotected_tool_content_and_shrinks_complete_request() {
    let repetitive = "INFO scheduler checked worker availability\n".repeat(6);
    let calls = |id: &str| {
        OrnoChatMessage::tool_calls(
            vec![OrnoChatToolCall {
                call_id: id.into(),
                fn_name: "SyntheticTool".into(),
                fn_arguments: json!({"selector": "preserve"}),
            }],
            Vec::new(),
        )
    };
    let original = request(vec![
        calls("cached"),
        result("cached", repetitive.clone()),
        OrnoChatMessage::user(repetitive.clone()),
        OrnoChatMessage::assistant(repetitive.clone()),
        calls("fresh"),
        result("fresh", repetitive.clone()),
    ])
    .with_tools(vec![OrnoChatTool {
        name: "SyntheticTool".into(),
        description: "fixture".into(),
        schema: json!({"type": "object"}),
    }]);
    let original_wire = serde_json::to_vec(&original).unwrap();
    let mut candidate = original.clone();
    assert_eq!(
        apply(&mut candidate, CompressionSettings {}, 2, |_| false),
        1
    );
    let candidate_wire = serde_json::to_vec(&candidate).unwrap();
    assert!(candidate_wire.len() < original_wire.len());
    let mut candidate_value = serde_json::to_value(&candidate).unwrap();
    assert_eq!(candidate_value["messages"][5]["role"], "tool_result");
    assert_eq!(candidate_value["messages"][5]["call_id"], "fresh");
    assert_eq!(
        candidate_value["messages"][5]["content"],
        "INFO scheduler checked worker availability\n[orno: omitted 5 identical lines]\n"
    );
    candidate_value["messages"][5]["content"] = json!(repetitive);
    assert_eq!(
        candidate_value,
        serde_json::from_slice::<Value>(&original_wire).unwrap()
    );
    assert_eq!(serde_json::to_vec(&original).unwrap(), original_wire);

    let mut protected = original.clone();
    assert_eq!(
        apply(&mut protected, CompressionSettings {}, usize::MAX, |_| {
            false
        }),
        0
    );
    assert!(Arc::ptr_eq(&protected.messages, &original.messages));
}
