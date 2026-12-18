//! Deterministic compression of repetitive model-facing tool results.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::llm::{LlmRequest, OrnoChatMessage};
use crate::util::json_bytes::byte_len;

/// Opt in to deterministic compression of eligible tool results.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CompressionSettings {}

const JSON_OMISSION_KEY: &str = "_orno_omitted_repeats";
const LOG_OMISSION_PREFIX: &str = "[orno: omitted ";

#[cfg(test)]
pub(crate) fn apply(
    request: &mut LlmRequest,
    _settings: CompressionSettings,
    protected_prefix_len: usize,
    skip_output_compression: impl Fn(&str) -> bool,
) -> usize {
    apply_to_history(request, protected_prefix_len, 0, |name, _| {
        skip_output_compression(name)
    })
}

/// Compress eligible tool results without changing the prefix reserved for prompt caching.
pub(crate) fn apply_to_history(
    request: &mut LlmRequest,
    protected_prefix_len: usize,
    seeded_prefix_len: usize,
    skip_output_compression: impl Fn(&str, bool) -> bool,
) -> usize {
    let mut verbatim = HashSet::new();
    let mut changed = 0;
    for index in 0..request.messages.len() {
        let (call_id, content) = match &request.messages[index] {
            OrnoChatMessage::ToolCalls { calls, .. } => {
                verbatim.clear();
                verbatim.extend(
                    calls
                        .iter()
                        .filter(|call| {
                            skip_output_compression(&call.fn_name, index < seeded_prefix_len)
                        })
                        .map(|call| call.call_id.clone()),
                );
                continue;
            },
            OrnoChatMessage::ToolResult {
                call_id, content, ..
            } => (call_id, content),
            _ => continue,
        };
        if index < protected_prefix_len || verbatim.contains(call_id) {
            continue;
        }
        let Some(replacement) = compress_payload(content) else {
            continue;
        };
        if let OrnoChatMessage::ToolResult { content, .. } =
            &mut Arc::make_mut(&mut request.messages)[index]
        {
            *content = replacement;
            changed += 1;
        }
    }
    if changed > 0 {
        tracing::debug!(
            tool_results = changed,
            "compressed model-facing tool results"
        );
    }
    changed
}

fn compress_payload(content: &str) -> Option<String> {
    if content.contains(LOG_OMISSION_PREFIX) || content.contains(JSON_OMISSION_KEY) {
        return None;
    }
    let candidate = match content.trim_ascii_start().as_bytes().first()? {
        b'[' => compress_json(content),
        b'{' | b'"' => None,
        _ => compress_logs(content),
    }?;

    // Byte-based and Unicode-scalar-based input proxies must both be
    // nonincreasing. Strictly shrinking the JSON string also shrinks the
    // complete serialized request because its surrounding fields never change.
    if candidate.len() >= content.len() || candidate.chars().count() > content.chars().count() {
        return None;
    }
    (byte_len(candidate.as_str()) < byte_len(content)).then_some(candidate)
}

fn compress_json(content: &str) -> Option<String> {
    let items: Vec<Value> = serde_json::from_str(content).ok()?;
    // A round trip proves that parsing did not discard duplicate keys,
    // normalize number spellings, or change the spelling of unique evidence.
    let pretty = if serde_json::to_string(&items).ok()? == content {
        false
    } else if serde_json::to_string_pretty(&items).ok()? == content {
        true
    } else {
        return None;
    };

    let encoded: Vec<_> = items.iter().map(|item| (item.to_string(), item)).collect();
    let mut compressed = Vec::new();
    let mut changed = false;
    for run in encoded.chunk_by(|left, right| left.0 == right.0) {
        let (first, item) = &run[0];
        let omitted = run.len() - 1;
        compressed.push(Cow::Borrowed(*item));
        if omitted > 0 && !has_diagnostic(first) && !has_failure_field(item) {
            let marker = json!({JSON_OMISSION_KEY: omitted});
            if byte_len(&marker) + 1 < omitted * (first.len() + 1) {
                compressed.push(Cow::Owned(marker));
                changed = true;
                continue;
            }
        }
        compressed.extend(run[1..].iter().map(|(_, item)| Cow::Borrowed(*item)));
    }
    if !changed {
        return None;
    }
    if pretty {
        serde_json::to_string_pretty(&compressed).ok()
    } else {
        serde_json::to_string(&compressed).ok()
    }
}

fn compress_logs(content: &str) -> Option<String> {
    // Arbitrary text can contain log-shaped excerpts or structured scalar values.
    if content
        .lines()
        .any(|line| !line.trim_matches(' ').is_empty() && log_entry(line).is_none())
    {
        return None;
    }

    let lines: Vec<_> = content.split_inclusive('\n').collect();
    let mut compressed = String::new();
    let mut changed = false;
    for run in lines.chunk_by(|left, right| left == right) {
        let line = run[0];
        let omitted = run.len() - 1;
        if omitted > 0 && is_routine_log(line) {
            let newline = if line.ends_with("\r\n") { "\r\n" } else { "\n" };
            let marker = format!("{LOG_OMISSION_PREFIX}{omitted} identical lines]{newline}");
            if marker.len() < line.len() * omitted {
                compressed.push_str(line);
                compressed.push_str(&marker);
                changed = true;
                continue;
            }
        }
        for line in run {
            compressed.push_str(line);
        }
    }
    changed.then_some(compressed)
}

fn is_routine_log(line: &str) -> bool {
    let Some((level, message)) = log_entry(line) else {
        return false;
    };
    ["trace", "debug", "info"]
        .iter()
        .any(|label| level.eq_ignore_ascii_case(label))
        && !has_diagnostic(message)
}

fn log_entry(line: &str) -> Option<(&str, &str)> {
    let line = line
        .strip_suffix("\r\n")
        .or_else(|| line.strip_suffix('\n'))
        .unwrap_or(line);
    let (level, message) = line.split_once(' ')?;
    let message = message.trim_ascii();
    let known_level = [
        "trace", "debug", "info", "warn", "warning", "error", "fatal", "critical",
    ]
    .iter()
    .any(|label| level.eq_ignore_ascii_case(label));
    // A mapping key or delimited row can itself begin with a log level.
    (known_level
        && !message.is_empty()
        && !line.contains([',', ';', '|', '\u{2028}', '\u{2029}'])
        && !line.chars().any(char::is_control)
        && message
            .split_ascii_whitespace()
            .filter(|word| word.contains(':'))
            .all(is_source_location))
    .then_some((level, message))
}

fn is_source_location(word: &str) -> bool {
    let Some((path, location)) = word.split_once(':') else {
        return false;
    };
    path.rsplit_once('/')
        .is_some_and(|(_, file)| file.contains('.'))
        && location
            .split(':')
            .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
}

fn has_failure_field(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            let code = || {
                value
                    .as_f64()
                    .or_else(|| value.as_str()?.trim().parse().ok())
            };
            let normalized = key.replace(['_', '-'], "").to_ascii_lowercase();
            let failure = match normalized.as_str() {
                "status" | "statuscode" | "httpstatus" | "httpstatuscode" | "code" => {
                    code().is_some_and(|status| (400.0..600.0).contains(&status))
                },
                "exitstatus" | "exitcode" | "returncode" | "signal" => {
                    !value.is_null() && code() != Some(0.0)
                },
                _ => false,
            };
            failure || has_failure_field(value)
        }),
        Value::Array(items) => items.iter().any(has_failure_field),
        _ => false,
    }
}

fn has_diagnostic(text: &str) -> bool {
    let lowercase = text.to_ascii_lowercase();
    [
        "error",
        "fail",
        "warn",
        "panic",
        "fatal",
        "critical",
        "abort",
        "cancelled",
        "canceled",
        "assert",
        "exception",
        "traceback",
        "denied",
        "not ok",
        "timeout",
        "timed out",
        "exit code",
        "exit_code",
        "exit-code",
        "exitcode",
        "exit status",
        "exit_status",
        "exit-status",
        "exitstatus",
        "return code",
        "return_code",
        "return-code",
        "returncode",
        "location",
        "line ",
        "column ",
        "\"file\":",
        "\"path\":",
        "\"line\":",
        "\"column\":",
        "\"ok\":false",
        "\"success\":false",
    ]
    .iter()
    .any(|diagnostic| lowercase.contains(diagnostic))
        || has_labeled_nonzero_status(&lowercase)
        // A three-digit failure status can be bare or adjacent to punctuation.
        || text.split(|ch: char| !ch.is_ascii_digit()).any(|digits| {
            matches!(digits.as_bytes(), [b'4' | b'5', b'0'..=b'9', b'0'..=b'9'])
        })
        || text.contains(['/', '\\'])
        || text.as_bytes().windows(3).any(|bytes| {
            bytes[0].is_ascii_alphanumeric() && bytes[1] == b':' && bytes[2].is_ascii_digit()
        })
}

fn has_labeled_nonzero_status(text: &str) -> bool {
    let mut after_label = false;
    for word in text
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
    {
        if after_label
            && word.bytes().all(|byte| byte.is_ascii_digit())
            && word.bytes().any(|byte| byte != b'0')
        {
            return true;
        }
        if after_label && matches!(word, "is" | "was" | "of") {
            continue;
        }
        after_label = matches!(
            word,
            "status"
                | "code"
                | "signal"
                | "errno"
                | "exitcode"
                | "exitstatus"
                | "returncode"
                | "returnstatus"
        );
    }
    false
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::{Value, json};

    use super::{CompressionSettings, apply};
    use crate::llm::{LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall};

    fn result(call_id: &str, content: String) -> OrnoChatMessage {
        OrnoChatMessage::tool_result(call_id, content)
    }

    fn request(messages: Vec<OrnoChatMessage>) -> LlmRequest {
        let mut request =
            LlmRequest::from_prompt("offline", "test-model", "Keep the task verbatim");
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
        let item =
            json!({"message": "worker processed another synthetic heartbeat for the scheduler"});
        let error = json!({"status": "error", "location": "src/worker.rs:72"});
        let source =
            json!({"file": "runner.rs", "line": 72, "message": "scheduler branch checkpoint"});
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
            let log =
                format!("INFO Worker completed with {label} after the scheduler checkpoint\n")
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
            let rows =
                format!("INFO worker availability{separator}waiting for allocated capacity\n")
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
}
