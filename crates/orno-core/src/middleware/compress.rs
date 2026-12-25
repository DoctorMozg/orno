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
mod tests;
