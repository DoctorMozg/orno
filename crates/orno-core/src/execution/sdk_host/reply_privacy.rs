//! Privacy protection, structured-reply encoding, and transcript scrubbing for SDK replies.

use serde::Deserialize;
use serde_json::Value;

use super::wire_repair::{JsonSpelling, encode_reply, repair_json_spelling};
use crate::error::CallAdmissionError;
use crate::events::{
    NodeFailure, RedactionSnapshot, protect_diagnostic_with_snapshot, valid_output_schema,
};
use crate::execution::config::RunnerConfig;
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{self, Boundary, Disposition, Payload};
use crate::script::{ExternalReply, ExternalSettlement, HostKind, SettlementDisposition};

pub struct DiagnosticPolicy {
    pub default_middleware: ResolvedMiddleware,
    pub metadata_only: bool,
    pub max_output_bytes: usize,
}

impl Default for DiagnosticPolicy {
    fn default() -> Self {
        Self {
            default_middleware: ResolvedMiddleware::default(),
            metadata_only: false,
            max_output_bytes: RunnerConfig::default().max_output_bytes,
        }
    }
}

pub struct StructuredReply {
    pub schema: Option<Value>,
    pub policy: ResolvedMiddleware,
}

pub struct EncodedWireReply {
    pub line: Vec<u8>,
    pub reply: ExternalReply,
}

pub struct EncodedSettlement {
    pub disposition: SettlementDisposition,
    /// `Ok` holds the wire-encoded reply frame; `Err` holds the protected protocol failure message.
    pub outcome: Result<EncodedWireReply, String>,
}

#[derive(Clone, Copy)]
pub struct ReplyTarget<'a> {
    pub kind: HostKind,
    pub structured_reply: Option<&'a StructuredReply>,
}

pub fn encode_settlement_reply(
    target: ReplyTarget<'_>,
    snapshot: &RedactionSnapshot<'_>,
    diag: &DiagnosticPolicy,
    candidate: &ExternalSettlement,
    deltas_safe: bool,
) -> Result<EncodedSettlement, serde_json::Error> {
    let original = candidate.reply();
    let mut reply = ExternalReply {
        id: original.id,
        ok: original.ok,
        value: original.value.clone(),
    };
    if let Some(line) = encode_original_reply(target, snapshot, &mut reply, deltas_safe, false)? {
        return Ok(EncodedSettlement {
            disposition: SettlementDisposition::Original,
            outcome: Ok(EncodedWireReply { line, reply }),
        });
    }
    let outcome = match encode_privacy_failure(target, snapshot, reply, candidate.node_id())? {
        Some(wire) => Ok(wire),
        None => Err(protect_protocol_failure(
            diag,
            snapshot,
            "SDK reply blocked by privacy rules",
        )),
    };
    Ok(EncodedSettlement {
        disposition: SettlementDisposition::PrivacyBlocked,
        outcome,
    })
}

pub fn encode_original_reply(
    target: ReplyTarget<'_>,
    snapshot: &RedactionSnapshot<'_>,
    reply: &mut ExternalReply,
    deltas_safe: bool,
    allow_admission_error: bool,
) -> Result<Option<Vec<u8>>, serde_json::Error> {
    if (!reply.ok || deltas_safe) && protect_reply(target, reply, snapshot, allow_admission_error) {
        encode_reply(snapshot, reply)
    } else {
        Ok(None)
    }
}

pub fn encode_privacy_failure(
    target: ReplyTarget<'_>,
    snapshot: &RedactionSnapshot<'_>,
    mut reply: ExternalReply,
    fallback_node_id: &str,
) -> Result<Option<EncodedWireReply>, serde_json::Error> {
    let original_node_id = if reply.ok {
        None
    } else {
        reply.value["node_id"].as_str()
    };
    let node_id = original_node_id.unwrap_or(fallback_node_id);
    let failure = NodeFailure::PrivacyBlocked;
    let mut detail = serde_json::to_value(&failure)?;
    detail["message"] = Value::String(failure.message());
    detail["node_id"] = Value::String(node_id.to_owned());
    reply.ok = false;
    reply.value = detail;
    if protect_reply(target, &mut reply, snapshot, false)
        && let Some(line) = encode_reply(snapshot, &reply)?
    {
        return Ok(Some(EncodedWireReply { line, reply }));
    }
    // The call's identity may have become unsafe after dispatch.
    reply
        .value
        .as_object_mut()
        .expect("SDK privacy failure object")
        .remove("node_id");
    if protect_reply(target, &mut reply, snapshot, false)
        && let Some(line) = encode_reply(snapshot, &reply)?
    {
        return Ok(Some(EncodedWireReply { line, reply }));
    }
    Ok(None)
}

fn protect_reply(
    target: ReplyTarget<'_>,
    reply: &mut ExternalReply,
    snapshot: &RedactionSnapshot<'_>,
    allow_admission_error: bool,
) -> bool {
    let structured = target
        .structured_reply
        .filter(|sr| reply.ok && sr.schema.is_some());
    if structured.is_some() {
        let Some(text) = reply.value.get_mut("text") else {
            return false;
        };
        // Protect the answer first so both reply representations come from the same value.
        *text = Value::Null;
    }
    let valid_agent = |value: &Value| value.get("text").is_some() && value.get("state").is_some();
    let boundary = if reply.ok {
        match target.kind {
            HostKind::Agent => Boundary::Structured {
                protected: &["/usage", "/finish_reason", "/transcript"],
                is_valid: &valid_agent,
            },
            HostKind::Cmd => Boundary::Structured {
                protected: &["/ok", "/exit_code", "/signal", "/timed_out"],
                is_valid: &|value| value["stdout"].is_string() && value["stderr"].is_string(),
            },
            HostKind::Merge => Boundary::Content,
            _ => Boundary::Identity,
        }
    } else {
        Boundary::Structured {
            protected: &["/kind", "/node_id"],
            is_valid: &|value| valid_reply_failure(value, allow_admission_error),
        }
    };
    let transcript = if reply.ok && matches!(target.kind, HostKind::Agent) {
        take_array_contents(&mut reply.value, "transcript")
    } else {
        None
    };
    if !snapshot.protect_json(&mut reply.value, boundary) {
        return false;
    }
    if let Some(structured) = structured {
        let Some(text) = structured.safe_text(snapshot, &reply.value) else {
            return false;
        };
        reply.value["text"] = text;
    }
    if let Some(mut messages) = transcript {
        for message in &mut messages {
            if !protect_transcript_message(snapshot, message) {
                return false;
            }
        }
        reply.value["transcript"] = Value::Array(messages);
    }
    true
}

pub fn protect_protocol_failure(
    diag: &DiagnosticPolicy,
    snapshot: &RedactionSnapshot<'_>,
    raw: &str,
) -> String {
    protect_diagnostic_with_snapshot(
        raw,
        snapshot,
        &diag.default_middleware,
        diag.metadata_only,
        diag.max_output_bytes,
    )
}

fn valid_reply_failure(value: &Value, allow_admission_error: bool) -> bool {
    value["message"].is_string()
        && (NodeFailure::deserialize(value).is_ok()
            || (allow_admission_error && CallAdmissionError::deserialize(value).is_ok()))
}

impl StructuredReply {
    fn safe_text(&self, snapshot: &RedactionSnapshot<'_>, reply: &Value) -> Option<Value> {
        let schema = self.schema.as_ref()?;
        let answer = reply.get("json")?;
        if !valid_output_schema(schema, answer) {
            return None;
        }
        let canonical = answer.to_string();
        let safe = |text: String| {
            if serde_json::from_str::<Value>(&text).ok().as_ref() != Some(answer) {
                return None;
            }
            let mut text = Value::String(text);
            if !snapshot.protect_json(&mut text, Boundary::Identity) {
                return None;
            }
            if self.policy.pii.is_some() {
                let mut candidate = reply.clone();
                // Core checks the result and its transcript separately.
                if candidate["transcript"].is_array() {
                    candidate.as_object_mut()?.remove("transcript");
                }
                candidate["text"] = text.clone();
                // The snapshot already checked secrets. Do not reenter its redactor.
                let decision = privacy::apply(
                    Payload::Json(&mut candidate),
                    Boundary::Identity,
                    &self.policy,
                    None,
                );
                if decision.disposition != Disposition::Unchanged {
                    return None;
                }
            }
            Some(text)
        };
        if let Some(text) = safe(canonical.clone()) {
            return Some(text);
        }
        for spelling in JsonSpelling::ALTERNATES {
            let text = repair_json_spelling(snapshot, &canonical, None, spelling);
            // A collision can appear only after this JSON is encoded as the reply's text string.
            let quoted = serde_json::to_string(&text).expect("serializing JSON text");
            let alternate = repair_json_spelling(snapshot, &text, Some(&quoted), spelling);
            if let Some(text) = safe(alternate.into_owned()) {
                return Some(text);
            }
        }
        None
    }
}

fn take_array_contents(value: &mut Value, field: &str) -> Option<Vec<Value>> {
    value
        .get_mut(field)
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
}

/// Core has already applied PII rules. Recheck only secrets registered before admission.
fn protect_transcript_message(snapshot: &RedactionSnapshot<'_>, message: &mut Value) -> bool {
    let reasoning = take_array_contents(message, "reasoning");
    let keep_reasoning_key = reasoning.is_none()
        || snapshot.protect_json(
            &mut Value::String("reasoning".to_string()),
            Boundary::Identity,
        );
    let mut protected = vec!["/call_id".to_string()];
    if reasoning.is_some() {
        if keep_reasoning_key {
            protected.push("/reasoning".to_string());
        } else {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        }
    }
    if let Some(calls) = message.get("calls").and_then(Value::as_array) {
        for index in 0..calls.len() {
            protected.push(format!("/calls/{index}/call_id"));
            protected.push(format!("/calls/{index}/fn_name"));
        }
    }
    let protected = protected.iter().map(String::as_str).collect::<Vec<_>>();
    let boundary = Boundary::Structured {
        protected: &protected,
        is_valid: &|clean| OrnoChatMessage::deserialize(clean).is_ok(),
    };
    if !snapshot.protect_json(message, boundary) {
        return false;
    }
    if !keep_reasoning_key {
        return OrnoChatMessage::deserialize(&*message).is_ok();
    }
    if let Some(parts) = reasoning {
        let total = parts.len();
        let kept = keep_safe_reasoning(snapshot, parts);
        let edited = kept.len() != total;
        if edited && kept.is_empty() {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        } else {
            message["reasoning"] = Value::Array(kept);
        }
        return !edited || OrnoChatMessage::deserialize(&*message).is_ok();
    }
    true
}

fn keep_safe_reasoning(snapshot: &RedactionSnapshot<'_>, parts: Vec<Value>) -> Vec<Value> {
    let mut kept = Vec::with_capacity(parts.len());
    for mut part in parts {
        if snapshot.protect_json(&mut part, Boundary::Identity) {
            kept.push(part);
        } else if matches!(part["type"].as_str(), Some("text" | "signature")) {
            // Changing signed thinking invalidates the provider signature.
            return Vec::new();
        }
    }
    kept
}
