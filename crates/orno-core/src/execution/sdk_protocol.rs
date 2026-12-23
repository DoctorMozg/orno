//! Version 1 of the SDK worker's NDJSON protocol.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use serde_json::{Number, Value, value::RawValue};

use crate::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
use crate::script::HostKind;

/// Announced in the worker's first frame.
pub const PROTOCOL: u32 = 1;

/// Features supported by the worker.
pub const CAPABILITIES: [&str; 4] = ["cancel", "deltas", "hooks", "tape"];

/// Machine-readable pre-start refusal reason emitted before `started`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RefusalKind {
    InvalidOptions,
    TapeIo,
    TapeFormat,
    TapeIdentity,
    TapePrivacy,
    PlanInvalid,
    PreflightFailed,
}

impl std::fmt::Display for RefusalKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidOptions => "invalid_options",
            Self::TapeIo => "tape_io",
            Self::TapeFormat => "tape_format",
            Self::TapeIdentity => "tape_identity",
            Self::TapePrivacy => "tape_privacy",
            Self::PlanInvalid => "plan_invalid",
            Self::PreflightFailed => "preflight_failed",
        })
    }
}

/// Pre-start refusal persisted in a recording header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreStartRefusal {
    pub kind: RefusalKind,
    pub message: String,
}

/// Frames sent by the SDK host.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum ClientFrame {
    Start(StartRequest),
    Call(Call),
    Finish {
        output: Option<Value>,
    },
    Fail {
        message: String,
        #[serde(default)]
        error_type: String,
        #[serde(default)]
        stack: String,
    },
    ToolResult {
        id: NonZeroU64,
        ok: bool,
        #[serde(default)]
        content: Value,
    },
    HookResult {
        id: NonZeroU64,
        abort: Option<String>,
    },
    Cancel {
        id: NonZeroU64,
    },
}

/// Run plan, credentials, hook negotiation, and optional worker limits.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartRequest {
    pub plan: Value,
    pub env: BTreeMap<String, String>,
    #[serde(deserialize_with = "secret_values")]
    pub secrets: BTreeMap<String, String>,
    #[serde(default)]
    pub hooks: Vec<HookKind>,
    pub max_parallel: Option<Number>,
    pub excerpt_bytes: Option<Number>,
    pub max_node_output_bytes: Option<Number>,
}

impl std::fmt::Debug for StartRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StartRequest")
            .field("env_keys", &self.env.len())
            .field("secrets_count", &self.secrets.len())
            .field("hooks", &self.hooks)
            .field("max_parallel", &self.max_parallel)
            .field("excerpt_bytes", &self.excerpt_bytes)
            .field("max_node_output_bytes", &self.max_node_output_bytes)
            .finish_non_exhaustive()
    }
}

fn secret_values<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, String>, D::Error> {
    let entries = BTreeMap::<String, String>::deserialize(d)?;
    if entries
        .keys()
        .any(|name| name.is_empty() || name.contains('='))
    {
        return Err(D::Error::custom("invalid SDK secret name"));
    }
    Ok(entries)
}

/// An SDK invocation and its correlation ID.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub id: NonZeroU64,
    pub kind: CallKind,
    pub name: String,
    pub payload: Value,
    #[serde(default)]
    pub stream: bool,
    pub phase: Option<String>,
    pub label: Option<String>,
}

/// Operations the SDK host can invoke.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CallKind {
    Agent,
    Cmd,
    Worktree,
    Merge,
}

impl From<CallKind> for HostKind {
    fn from(kind: CallKind) -> Self {
        match kind {
            CallKind::Agent => Self::Agent,
            CallKind::Cmd => Self::Cmd,
            CallKind::Worktree => Self::Worktree,
            CallKind::Merge => Self::Merge,
        }
    }
}

/// Names the hooks that the SDK host opted into at startup.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HookKind {
    BeforeLlmCall,
    BeforeDispatch,
    AfterResult,
}

/// Structural decode error safe to publish before the session redactor exists.
#[derive(Debug, thiserror::Error)]
#[error(
    "invalid SDK run request ({category:?}): {kind} frame; expected {fields} at line {line} column {column}"
)]
pub struct FrameDecodeError {
    kind: &'static str,
    fields: &'static str,
    category: serde_json::error::Category,
    line: usize,
    column: usize,
}

impl ClientFrame {
    /// Decode one NDJSON line without exposing input in the error or its source chain.
    ///
    /// # Errors
    /// Returns a structural diagnostic if the line does not match the protocol.
    pub fn decode(line: &str) -> Result<Self, FrameDecodeError> {
        serde_json::from_str(line).map_err(|error| {
            #[derive(Deserialize)]
            struct Tag {
                #[serde(rename = "type")]
                kind: String,
            }

            let tag = serde_json::from_str::<Tag>(line).ok();
            let (kind, fields) = match tag.as_ref().map(|tag| tag.kind.as_str()) {
                Some("start") => (
                    "start",
                    "plan, env, secrets and optional hooks, max_parallel, excerpt_bytes, max_node_output_bytes",
                ),
                Some("call") => ("call", "id, kind, name, payload and optional stream, phase, label"),
                Some("finish") => ("finish", "optional output"),
                Some("fail") => ("fail", "message and optional error_type, stack"),
                Some("tool_result") => ("tool_result", "id, ok and optional content"),
                Some("hook_result") => ("hook_result", "id and optional abort"),
                Some("cancel") => ("cancel", "a positive integer id"),
                _ => ("unrecognized", "an object with a supported type"),
            };
            // Internally tagged decoding can report data errors after buffering the entire line.
            let (line, column) = if error.line() == 0 {
                (1, line.len())
            } else {
                (error.line(), error.column())
            };
            FrameDecodeError {
                kind,
                fields,
                category: error.classify(),
                line,
                column,
            }
        })
    }
}

/// Frames published by the worker, including pre-serialized event envelopes.
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum EngineFrame<'a> {
    Ready {
        run_id: &'a str,
        version: &'a str,
        protocol: u32,
        capabilities: [&'a str; 4],
        #[serde(skip_serializing_if = "Option::is_none")]
        env: Option<&'a BTreeMap<String, String>>,
    },
    Refused {
        kind: RefusalKind,
        message: &'a str,
    },
    Started,
    Event {
        event: &'a RawValue,
    },
    ToolCall {
        id: NonZeroU64,
        tool: String,
        args: Value,
        agent_node_id: String,
    },
    Hook {
        id: NonZeroU64,
        node_id: &'a str,
        agent_name: &'a str,
        depth: u32,
        iteration: u32,
        #[serde(flatten)]
        payload: HookPayload<'a>,
    },
    Finished {
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<&'a str>,
    },
    #[serde(untagged)]
    Reply(ReplyFrame<'a>),
    #[serde(untagged)]
    Delta(DeltaFrame<'a>),
}

impl<'a> EngineFrame<'a> {
    /// Encode a reply with the field order used by the wire redactor.
    #[must_use]
    pub const fn reply(id: NonZeroU64, ok: bool, value: &'a Value) -> Self {
        Self::Reply(ReplyFrame {
            id,
            ok,
            frame_type: "reply",
            value,
        })
    }

    /// Encode a text delta with the field order used by the wire redactor.
    #[must_use]
    pub const fn text_delta(id: NonZeroU64, node_id: &'a str, text: &'a str) -> Self {
        Self::Delta(DeltaFrame {
            id,
            kind: "text",
            node_id,
            text,
            frame_type: "delta",
        })
    }
}

/// Reply fields in their canonical wire order.
#[derive(Serialize)]
pub struct ReplyFrame<'a> {
    id: NonZeroU64,
    ok: bool,
    #[serde(rename = "type")]
    frame_type: &'static str,
    value: &'a Value,
}

/// Text delta fields in their canonical wire order.
#[derive(Serialize)]
pub struct DeltaFrame<'a> {
    id: NonZeroU64,
    kind: &'static str,
    node_id: &'a str,
    text: &'a str,
    #[serde(rename = "type")]
    frame_type: &'static str,
}

/// Hook-specific fields carried alongside the common frame fields.
#[derive(Serialize)]
#[serde(tag = "hook", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HookPayload<'a> {
    BeforeLlmCall {
        llm_call: &'static str,
    },
    BeforeDispatch {
        turn: Turn<'a>,
    },
    AfterResult {
        call: &'a OrnoChatToolCall,
        result: &'a OrnoChatMessage,
    },
}

impl HookPayload<'_> {
    /// The corresponding registration.
    #[must_use]
    pub const fn kind(&self) -> HookKind {
        match self {
            Self::BeforeLlmCall { .. } => HookKind::BeforeLlmCall,
            Self::BeforeDispatch { .. } => HookKind::BeforeDispatch,
            Self::AfterResult { .. } => HookKind::AfterResult,
        }
    }
}

/// Assistant turn fields sent to the before-dispatch hook.
#[derive(Serialize)]
pub struct Turn<'a> {
    pub content: &'a str,
    pub calls: &'a [OrnoChatToolCall],
    pub reasoning: &'a [ReasoningPart],
    pub raw: &'a [RawBlock],
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn assert_refusal_kinds_round_trip() {
        let kinds = [
            (RefusalKind::InvalidOptions, "invalid_options"),
            (RefusalKind::TapeIo, "tape_io"),
            (RefusalKind::TapeFormat, "tape_format"),
            (RefusalKind::TapeIdentity, "tape_identity"),
            (RefusalKind::TapePrivacy, "tape_privacy"),
            (RefusalKind::PlanInvalid, "plan_invalid"),
            (RefusalKind::PreflightFailed, "preflight_failed"),
        ];
        for (kind, wire) in kinds {
            assert_eq!(kind.to_string(), wire);
            assert_eq!(serde_json::to_value(kind).unwrap(), json!(wire));
            let decoded: RefusalKind = serde_json::from_value(json!(wire)).unwrap();
            assert_eq!(decoded, kind);
        }
    }

    #[test]
    fn engine_frame_refused_and_ready_env_serialize_contract() {
        assert_eq!(CAPABILITIES, ["cancel", "deltas", "hooks", "tape"]);
        assert_refusal_kinds_round_trip();

        let refused = EngineFrame::Refused {
            kind: RefusalKind::PreflightFailed,
            message: "missing credentials",
        };
        assert_eq!(
            serde_json::to_value(refused).unwrap(),
            json!({
                "type": "refused",
                "kind": "preflight_failed",
                "message": "missing credentials",
            })
        );

        let ready_plain = serde_json::to_value(EngineFrame::Ready {
            run_id: "run_1",
            version: "3.0.0",
            protocol: PROTOCOL,
            capabilities: CAPABILITIES,
            env: None,
        })
        .unwrap();
        assert!(!ready_plain.as_object().unwrap().contains_key("env"));
        assert_eq!(ready_plain["capabilities"], json!(CAPABILITIES));

        let env = BTreeMap::from([("TARGET".to_owned(), "alpha".to_owned())]);
        let ready_replay = serde_json::to_value(EngineFrame::Ready {
            run_id: "run_1",
            version: "3.0.0",
            protocol: PROTOCOL,
            capabilities: CAPABILITIES,
            env: Some(&env),
        })
        .unwrap();
        assert_eq!(ready_replay["env"], json!({ "TARGET": "alpha" }));
    }
}
