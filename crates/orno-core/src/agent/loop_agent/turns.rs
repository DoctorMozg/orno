//! The conversation a run continues and the transcript it hands back:
//! seeding the history, closing calls left open, and paired tool turns.

use std::collections::HashSet;

use serde_json::{Map, Value};
use tracing::{debug, info};

use crate::agent::{AgentRequest, INTERRUPTED_TOOL_RESULT};
use crate::error::AgentError;
use crate::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{Boundary, Disposition, Payload};

use super::LoopAgent;
use super::run::RunState;

/// One tool-call turn while its calls run. Every exit closes it into the
/// transcript, so the caller's next history never holds an unanswered call.
pub(super) struct OpenBatch {
    /// Text the model wrote alongside the calls, already protected.
    content: String,
    /// The provider's reasoning, sent back verbatim through the history.
    reasoning: Vec<ReasoningPart>,
    /// The transcript copy, without reasoning the privacy policy would change; see
    /// `LoopAgent::transcript_reasoning`.
    transcript_reasoning: Vec<ReasoningPart>,
    /// Provider blocks orno does not model, already protected, so history and transcript share them.
    raw: Vec<RawBlock>,
    calls: Vec<OrnoChatToolCall>,
    pub(super) results: Vec<OrnoChatMessage>,
}

impl OpenBatch {
    pub(super) fn new(
        content: String,
        reasoning: Vec<ReasoningPart>,
        transcript_reasoning: Vec<ReasoningPart>,
        raw: Vec<RawBlock>,
        capacity: usize,
    ) -> Self {
        Self {
            content,
            reasoning,
            transcript_reasoning,
            raw,
            calls: Vec::with_capacity(capacity),
            results: Vec::with_capacity(capacity),
        }
    }

    /// Callers push finished calls in call order, one result each.
    pub(super) fn push(&mut self, call: OrnoChatToolCall, result: OrnoChatMessage) {
        self.calls.push(call);
        self.results.push(result);
    }

    /// The transcript's `ToolCalls` message followed by its results.
    pub(super) fn into_transcript(self) -> impl Iterator<Item = OrnoChatMessage> {
        std::iter::once(OrnoChatMessage::ToolCalls {
            calls: self.calls,
            content: self.content,
            reasoning: self.transcript_reasoning,
            raw: self.raw,
        })
        .chain(self.results)
    }
}

impl RunState<'_> {
    /// One message, one source: the model's history and the transcript get
    /// the same bounded, protected copy.
    pub(super) fn push_turn(&mut self, msg: OrnoChatMessage) {
        self.transcript.push(msg.clone());
        self.history.push(msg);
    }

    /// Pushes a reply without calls: verbatim reasoning to the history, the
    /// checked copy to the transcript.
    pub(super) fn push_reply(
        &mut self,
        content: String,
        reasoning: Vec<ReasoningPart>,
        transcript_reasoning: Vec<ReasoningPart>,
        raw: Vec<RawBlock>,
    ) {
        self.transcript.push(OrnoChatMessage::Assistant {
            content: content.clone(),
            reasoning: transcript_reasoning,
            raw: raw.clone(),
        });
        self.history.push(OrnoChatMessage::Assistant {
            content,
            reasoning,
            raw,
        });
    }

    /// Pushes a finished turn: verbatim reasoning to the history, the checked
    /// copy to the transcript.
    pub(super) fn push_batch(&mut self, batch: OpenBatch) {
        let OpenBatch {
            content,
            reasoning,
            transcript_reasoning,
            raw,
            calls,
            results,
        } = batch;
        self.transcript.push(OrnoChatMessage::ToolCalls {
            calls: calls.clone(),
            content: content.clone(),
            reasoning: transcript_reasoning,
            raw: raw.clone(),
        });
        self.history.push(OrnoChatMessage::ToolCalls {
            calls,
            content,
            reasoning,
            raw,
        });
        for result in results {
            self.push_turn(result);
        }
    }

    /// Seeds the history with the caller's conversation followed by the
    /// [`opening_turns`]. Seeded turns charge no budget.
    pub(super) fn open_conversation(&mut self) {
        let req = self.req;
        let opening = opening_turns(req);
        if req.history.is_empty() {
            // Only the prompt opens it, sent as the request's `prompt` field so
            // a history-less request stays as it was.
            self.transcript = opening;
            return;
        }
        debug!(
            node.id = %self.node_id,
            seeded_messages = req.history.len(),
            opening_turns = opening.len(),
            "agent continues a seeded conversation",
        );
        for msg in &req.history {
            self.history.push(msg.clone());
        }
        for msg in opening {
            self.push_turn(msg);
        }
        // The new task must outlive compaction, or the model loses what it was asked.
        if !req.initial_prompt.is_empty() {
            self.history.pin_newest();
        }
    }
}

/// What a call adds before any model reply: interrupted results for the
/// seeded calls left open, then the new prompt when it is non-empty.
pub(super) fn opening_turns(req: &AgentRequest) -> Vec<OrnoChatMessage> {
    // An invalid history fails the call; no closure could follow it validly.
    let mut turns: Vec<OrnoChatMessage> = check_seeded_history(&req.history)
        .unwrap_or_default()
        .into_iter()
        .map(|call_id| OrnoChatMessage::tool_result(call_id, INTERRUPTED_TOOL_RESULT))
        .collect();
    if !req.initial_prompt.is_empty() {
        turns.push(OrnoChatMessage::user(req.initial_prompt.as_ref()));
    }
    turns
}

impl LoopAgent {
    /// Closes `batch` after a failure. Relies on `batch` holding the finished calls in
    /// call order with one result each, so `all_calls[finished..]` are exactly the calls left open.
    pub(super) fn close_interrupted(
        &self,
        st: &mut RunState<'_>,
        mut batch: OpenBatch,
        all_calls: &[OrnoChatToolCall],
    ) {
        let finished = batch.calls.len();
        let pending = all_calls.get(finished..).unwrap_or_default();
        for call in pending {
            let mut call = call.clone();
            // Arguments of a call that never ran get the same protection as a denied one.
            self.protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
            let result =
                OrnoChatMessage::tool_result(call.call_id.clone(), INTERRUPTED_TOOL_RESULT);
            batch.push(call, result);
        }
        info!(
            node.id = %st.node_id,
            finished_calls = finished,
            interrupted_calls = pending.len(),
            "run failed mid tool-call turn; closing the turn in the transcript",
        );
        st.transcript.extend(batch.into_transcript());
    }

    /// Reasoning for the transcript: text parts and text-bearing blocks the privacy policy would
    /// change are dropped, and a dropped text part takes the message's text-bearing blocks with it.
    pub(super) fn transcript_reasoning(
        &self,
        middleware: &ResolvedMiddleware,
        node_id: &str,
        reasoning: &[ReasoningPart],
    ) -> Result<Vec<ReasoningPart>, AgentError> {
        if middleware.pii.is_none() {
            return Ok(reasoning.to_vec());
        }
        let mut unchanged = Vec::with_capacity(reasoning.len());
        let mut text_dropped = false;
        for part in reasoning {
            let part_unchanged = match part {
                ReasoningPart::Text { text } => {
                    let text_unchanged =
                        self.unchanged_by_privacy(middleware, Payload::Text(&mut text.clone()))?;
                    text_dropped |= !text_unchanged;
                    text_unchanged
                },
                // Opaque keys are skipped: encrypted data and signatures would trip false
                // positives and the scanner's size caps.
                ReasoningPart::Block { data } => match block_text(data) {
                    Some(mut projection) => {
                        self.unchanged_by_privacy(middleware, Payload::Json(&mut projection))?
                    },
                    None => true,
                },
                ReasoningPart::Signature { .. } => true,
            };
            unchanged.push(part_unchanged);
        }
        // A text-bearing block can repeat a text part's thinking in another shape, so a
        // changed text part takes those blocks along even when they pass on their own.
        let kept: Vec<ReasoningPart> = reasoning
            .iter()
            .zip(unchanged)
            .filter(|(part, unchanged)| *unchanged && !(text_dropped && is_text_block(part)))
            .map(|(part, _)| part.clone())
            .collect();
        let dropped_parts = reasoning.len() - kept.len();
        if dropped_parts > 0 {
            info!(
                node.id = %node_id,
                dropped_parts,
                "reasoning changed by the privacy policy left out of the transcript",
            );
        }
        Ok(kept)
    }

    /// Whether the privacy policy leaves `payload` as it is; a block counts as a change.
    fn unchanged_by_privacy(
        &self,
        middleware: &ResolvedMiddleware,
        payload: Payload<'_>,
    ) -> Result<bool, AgentError> {
        match self.apply_privacy(middleware, payload, Boundary::Content) {
            Ok(decision) => Ok(decision.disposition == Disposition::Unchanged),
            // The provider already saw this text; a block only keeps it out of the transcript.
            Err(AgentError::PrivacyBlocked { .. }) => Ok(false),
            Err(err) => Err(err),
        }
    }
}

/// Provider-block keys that hold metadata or opaque payloads, never readable text. A denylist,
/// so text under a key no provider used before is still checked.
const BLOCK_OPAQUE_KEYS: [&str; 7] = [
    "type",
    "id",
    "index",
    "format",
    "signature",
    "data",
    "encrypted_content",
];

/// Raw-block keys beyond [`BLOCK_OPAQUE_KEYS`]: a server tool call's id, and signed or encrypted
/// fields that must round-trip byte-identical.
const RAW_BLOCK_OPAQUE_KEYS: [&str; 3] = ["tool_use_id", "thoughtSignature", "encrypted_index"];

/// The key a raw block's readable entries sit under in [`raw_block_text`].
const RAW_BLOCK_NAMESPACE: &str = "raw_block";

/// A reasoning block's non-opaque, non-empty entries nested under `reasoning`, or `None` for an
/// opaque or non-object block. The namespace keeps field rules written for tool arguments off it.
fn block_text(data: &Value) -> Option<Value> {
    let fields = data.as_object()?;
    let projection: Map<String, Value> = fields
        .iter()
        .filter(|(key, value)| !BLOCK_OPAQUE_KEYS.contains(&key.as_str()) && !is_empty_value(value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    (!projection.is_empty()).then(|| namespaced("reasoning", Value::Object(projection)))
}

/// A raw block's readable entries nested under [`RAW_BLOCK_NAMESPACE`], or `None` for an object
/// block holding no readable entry. Non-object data is scanned whole.
pub(super) fn raw_block_text(data: &Value) -> Option<Value> {
    let projection = raw_projection(data);
    if projection.as_object().is_some_and(Map::is_empty) {
        return None;
    }
    Some(namespaced(RAW_BLOCK_NAMESPACE, projection))
}

/// Writes the strings of a redacted [`raw_block_text`] projection back to their paths in `data`.
pub(super) fn write_raw_block_text(data: &mut Value, mut redacted: Value) {
    write_strings(data, redacted[RAW_BLOCK_NAMESPACE].take());
}

// Opaque keys are dropped at every depth, as providers sign nested payloads too; arrays keep
// every slot so a redacted projection maps back onto `data` positionally.
fn raw_projection(value: &Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter(|(key, value)| !is_raw_opaque(key) && !is_empty_value(value))
                .map(|(key, value)| (key.clone(), raw_projection(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(raw_projection).collect()),
        scalar => scalar.clone(),
    }
}

// Redaction only rewrites strings, so walking the projection's own keys and slots reaches every
// change while the opaque values it left out stay untouched.
fn write_strings(target: &mut Value, redacted: Value) {
    match (target, redacted) {
        (Value::Object(fields), Value::Object(redacted)) => {
            for (key, value) in redacted {
                if let Some(slot) = fields.get_mut(&key) {
                    write_strings(slot, value);
                }
            }
        },
        (Value::Array(items), Value::Array(redacted)) => {
            for (slot, value) in items.iter_mut().zip(redacted) {
                write_strings(slot, value);
            }
        },
        (slot @ Value::String(_), value @ Value::String(_)) => *slot = value,
        _ => {},
    }
}

fn is_raw_opaque(key: &str) -> bool {
    BLOCK_OPAQUE_KEYS.contains(&key) || RAW_BLOCK_OPAQUE_KEYS.contains(&key)
}

fn is_empty_value(value: &Value) -> bool {
    value.is_null() || value.as_str() == Some("")
}

fn namespaced(namespace: &str, projection: Value) -> Value {
    let mut wrapper = Map::new();
    wrapper.insert(namespace.to_owned(), projection);
    Value::Object(wrapper)
}

fn is_text_block(part: &ReasoningPart) -> bool {
    matches!(part, ReasoningPart::Block { data } if block_text(data).is_some())
}

/// Checks that every tool batch is answered directly and at most once per id, with only the
/// last turn left open, and that every image is valid; returns that turn's unanswered ids in
/// call order, or the reason.
pub(super) fn check_seeded_history(history: &[OrnoChatMessage]) -> Result<Vec<&str>, String> {
    let mut declared: HashSet<&str> = HashSet::new();
    let mut open: Vec<&str> = Vec::new();
    for msg in history {
        if let OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } =
            msg
        {
            for image in images {
                image
                    .validate()
                    .map_err(|reason| format!("history {reason}"))?;
            }
        }
        match msg {
            OrnoChatMessage::ToolCalls { calls, .. } => {
                if let Some(id) = open.first() {
                    return Err(format!(
                        "history tool call `{id}` has no result before the next tool-call turn; only the last turn may be left open"
                    ));
                }
                open = calls.iter().map(|call| call.call_id.as_str()).collect();
                declared.extend(open.iter().copied());
            },
            OrnoChatMessage::ToolResult { call_id, .. } => {
                if let Some(at) = open.iter().position(|id| *id == call_id) {
                    open.remove(at);
                } else if declared.contains(call_id.as_str()) {
                    return Err(format!(
                        "history tool result `{call_id}` does not directly follow its tool-call turn, or answers it twice"
                    ));
                } else {
                    return Err(format!(
                        "history tool result `{call_id}` answers no earlier tool call"
                    ));
                }
            },
            _ => {
                if let Some(id) = open.first() {
                    return Err(format!(
                        "history tool call `{id}` has no result before the next message; only the last turn may be left open"
                    ));
                }
            },
        }
    }
    Ok(open)
}
