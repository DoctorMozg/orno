//! The conversation a run continues and the transcript it hands back:
//! seeding the history, closing calls left open, and paired tool turns.

mod blocks;

use std::collections::HashSet;

use tracing::{debug, info};

use crate::agent::{AgentRequest, INTERRUPTED_TOOL_RESULT};
use crate::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock, ReasoningPart};

use super::LoopAgent;
use super::run::RunState;
pub(super) use blocks::{block_text, is_text_block, raw_block_text, write_raw_block_text};

/// One tool-call turn while its calls run. Every exit closes it into the
/// transcript, so the caller's next history never holds an unanswered call.
pub(super) struct OpenBatch {
    /// Text the model wrote alongside the calls, already protected.
    content: String,
    /// The provider's reasoning, sent back verbatim through the history.
    reasoning: Vec<ReasoningPart>,
    /// The transcript copy, without reasoning the privacy policy would change; see
    /// `PrivacyGuard::transcript_reasoning`.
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
            self.guard
                .protect_denied_arguments(&st.req.middleware, &mut call.fn_arguments);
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
