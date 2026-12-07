//! The conversation a run continues and the transcript it hands back:
//! seeding the history, closing calls left open, and paired tool turns.

use std::collections::HashSet;

use tracing::{debug, info};

use crate::agent::{AgentRequest, INTERRUPTED_TOOL_RESULT};
use crate::error::AgentError;
use crate::llm::{OrnoChatMessage, OrnoChatToolCall, ReasoningPart};
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy::{Boundary, Disposition, Payload};

use super::LoopAgent;
use super::run::RunState;

/// One tool-call turn while its calls run. Every exit closes it into the
/// transcript, so the caller's next history never holds an unanswered call.
pub(super) struct OpenBatch {
    /// The provider's reasoning, sent back verbatim through the history.
    reasoning: Vec<ReasoningPart>,
    /// The privacy-checked copy the transcript records.
    transcript_reasoning: Vec<ReasoningPart>,
    calls: Vec<OrnoChatToolCall>,
    pub(super) results: Vec<OrnoChatMessage>,
}

impl OpenBatch {
    pub(super) fn new(
        reasoning: Vec<ReasoningPart>,
        transcript_reasoning: Vec<ReasoningPart>,
        capacity: usize,
    ) -> Self {
        Self {
            reasoning,
            transcript_reasoning,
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
        std::iter::once(OrnoChatMessage::tool_calls(
            self.calls,
            self.transcript_reasoning,
        ))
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

    /// Pushes a finished turn: verbatim reasoning to the history, the checked
    /// copy to the transcript.
    pub(super) fn push_batch(&mut self, batch: OpenBatch) {
        let OpenBatch {
            reasoning,
            transcript_reasoning,
            calls,
            results,
        } = batch;
        self.transcript.push(OrnoChatMessage::tool_calls(
            calls.clone(),
            transcript_reasoning,
        ));
        self.history
            .push(OrnoChatMessage::tool_calls(calls, reasoning));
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
    let mut turns: Vec<OrnoChatMessage> = unanswered_calls(&req.history)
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

    /// Reasoning for the transcript: text parts the privacy policy would change
    /// are dropped, since an altered signed block cannot be replayed.
    pub(super) fn transcript_reasoning(
        &self,
        middleware: &ResolvedMiddleware,
        node_id: &str,
        reasoning: &[ReasoningPart],
    ) -> Result<Vec<ReasoningPart>, AgentError> {
        if middleware.pii.is_none() {
            return Ok(reasoning.to_vec());
        }
        let mut kept = Vec::with_capacity(reasoning.len());
        for part in reasoning {
            if let ReasoningPart::Text { text } = part {
                let mut copy = text.clone();
                match self.apply_privacy(middleware, Payload::Text(&mut copy), Boundary::Content) {
                    Ok(decision) if decision.disposition == Disposition::Unchanged => {},
                    // The provider already saw this text; a block only keeps it out
                    // of the transcript.
                    Ok(_) | Err(AgentError::PrivacyBlocked { .. }) => continue,
                    Err(err) => return Err(err),
                }
            }
            kept.push(part.clone());
        }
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
}

/// Rejects a seeded history with a tool result naming no earlier call, or an
/// open tool-call batch that is not the last tool-call turn; returns the reason.
pub(super) fn check_seeded_history(history: &[OrnoChatMessage]) -> Result<(), String> {
    let mut known: HashSet<&str> = HashSet::new();
    let mut open: Vec<&str> = Vec::new();
    for msg in history {
        match msg {
            OrnoChatMessage::ToolCalls { calls, .. } => {
                if let Some(id) = open.first() {
                    return Err(format!(
                        "history tool call `{id}` has no result, but only the last tool-call turn may be left open"
                    ));
                }
                open = calls.iter().map(|call| call.call_id.as_str()).collect();
                known.extend(open.iter().copied());
            },
            OrnoChatMessage::ToolResult { call_id, .. } => {
                if !known.contains(call_id.as_str()) {
                    return Err(format!(
                        "history tool result `{call_id}` answers no earlier tool call"
                    ));
                }
                open.retain(|id| *id != call_id);
            },
            _ => {},
        }
    }
    Ok(())
}

/// Ids of the last `ToolCalls` message's calls that no later `ToolResult`
/// answers, in call order.
fn unanswered_calls(history: &[OrnoChatMessage]) -> Vec<String> {
    let last_calls = history
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, msg)| match msg {
            OrnoChatMessage::ToolCalls { calls, .. } => Some((at, calls)),
            _ => None,
        });
    let Some((at, calls)) = last_calls else {
        return Vec::new();
    };
    let answered: HashSet<&str> = history[at + 1..]
        .iter()
        .filter_map(|msg| match msg {
            OrnoChatMessage::ToolResult { call_id, .. } => Some(call_id.as_str()),
            _ => None,
        })
        .collect();
    calls
        .iter()
        .filter(|call| !answered.contains(call.call_id.as_str()))
        .map(|call| call.call_id.clone())
        .collect()
}
