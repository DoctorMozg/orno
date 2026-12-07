//! The conversation a run continues and the transcript it hands back:
//! seeding the history, closing calls left open, and paired tool turns.

use std::collections::HashSet;

use tracing::{debug, info};

use crate::agent::{AgentRequest, INTERRUPTED_TOOL_RESULT};
use crate::llm::{OrnoChatMessage, OrnoChatToolCall, ReasoningPart};

use super::LoopAgent;
use super::run::RunState;

/// One tool-call turn while its calls run. Every exit closes it into the
/// transcript, so the caller's next history never holds an unanswered call.
pub(super) struct OpenBatch {
    reasoning: Vec<ReasoningPart>,
    calls: Vec<OrnoChatToolCall>,
    pub(super) results: Vec<OrnoChatMessage>,
}

impl OpenBatch {
    pub(super) fn new(reasoning: Vec<ReasoningPart>, capacity: usize) -> Self {
        Self {
            reasoning,
            calls: Vec::with_capacity(capacity),
            results: Vec::with_capacity(capacity),
        }
    }

    pub(super) fn push(&mut self, call: OrnoChatToolCall, result: OrnoChatMessage) {
        self.calls.push(call);
        self.results.push(result);
    }

    /// The `ToolCalls` message followed by its results.
    pub(super) fn into_messages(self) -> impl Iterator<Item = OrnoChatMessage> {
        std::iter::once(OrnoChatMessage::tool_calls(self.calls, self.reasoning)).chain(self.results)
    }
}

impl RunState<'_> {
    /// One message, one source: the model's history and the transcript get
    /// the same bounded, protected copy.
    pub(super) fn push_turn(&mut self, msg: OrnoChatMessage) {
        self.transcript.push(msg.clone());
        self.history.push(msg);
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
    /// Closes `batch` after a failure: each of `all_calls` that did not finish
    /// gets an interrupted result.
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
        st.transcript.extend(batch.into_messages());
    }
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
