//! Keeps the conversation history under `max_message_history_bytes` by
//! dropping or summarizing its oldest turns.

mod prompt;

use std::slice;
use std::sync::Arc;

use tracing::{info, warn};

use crate::error::AgentError;
use crate::events::Event;
use crate::events::redactor::Keep;
use crate::llm::{LlmRequest, OrnoChatMessage};
use crate::middleware::{ResolvedMiddleware, compress};
use crate::pipeline::OnHistoryOverflow;

use super::LoopAgent;
use super::run::{RequestKind, RunState};
use prompt::{
    PROMPT_TAIL, SummaryRoom, is_size_refusal, prompt_head, summary_prompt, summary_units,
    write_turns,
};

/// Opens the message that replaces summarized turns, so the model knows
/// the text is a digest written by orno and not a user request.
const SUMMARY_HEADER: &str = "[orno: summary of earlier turns, removed to keep the \
                              conversation under max_message_history_bytes]";

const SUMMARIZER_SYSTEM: &str = "You compress the earlier part of an AI agent's working \
     conversation so the agent can carry on with its task without it. Keep what the agent \
     will still need: files, paths and URLs it looked at, commands it ran and their outcomes, \
     findings, decisions, errors, and what is left to do. Drop raw tool output that is no \
     longer needed. If the turns open with an earlier summary, merge it into yours. Reply \
     with the summary only, as terse prose or bullet points.";

/// The summarizer needs the task's gist to judge what matters, not a
/// second copy of a prompt that may be a whole diff.
const TASK_EXCERPT_BYTES: usize = 8 * 1024;

/// Rough bytes per token, used only to turn the summary's byte budget
/// into a completion cap.
const BYTES_PER_TOKEN: usize = 4;

impl LoopAgent {
    /// Applies `on_history_overflow` when the history is over the cap.
    pub(super) async fn compact_history(&self, st: &mut RunState<'_>) -> Result<(), AgentError> {
        let Some(cap) = st.ctx.req.policy.max_message_history_bytes else {
            return Ok(());
        };
        let bytes_before = st.conversation.history.bytes();
        if bytes_before <= cap {
            return Ok(());
        }
        let strategy = st.ctx.req.policy.on_history_overflow;
        let target = match strategy {
            OnHistoryOverflow::Truncate => cap,
            // Half the cap leaves room for the summary and for several
            // turns before the next summary call.
            OnHistoryOverflow::Summarize => cap / 2,
        };
        let Some((evicted, evicted_seeded)) = st.conversation.evict_to(target) else {
            return Ok(());
        };
        if strategy == OnHistoryOverflow::Summarize {
            self.summarize(st, &evicted, (cap / 8, evicted_seeded))
                .await?;
        }

        let bytes_after = st.conversation.history.bytes();
        match strategy {
            OnHistoryOverflow::Truncate => warn!(
                node.id = %st.ctx.node_id,
                cap_bytes = cap,
                bytes_before,
                bytes_after,
                evicted_messages = evicted.len(),
                "message history truncated to stay within cap",
            ),
            OnHistoryOverflow::Summarize => info!(
                node.id = %st.ctx.node_id,
                cap_bytes = cap,
                bytes_before,
                bytes_after,
                evicted_messages = evicted.len(),
                "message history summarized to stay within cap",
            ),
        }
        self.config
            .sink
            .record(Event::HistoryCompacted {
                run_id: st.ctx.run_id.to_string(),
                node_id: st.ctx.node_id.to_string(),
                strategy: strategy.as_str().to_string(),
                evicted_messages: evicted.len() as u64,
                bytes_before: bytes_before as u64,
                bytes_after: bytes_after as u64,
                cap_bytes: cap as u64,
            })
            .await;
        Ok(())
    }

    /// One tool-less call to the agent's own model that condenses
    /// `evicted` into at most `max_bytes` of text.
    async fn summarize(
        &self,
        st: &mut RunState<'_>,
        evicted: &[OrnoChatMessage],
        (max_bytes, seeded_prefix_len): (usize, usize),
    ) -> Result<(), AgentError> {
        let req = st.ctx.req;
        let ceiling = u32::try_from((max_bytes / BYTES_PER_TOKEN).max(1)).unwrap_or(u32::MAX);
        let ceiling = req
            .policy
            .max_output_tokens
            .map_or(ceiling, |max| max.min(ceiling));
        let middleware = &req.middleware;
        let task = self.summary_task(middleware, &req.initial_prompt)?;
        let mut llm_req = LlmRequest {
            provider: Arc::clone(&req.provider),
            model: Arc::clone(&req.model),
            effort: req.effort,
            prompt: Arc::from(""),
            system: Some(Arc::from(SUMMARIZER_SYSTEM)),
            temperature: None,
            max_tokens: st.turn_budget().completion_cap(Some(ceiling))?,
            messages: Arc::new(Vec::new()),
            tools: Arc::new(Vec::new()),
            // A one-off summary has no later request to reuse its prefix.
            prompt_cache: None,
            endpoint: req.endpoint.clone(),
            retry: req.retry,
            deadline: req.deadline,
            cache_telemetry: middleware.cache_telemetry.is_some(),
        };
        let compressed;
        let evicted = if middleware.compression.is_some() {
            // Compress the structured turns while the result still has its matching tool call.
            llm_req.messages = Arc::new(evicted.to_vec());
            compress::apply_to_history(&mut llm_req, 0, seeded_prefix_len, |name, seeded| {
                self.verbatim_tool_output(&st.ctx, name, seeded)
            });
            compressed = std::mem::take(&mut llm_req.messages);
            compressed.as_slice()
        } else {
            evicted
        };
        llm_req.prompt = if middleware.pii.is_some() || middleware.context_budget.is_some() {
            Arc::from(self.bounded_summary_prompt(st, &llm_req, &task, evicted)?)
        } else {
            Arc::from(summary_prompt(&task, evicted))
        };
        let response = self.send_llm(st, llm_req, RequestKind::Summary).await?;
        let summary = self
            .config
            .redactor
            .redact_bounded(&response.content, max_bytes, Keep::Head);
        st.conversation
            .prepend_summary(OrnoChatMessage::user(format!(
                "{SUMMARY_HEADER}\n\n{summary}"
            )));
        Ok(())
    }

    fn summary_task(
        &self,
        middleware: &ResolvedMiddleware,
        prompt: &str,
    ) -> Result<String, AgentError> {
        if middleware.pii.is_some() {
            let mut task = prompt.to_owned();
            self.guard.protect_text(middleware, &mut task)?;
            Ok(crate::events::truncate_excerpt(&task, TASK_EXCERPT_BYTES))
        } else {
            Ok(self
                .config
                .redactor
                .redact_bounded(prompt, TASK_EXCERPT_BYTES, Keep::Head))
        }
    }

    /// The task and the newest whole evicted units that fit the privacy payload cap and the
    /// context window; when not even the newest fits, the call fails before any request.
    /// Each unit is protected on its own; `send_llm` protects the joined prompt once more.
    fn bounded_summary_prompt(
        &self,
        st: &RunState<'_>,
        frame: &LlmRequest,
        task: &str,
        evicted: &[OrnoChatMessage],
    ) -> Result<String, AgentError> {
        let middleware = &st.ctx.req.middleware;
        let head = prompt_head(task);
        let mut room = SummaryRoom::new(self, st, frame, &head)?;
        let mut kept = Vec::new();
        let units = summary_units(evicted);
        for unit in units.iter().rev() {
            // A message past the privacy cap is a size refusal like a unit past the room left.
            let taken = self
                .unit_text(middleware, unit)
                .and_then(|text| room.take(&text).map(|()| text));
            match taken {
                Ok(text) => kept.push(text),
                Err(refusal) if kept.is_empty() || !is_size_refusal(&refusal) => {
                    return Err(refusal);
                },
                Err(_) => break,
            }
        }
        if kept.len() < units.len() {
            warn!(
                node.id = %st.ctx.node_id,
                summarized_units = kept.len(),
                dropped_units = units.len() - kept.len(),
                "older evicted turns do not fit the summary request and are left out",
            );
        }
        let mut prompt = head;
        for text in kept.iter().rev() {
            prompt.push_str(text);
        }
        prompt.push_str(PROMPT_TAIL);
        Ok(prompt)
    }

    /// One unit flattened, each message protected on its own first.
    fn unit_text(
        &self,
        middleware: &ResolvedMiddleware,
        unit: &[OrnoChatMessage],
    ) -> Result<String, AgentError> {
        let mut text = String::new();
        if middleware.pii.is_none() {
            write_turns(&mut text, unit);
            return Ok(text);
        }
        for message in unit {
            // `write_turns` leaves reasoning out of the prompt, so it needs no check.
            let protected = self.guard.protected_message(middleware, message)?;
            write_turns(
                &mut text,
                slice::from_ref(protected.as_ref().unwrap_or(message)),
            );
        }
        Ok(text)
    }
}

#[cfg(test)]
mod tests;
