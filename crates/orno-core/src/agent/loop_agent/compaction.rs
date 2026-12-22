//! Keeps the conversation history under `max_message_history_bytes` by
//! dropping or summarizing its oldest turns.

use std::fmt::Write as _;
use std::slice;
use std::sync::Arc;

use serde_json::Value;
use tracing::{info, warn};

use crate::error::AgentError;
use crate::events::Event;
use crate::events::redactor::Keep;
use crate::llm::{ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, RawBlock};
use crate::middleware::budget::{
    ContextBudgetError, ContextFit, check_capacity, evictable_history_units,
};
use crate::middleware::privacy::{BlockReason, Decision, Disposition, MAX_PAYLOAD_BYTES};
use crate::middleware::{ResolvedMiddleware, compress};
use crate::pipeline::OnHistoryOverflow;

use super::LoopAgent;
use super::run::{RequestKind, RunState};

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

const PROMPT_TAIL: &str = "</turns>\n\nWrite the summary of these turns.";

impl LoopAgent {
    /// Applies `on_history_overflow` when the history is over the cap.
    pub(super) async fn compact_history(&self, st: &mut RunState<'_>) -> Result<(), AgentError> {
        let Some(cap) = st.req.policy.max_message_history_bytes else {
            return Ok(());
        };
        let bytes_before = st.history.bytes();
        if bytes_before <= cap {
            return Ok(());
        }
        // Eviction skips the pinned task even when its range includes later live turns.
        let seeded = st.seeded_prefix_len;
        let seeded_pin = st.history.pinned().is_some_and(|pin| pin < seeded);
        let unpinned_seeded = seeded - usize::from(seeded_pin);
        let strategy = st.req.policy.on_history_overflow;
        let evicted = match strategy {
            OnHistoryOverflow::Truncate => st.history.evict_to(cap),
            // Half the cap leaves room for the summary and for several
            // turns before the next summary call.
            OnHistoryOverflow::Summarize => st.history.evict_to(cap / 2),
        };
        if evicted.is_empty() {
            return Ok(());
        }
        // The history lost its head, so the context cut no longer points at a turn boundary.
        st.context.reset_cut();
        let evicted_seeded = evicted.len().min(unpinned_seeded);
        st.seeded_prefix_len -= evicted_seeded;
        if strategy == OnHistoryOverflow::Summarize {
            self.summarize(st, &evicted, (cap / 8, evicted_seeded))
                .await?;
        }

        let bytes_after = st.history.bytes();
        match strategy {
            OnHistoryOverflow::Truncate => warn!(
                node.id = %st.node_id,
                cap_bytes = cap,
                bytes_before,
                bytes_after,
                evicted_messages = evicted.len(),
                "message history truncated to stay within cap",
            ),
            OnHistoryOverflow::Summarize => info!(
                node.id = %st.node_id,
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
                run_id: st.run_id.to_string(),
                node_id: st.node_id.to_string(),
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
        let ceiling = u32::try_from((max_bytes / BYTES_PER_TOKEN).max(1)).unwrap_or(u32::MAX);
        let ceiling = st
            .req
            .policy
            .max_output_tokens
            .map_or(ceiling, |max| max.min(ceiling));
        let middleware = &st.req.middleware;
        let task = self.summary_task(middleware, &st.req.initial_prompt)?;
        let mut llm_req = LlmRequest {
            provider: Arc::clone(&st.req.provider),
            model: Arc::clone(&st.req.model),
            effort: st.req.effort,
            prompt: Arc::from(""),
            system: Some(Arc::from(SUMMARIZER_SYSTEM)),
            temperature: None,
            max_tokens: Self::completion_cap(st, Some(ceiling))?,
            messages: Arc::new(Vec::new()),
            tools: Arc::new(Vec::new()),
            // A one-off summary has no later request to reuse its prefix.
            prompt_cache: None,
            endpoint: st.req.endpoint.clone(),
            retry: st.req.retry,
            deadline: st.req.deadline,
            cache_telemetry: middleware.cache_telemetry.is_some(),
        };
        let compressed;
        let evicted = if middleware.compression.is_some() {
            // Compress the structured turns while the result still has its matching tool call.
            llm_req.messages = Arc::new(evicted.to_vec());
            compress::apply_to_history(&mut llm_req, 0, seeded_prefix_len, |name, seeded| {
                self.verbatim_tool_output(st, name, seeded)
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
        st.seeded_prefix_len += 1;
        st.history.push_front(OrnoChatMessage::user(format!(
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
            self.protect_text(middleware, &mut task)?;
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
        let middleware = &st.req.middleware;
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
                node.id = %st.node_id,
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
            let protected = self.protected_message(middleware, message)?;
            write_turns(
                &mut text,
                slice::from_ref(protected.as_ref().unwrap_or(message)),
            );
        }
        Ok(text)
    }
}

/// What is left of the summary request's byte and context budgets.
struct SummaryRoom<'a> {
    bytes_left: usize,
    window: Option<SummaryWindow<'a>>,
}

/// The context window measured with the transport's own estimator and calibration.
struct SummaryWindow<'a> {
    transport: &'a dyn LlmTransport,
    context: &'a ContextFit,
    frame: LlmRequest,
    empty_bytes: usize,
    input_bytes: usize,
    available_tokens: u32,
}

impl<'a> SummaryRoom<'a> {
    /// Fails with a typed overflow, before any request, when the fixed prompt cannot fit.
    fn new(
        agent: &'a LoopAgent,
        st: &'a RunState<'_>,
        frame: &LlmRequest,
        head: &str,
    ) -> Result<Self, AgentError> {
        let transport = agent.config.transport.as_ref();
        let context = &st.context;
        let fixed = head.len() + PROMPT_TAIL.len();
        // The joined prompt is protected as one text, which privacy refuses past its cap.
        let byte_cap = if st.req.middleware.pii.is_some() {
            MAX_PAYLOAD_BYTES
        } else {
            usize::MAX
        };
        let window = st
            .req
            .middleware
            .context_budget
            .as_ref()
            .map(|settings| {
                check_capacity(frame, settings).map_err(AgentError::ContextOverflow)?;
                let mut frame = frame.clone();
                frame.prompt = Arc::from(format!("{head}{PROMPT_TAIL}"));
                let input_bytes = transport.estimate_input_bytes(&frame);
                let estimated_input_tokens = context.estimate(&frame, &|_| input_bytes);
                let available_tokens = settings.window_tokens - settings.completion_reserve;
                if estimated_input_tokens > available_tokens {
                    return Err(overflow(estimated_input_tokens, available_tokens));
                }
                frame.prompt = Arc::from("");
                let empty_bytes = transport.estimate_input_bytes(&frame);
                Ok(SummaryWindow {
                    transport,
                    context,
                    frame,
                    empty_bytes,
                    input_bytes,
                    available_tokens,
                })
            })
            .transpose()?;
        Ok(Self {
            bytes_left: byte_cap.saturating_sub(fixed),
            window,
        })
    }

    /// Reserves room for `text`, or returns the error sending it would end in.
    fn take(&mut self, text: &str) -> Result<(), AgentError> {
        if text.len() > self.bytes_left {
            return Err(AgentError::PrivacyBlocked {
                decision: Decision {
                    disposition: Disposition::Blocked(BlockReason::Limit),
                    rules: Vec::new(),
                },
            });
        }
        if let Some(window) = &mut self.window {
            window.take(text)?;
        }
        self.bytes_left -= text.len();
        Ok(())
    }
}

impl SummaryWindow<'_> {
    fn take(&mut self, text: &str) -> Result<(), AgentError> {
        let mut alone = self.frame.clone();
        alone.prompt = Arc::from(text);
        let added = self
            .transport
            .estimate_input_bytes(&alone)
            .saturating_sub(self.empty_bytes);
        let input_bytes = self.input_bytes + added;
        let estimated_input_tokens = self.context.estimate(&self.frame, &|_| input_bytes);
        if estimated_input_tokens > self.available_tokens {
            return Err(overflow(estimated_input_tokens, self.available_tokens));
        }
        self.input_bytes = input_bytes;
        Ok(())
    }
}

fn is_size_refusal(err: &AgentError) -> bool {
    match err {
        AgentError::PrivacyBlocked { decision } => {
            decision.disposition == Disposition::Blocked(BlockReason::Limit)
        },
        AgentError::ContextOverflow(_) => true,
        _ => false,
    }
}

fn overflow(estimated_input_tokens: u32, available_input_tokens: u32) -> AgentError {
    AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow {
        estimated_input_tokens,
        available_input_tokens,
    })
}

/// Evicted messages split into whole units, oldest first: a call batch with its results, or one message.
fn summary_units(evicted: &[OrnoChatMessage]) -> Vec<&[OrnoChatMessage]> {
    let mut units: Vec<_> = evictable_history_units(evicted, None)
        .map(|(_, unit)| unit)
        .collect();
    let covered = units.iter().map(|unit| unit.len()).sum::<usize>();
    if covered < evicted.len() {
        // The iterator holds back the newest unit; here it is evicted too.
        units.push(&evicted[covered..]);
    }
    units
}

fn prompt_head(task: &str) -> String {
    format!("The agent's task:\n<task>\n{task}\n</task>\n\nEarlier turns, oldest first:\n<turns>\n")
}

/// The task plus the evicted turns as plain text. Flattening sidesteps
/// providers' rules on how tool calls and results must pair up.
fn summary_prompt(task: &str, evicted: &[OrnoChatMessage]) -> String {
    let mut out = prompt_head(task);
    write_turns(&mut out, evicted);
    out.push_str(PROMPT_TAIL);
    out
}

fn write_turns(out: &mut String, evicted: &[OrnoChatMessage]) {
    for msg in evicted {
        // No catch-all: a new message kind must fail to compile here
        // rather than vanish from the summary.
        match msg {
            OrnoChatMessage::User { content, images } => {
                let _ = writeln!(out, "USER:\n{content}\n");
                write_images(out, images);
            },
            OrnoChatMessage::Assistant { content, raw, .. } => {
                write_raw_blocks(out, raw);
                let _ = writeln!(out, "ASSISTANT:\n{content}\n");
            },
            OrnoChatMessage::ToolCalls {
                calls,
                content,
                raw,
                ..
            } => {
                write_raw_blocks(out, raw);
                if !content.is_empty() {
                    let _ = writeln!(out, "ASSISTANT:\n{content}\n");
                }
                for c in calls {
                    let _ = writeln!(
                        out,
                        "TOOL CALL {} {}({})\n",
                        c.call_id, c.fn_name, c.fn_arguments
                    );
                }
            },
            OrnoChatMessage::ToolResult {
                call_id,
                content,
                images,
            } => {
                let _ = writeln!(out, "TOOL RESULT {call_id}:\n{content}\n");
                write_images(out, images);
            },
        }
    }
}

/// Names each image by type and size; the summarizer gets no image data.
fn write_images(out: &mut String, images: &[ImagePart]) {
    for image in images {
        let _ = writeln!(
            out,
            "[image {}, {} bytes]\n",
            image.media_type,
            image.byte_len()
        );
    }
}

/// Names each raw block by type only; its payload is opaque provider data.
fn write_raw_blocks(out: &mut String, raw: &[RawBlock]) {
    for block in raw {
        let kind = block
            .data
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("untyped");
        let _ = writeln!(out, "RAW BLOCK {kind}\n");
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::summary_prompt;
    use crate::llm::{OrnoChatMessage, OrnoChatToolCall, RawBlock};

    fn raw(data: Value) -> RawBlock {
        RawBlock {
            provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
            data,
        }
    }

    #[test]
    fn summary_prompt_names_each_raw_block() {
        let evicted = vec![
            OrnoChatMessage::ToolCalls {
                calls: vec![OrnoChatToolCall {
                    call_id: "c1".into(),
                    fn_name: "Read".into(),
                    fn_arguments: json!({"path": "a"}),
                }],
                content: String::new(),
                reasoning: Vec::new(),
                raw: vec![raw(json!({"type": "server_tool_use", "id": "srvtoolu_1"}))],
            },
            OrnoChatMessage::tool_result("c1", "file a"),
            OrnoChatMessage::Assistant {
                content: "Found it.".into(),
                reasoning: Vec::new(),
                raw: vec![raw(
                    json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1"}),
                )],
            },
        ];

        let prompt = summary_prompt("search for q", &evicted);

        for line in [
            "RAW BLOCK server_tool_use",
            "RAW BLOCK web_search_tool_result",
            "TOOL CALL c1 Read",
            "ASSISTANT:\nFound it.",
        ] {
            assert!(prompt.contains(line), "missing {line:?} in {prompt}");
        }
    }
}
