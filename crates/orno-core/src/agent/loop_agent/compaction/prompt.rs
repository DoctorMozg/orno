//! Summary prompt formatting and byte/context-window budget tracking.

use std::fmt::Write as _;
use std::sync::Arc;

use serde_json::Value;

use crate::error::AgentError;
use crate::llm::{ImagePart, LlmRequest, LlmTransport, OrnoChatMessage, RawBlock};
use crate::middleware::budget::{
    ContextBudgetError, ContextFit, check_capacity, evictable_history_units,
};
use crate::middleware::privacy::{BlockReason, Decision, Disposition, MAX_PAYLOAD_BYTES};

use super::super::LoopAgent;
use super::super::run::RunState;

pub(super) const PROMPT_TAIL: &str = "</turns>\n\nWrite the summary of these turns.";

/// What is left of the summary request's byte and context budgets.
pub(super) struct SummaryRoom<'a> {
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
    pub(super) fn new(
        agent: &'a LoopAgent,
        st: &'a RunState<'_>,
        frame: &LlmRequest,
        head: &str,
    ) -> Result<Self, AgentError> {
        let transport = agent.config.transport.as_ref();
        let context = &st.conversation.context;
        let fixed = head.len() + PROMPT_TAIL.len();
        // The joined prompt is protected as one text, which privacy refuses past its cap.
        let byte_cap = if st.ctx.req.middleware.pii.is_some() {
            MAX_PAYLOAD_BYTES
        } else {
            usize::MAX
        };
        let window = st
            .ctx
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
    pub(super) fn take(&mut self, text: &str) -> Result<(), AgentError> {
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

pub(super) fn is_size_refusal(err: &AgentError) -> bool {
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
pub(super) fn summary_units(evicted: &[OrnoChatMessage]) -> Vec<&[OrnoChatMessage]> {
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

pub(super) fn prompt_head(task: &str) -> String {
    format!("The agent's task:\n<task>\n{task}\n</task>\n\nEarlier turns, oldest first:\n<turns>\n")
}

/// The task plus the evicted turns as plain text. Flattening sidesteps
/// providers' rules on how tool calls and results must pair up.
pub(super) fn summary_prompt(task: &str, evicted: &[OrnoChatMessage]) -> String {
    let mut out = prompt_head(task);
    write_turns(&mut out, evicted);
    out.push_str(PROMPT_TAIL);
    out
}

pub(super) fn write_turns(out: &mut String, evicted: &[OrnoChatMessage]) {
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
