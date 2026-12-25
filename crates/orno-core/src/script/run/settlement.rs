//! External callback replies and atomic terminal-event settlement.

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::Instant;

use crate::control::BudgetScope;
use crate::events::redactor::RedactionSnapshot;
use crate::events::{Event, NodeFailure};
use crate::middleware::privacy::Boundary;

use super::super::usage::CallUsage;

/// The result sent back to an external callback client.
#[derive(Debug)]
pub struct ExternalReply {
    pub id: NonZeroU64,
    pub ok: bool,
    pub value: Value,
}

/// The outcome admitted by an external settlement publisher.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum SettlementDisposition {
    /// Preserve the runner's result, including failed command payloads.
    Original,
    /// Replace the original outcome with a typed privacy refusal.
    PrivacyBlocked,
}

#[derive(Debug)]
pub(crate) struct SettlementNotice {
    pub(crate) key: u64,
    pub(crate) disposition: Option<SettlementDisposition>,
}

#[derive(Debug)]
pub(crate) struct SettlementGate {
    notices: Mutex<Option<UnboundedSender<SettlementNotice>>>,
    budget: Arc<BudgetScope>,
    deadline: Instant,
}

impl SettlementGate {
    pub(crate) fn new(
        notices: UnboundedSender<SettlementNotice>,
        budget: Arc<BudgetScope>,
        deadline: Instant,
    ) -> Arc<Self> {
        Arc::new(Self {
            notices: Mutex::new(Some(notices)),
            budget,
            deadline,
        })
    }

    pub(crate) fn close(&self) {
        self.notices
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

/// A provisional node outcome, or a reply for a call rejected before admission.
#[derive(Debug)]
pub struct ExternalSettlement {
    reply: ExternalReply,
    terminal: Option<SettlementTerminal>,
}

#[derive(Debug)]
pub(crate) struct SettlementMeta {
    pub(crate) request_hash: String,
    pub(crate) usage: CallUsage,
}

#[derive(Debug)]
struct SettlementTerminal {
    event: Box<Event>,
    request_hash: String,
    usage: CallUsage,
    gate: Arc<SettlementGate>,
    key: Option<u64>,
}

impl ExternalSettlement {
    pub(crate) fn new(
        reply: ExternalReply,
        event: Event,
        meta: SettlementMeta,
        gate: Arc<SettlementGate>,
        key: u64,
    ) -> Self {
        Self {
            reply,
            terminal: Some(SettlementTerminal {
                event: Box::new(event),
                request_hash: meta.request_hash,
                usage: meta.usage,
                gate,
                key: Some(key),
            }),
        }
    }

    pub(super) fn rejected(reply: ExternalReply) -> Self {
        Self {
            reply,
            terminal: None,
        }
    }

    /// The runner's original reply before external admission.
    #[must_use]
    pub const fn reply(&self) -> &ExternalReply {
        &self.reply
    }

    /// Whether the publisher must settle a terminal node event with the reply.
    #[must_use]
    pub const fn has_terminal_event(&self) -> bool {
        self.terminal.is_some()
    }

    /// The request hash recorded for this call, if it became a node.
    #[must_use]
    pub fn request_hash(&self) -> Option<&str> {
        self.terminal
            .as_ref()
            .map(|terminal| terminal.request_hash.as_str())
    }

    /// The budget usage recorded for this call.
    #[must_use]
    pub fn usage(&self) -> CallUsage {
        self.terminal
            .as_ref()
            .map_or_else(CallUsage::default, |terminal| terminal.usage)
    }

    /// Consume the candidate for its reply. A pending terminal event goes to the runner.
    #[must_use]
    pub fn into_reply(self) -> ExternalReply {
        self.reply
    }

    /// The actual node identity assigned by the runner.
    /// Panics if the call was rejected before becoming a node.
    #[must_use]
    pub fn node_id(&self) -> &str {
        match self
            .terminal
            .as_ref()
            .expect("a node identity requires a terminal event")
            .event
            .as_ref()
        {
            Event::NodeFinished { node_id, .. } => node_id,
            _ => unreachable!("a settlement always carries a node finish"),
        }
    }

    /// The terminal event to publish for the chosen disposition.
    /// Panics if the call was rejected before becoming a node.
    #[must_use]
    pub fn node_finished(&self, disposition: SettlementDisposition) -> Event {
        self.terminal_event(disposition)
            .expect("the settlement has no terminal event")
    }

    /// The terminal event for the chosen disposition, if the call became a node.
    #[must_use]
    pub fn terminal_event(&self, disposition: SettlementDisposition) -> Option<Event> {
        let mut event = self.terminal.as_ref()?.event.as_ref().clone();
        if matches!(disposition, SettlementDisposition::PrivacyBlocked)
            && let Event::NodeFinished { ok, failure, .. } = &mut event
        {
            *ok = false;
            *failure = Some(NodeFailure::PrivacyBlocked);
        }
        Some(event)
    }

    /// Admit the frames synchronously after acquiring publication locks. Eventless replies use no gate.
    /// For a terminal event, report its disposition to the runner or return `Ok(false)` on retirement or limit.
    pub fn commit<E>(
        mut self,
        admit: impl FnOnce(&Self) -> Result<SettlementDisposition, E>,
    ) -> Result<bool, E> {
        let Some(terminal) = &self.terminal else {
            admit(&self)?;
            return Ok(true);
        };
        let gate = Arc::clone(&terminal.gate);
        let notices = gate.notices.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(notices) = notices.as_ref() else {
            return Ok(false);
        };
        // The publisher already holds its FIFO lock. Charges take only the root spend lock.
        let spend = gate.budget.lock_spend();
        if gate.budget.over_limit().is_some() || Instant::now() >= gate.deadline {
            return Ok(false);
        }
        let disposition = admit(&self)?;
        drop(spend);
        let key = self
            .terminal
            .as_mut()
            .and_then(|terminal| terminal.key.take())
            .expect("one admission per settlement");
        // The same gate orders notifications with admission and run teardown.
        drop(notices.send(SettlementNotice {
            key,
            disposition: Some(disposition),
        }));
        Ok(true)
    }

    /// Apply the current redaction snapshot to terminal diagnostics and presentation metadata.
    pub fn protect_terminal_fields(event: &mut Event, snapshot: &RedactionSnapshot<'_>) {
        let Event::NodeFinished {
            metadata, failure, ..
        } = event
        else {
            return;
        };
        let redact = |text: &mut String| {
            let mut value = Value::String(std::mem::take(text));
            snapshot.protect_json(&mut value, Boundary::Content);
            let Value::String(clean) = value else {
                unreachable!("redacting text preserves its JSON type");
            };
            *text = clean;
        };
        for text in [&mut metadata.phase, &mut metadata.label]
            .into_iter()
            .flatten()
        {
            redact(text);
        }
        match failure {
            Some(NodeFailure::ExecutorError { error }) => redact(error),
            Some(NodeFailure::ToolDenied {
                tool_name, reason, ..
            }) => {
                redact(tool_name);
                redact(reason);
            },
            Some(NodeFailure::ContextOverflow { reason } | NodeFailure::Cancelled { reason }) => {
                redact(reason);
            },
            Some(NodeFailure::OutputSchemaViolation { errors }) => {
                errors.iter_mut().for_each(redact);
            },
            Some(
                NodeFailure::NodePayloadFailure {
                    stderr_tail: Some(tail),
                    ..
                }
                | NodeFailure::TimedOut {
                    stderr_tail: Some(tail),
                    ..
                },
            ) => redact(tail),
            _ => {},
        }
    }
}

impl Drop for SettlementTerminal {
    fn drop(&mut self) {
        if let Some(key) = self.key.take()
            && let Some(notices) = self
                .gate
                .notices
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
        {
            drop(notices.send(SettlementNotice {
                key,
                disposition: None,
            }));
        }
    }
}
