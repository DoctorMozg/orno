//! The run phase: how `run()` reaches agents and commands.
//!
//! The VM thread turns each `ctx.agent.*` / `ctx.cmd.*` call into a
//! [`HostCall`] on a channel and parks the JS promise. The owner answers a
//! call from any task, and the answer lands back on the VM thread, which
//! settles the promise. Nothing here knows what an agent or a command is.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::time::Instant;

use crate::agent::BudgetScope;
use crate::error::ScriptError;
use crate::events::redactor::RedactionSnapshot;
use crate::events::{CallMetadata, Event, NodeFailure};
use crate::execution::CallUsage;
use crate::middleware::privacy::Boundary;
use crate::node::{CallControls, CustomNodeRequest};

use super::Request;

/// What a host call targets. All calls share one namespace of node IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HostKind {
    Agent,
    Cmd,
    Worktree,
    Merge,
    /// A trusted Rust executor reached through [`HostCall::external_custom`].
    Custom,
}

impl HostKind {
    /// The base kind string. Admitted custom nodes publish `custom/<name>`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Cmd => "cmd",
            Self::Worktree => "worktree",
            Self::Merge => "merge",
            Self::Custom => "custom",
        }
    }
}

/// One call the script made. Dropping it unanswered leaves the promise
/// pending, which is what a run being torn down wants.
#[derive(Debug)]
pub struct HostCall {
    pub kind: HostKind,
    /// The bare custom name, declared agent or command name, or Git operation name.
    pub name: String,
    /// 1-based position among calls to this target.
    pub seq: u32,
    /// What the script passed: `{ prompt, timeout_secs?, workspace? }` for an
    /// agent, `{ args, stdin?, env?, timeout_secs?, workspace? }` for a
    /// command (`workspace` is `{ name, path }`),
    /// `{ name, base }` for a worktree and `{ into, branches, verify?, message? }`
    /// for a merge. A custom call carries opaque JSON.
    pub payload: Value,
    /// Phase and label for events, separate from the request payload.
    pub metadata: CallMetadata,
    /// Boxed so a plain call does not carry the structured input inline.
    pub(crate) agent_input: Option<Box<AgentInput>>,
    pub(crate) controls: CallControls,
    reply: Replier,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AgentInput {
    pub(crate) json: String,
    pub(crate) inspectable: bool,
    tag: String,
    pub(crate) prompt: String,
}

impl AgentInput {
    pub(crate) fn tag(&self) -> &str {
        &self.tag
    }

    pub(crate) fn fence(&self, prompt: &str, json: &str) -> String {
        let tag = &self.tag;
        format!("{prompt}\n\n<{tag}>\n{json}\n</{tag}>")
    }
}

#[derive(Debug)]
enum Replier {
    Vm {
        epoch: u64,
        id: u32,
        requests: mpsc::Sender<Request>,
    },
    External {
        id: NonZeroU64,
        replies: UnboundedSender<ExternalReply>,
    },
    Custom {
        id: NonZeroU64,
        replies: UnboundedSender<ExternalReply>,
        timeout: Option<Duration>,
    },
    Settlement {
        id: NonZeroU64,
        candidates: UnboundedSender<ExternalSettlement>,
        fallback_replies: Option<UnboundedSender<ExternalReply>>,
    },
}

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

    fn rejected(reply: ExternalReply) -> Self {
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

impl HostCall {
    /// Create a host call from an external callback.
    pub fn external(
        id: NonZeroU64,
        request: CallRequest,
        replies: UnboundedSender<ExternalReply>,
    ) -> Result<Self, ScriptError> {
        Self::external_call(request, Replier::External { id, replies })
    }

    /// Create an external call whose publisher commits its terminal event and reply together.
    /// Live unrecorded runs offer candidates. For recording or replay, attach
    /// [`Self::with_immediate_replies`] to receive the direct reply.
    pub fn external_with_settlement(
        id: NonZeroU64,
        request: CallRequest,
        candidates: UnboundedSender<ExternalSettlement>,
    ) -> Result<Self, ScriptError> {
        Self::external_call(
            request,
            Replier::Settlement {
                id,
                candidates,
                fallback_replies: None,
            },
        )
    }

    /// Route direct settlements to `replies` when the runner bypasses candidates.
    #[must_use]
    pub fn with_immediate_replies(mut self, replies: UnboundedSender<ExternalReply>) -> Self {
        if let Replier::Settlement {
            fallback_replies, ..
        } = &mut self.reply
        {
            *fallback_replies = Some(replies);
        }
        self
    }

    /// Create a Rust-only call with an immediate external reply.
    ///
    /// # Errors
    /// Rejects an invalid or reserved name, a zero sequence, or a zero timeout.
    #[must_use = "submit the resulting call to the runner"]
    pub fn external_custom(
        id: NonZeroU64,
        request: CustomNodeRequest,
        seq: u32,
        timeout: Option<Duration>,
        replies: UnboundedSender<ExternalReply>,
    ) -> Result<Self, ScriptError> {
        Self::validate_custom(&request.name, seq, timeout)?;
        Ok(Self::new(
            CallRequest {
                kind: HostKind::Custom,
                name: request.name,
                seq,
                payload: request.payload,
                metadata: CallMetadata::default(),
            },
            None,
            Replier::Custom {
                id,
                replies,
                timeout,
            },
        ))
    }

    fn external_call(mut request: CallRequest, reply: Replier) -> Result<Self, ScriptError> {
        if request.kind == HostKind::Custom {
            return Err(Self::custom_provenance_error());
        }
        let agent_input = if request.kind == HostKind::Agent {
            prepare_external_input(&mut request.payload)?
        } else {
            None
        };
        Ok(Self::new(request, agent_input, reply))
    }

    fn validate_custom(name: &str, seq: u32, timeout: Option<Duration>) -> Result<(), ScriptError> {
        CustomNodeRequest::validate_name(name)
            .map_err(|reason| ScriptError::Engine(format!("invalid custom call: {reason}")))?;
        if seq == 0 {
            return Err(ScriptError::Engine(
                "custom call sequence must be positive".into(),
            ));
        }
        if timeout == Some(Duration::ZERO) {
            return Err(ScriptError::Engine(
                "custom call timeout must be positive".into(),
            ));
        }
        Ok(())
    }

    fn custom_provenance_error() -> ScriptError {
        ScriptError::Engine("custom calls require HostCall::external_custom".into())
    }

    pub(crate) fn validate_ingress(&self) -> Result<(), ScriptError> {
        match (self.kind, &self.reply) {
            (HostKind::Custom, Replier::Custom { timeout, .. }) => {
                Self::validate_custom(&self.name, self.seq, *timeout)
            },
            (HostKind::Custom, _) | (_, Replier::Custom { .. }) => {
                Err(Self::custom_provenance_error())
            },
            _ => Ok(()),
        }
    }

    pub(crate) fn custom_timeout(&self) -> Option<Duration> {
        match &self.reply {
            Replier::Custom { timeout, .. } => *timeout,
            _ => None,
        }
    }

    pub(crate) fn settlement(&self) -> Option<(NonZeroU64, &UnboundedSender<ExternalSettlement>)> {
        match &self.reply {
            Replier::Settlement { id, candidates, .. } => Some((*id, candidates)),
            _ => None,
        }
    }

    fn new(request: CallRequest, agent_input: Option<AgentInput>, reply: Replier) -> Self {
        Self {
            kind: request.kind,
            name: request.name,
            seq: request.seq,
            payload: request.payload,
            metadata: request.metadata,
            agent_input: agent_input.map(Box::new),
            controls: CallControls::default(),
            reply,
        }
    }

    /// The same call with the caller's `controls`, such as a cancel signal; only an
    /// agent call honors them.
    #[must_use]
    pub fn with_controls(mut self, controls: CallControls) -> Self {
        self.controls = controls;
        self
    }

    pub(crate) const IDENTITY_REFUSAL_PREFIX: &str = "privacy-refusal:";

    /// The requested node ID, before privacy admission.
    #[must_use]
    pub fn node_id(&self) -> String {
        if self.kind == HostKind::Custom {
            format!("custom/{}#{}", self.name, self.seq)
        } else {
            format!("{}#{}", self.name, self.seq)
        }
    }

    pub(crate) fn node_kind(&self, identity_blocked: bool) -> String {
        if self.kind == HostKind::Custom && !identity_blocked {
            format!("custom/{}", self.name)
        } else {
            self.kind.as_str().to_owned()
        }
    }

    /// A stable refusal ID outside the namespace of named calls.
    pub(crate) fn identity_refusal_id(&self) -> String {
        format!("{}{}", Self::IDENTITY_REFUSAL_PREFIX, self.reply.id())
    }

    /// Resolve the script's promise with `value`.
    pub fn resolve(self, value: &Value) {
        self.reply.send(true, value);
    }

    /// Reject the script's promise with an `OrnoError` built from `detail`
    /// (`kind` and `message`, plus any extra fields).
    pub fn reject(self, detail: &Value) {
        self.reply.send(false, detail);
    }
}

impl Replier {
    fn id(&self) -> u64 {
        match self {
            Self::Vm { id, .. } => u64::from(*id),
            Self::External { id, .. } | Self::Custom { id, .. } | Self::Settlement { id, .. } => {
                id.get()
            },
        }
    }

    fn send(self, ok: bool, value: &Value) {
        let correlation_id = self.id();
        let sent = match self {
            Self::Vm {
                epoch,
                id,
                requests,
            } => requests
                .send(Request::Reply(Reply {
                    epoch,
                    id,
                    ok,
                    json: value.to_string(),
                }))
                .is_ok(),
            Self::External { id, replies }
            | Self::Custom { id, replies, .. }
            | Self::Settlement {
                id,
                fallback_replies: Some(replies),
                ..
            } => replies
                .send(ExternalReply {
                    id,
                    ok,
                    value: value.clone(),
                })
                .is_ok(),
            Self::Settlement { id, candidates, .. } if !ok => candidates
                .send(ExternalSettlement::rejected(ExternalReply {
                    id,
                    ok,
                    value: value.clone(),
                }))
                .is_ok(),
            Self::Settlement { .. } => false,
        };
        if !sent {
            tracing::debug!(
                call.id = correlation_id,
                "the script runtime is gone; dropping a host-call answer"
            );
        }
    }
}

fn prepare_external_input(payload: &mut Value) -> Result<Option<AgentInput>, ScriptError> {
    let params = payload
        .as_object_mut()
        .ok_or_else(|| ScriptError::Engine("SDK agent payload must be an object".to_string()))?;
    let Some(input) = params.remove("input") else {
        return Ok(None);
    };
    let prompt = params
        .get_mut("prompt")
        .ok_or_else(|| ScriptError::Engine("SDK agent call needs a prompt".to_string()))?;
    let text = prompt
        .as_str()
        .ok_or_else(|| ScriptError::Engine("SDK agent prompt must be a string".to_string()))?;
    let input = AgentInput {
        prompt: text.to_string(),
        json: input.to_string(),
        inspectable: true,
        tag: format!("untrusted-{}", crate::execution::new_run_id()),
    };
    // Keep the structured input for field rules and the rendered prompt for ordinary calls.
    *prompt = Value::String(input.fence(&input.prompt, &input.json));
    Ok(Some(input))
}

/// An answer on its way to the VM thread.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) epoch: u64,
    pub(crate) id: u32,
    pub(crate) ok: bool,
    pub(crate) json: String,
}

/// What reaches the owner of a run, in order. `Finished` is always last.
#[derive(Debug)]
#[non_exhaustive]
pub enum ScriptEvent {
    Call(HostCall),
    /// `run()` settled: the JSON it returned (`None` for `undefined`), or why it failed.
    Finished(Result<Option<Value>, ScriptError>),
}

/// The original structure of a non-Error throw, when it can be inspected.
pub(crate) enum Thrown {
    Json(Value),
    Opaque,
}

pub(crate) struct RunEvent {
    pub(crate) event: ScriptEvent,
    pub(crate) thrown: Option<Thrown>,
}

/// Inputs of one run.
#[derive(Debug, Clone)]
pub struct RunParams {
    /// Exactly the declared `env` names.
    pub env: BTreeMap<String, String>,
    pub run_id: String,
    /// What `Date` reads for the whole run, in ms since the epoch.
    pub clock_ms: f64,
    /// Wall-clock limit on the script's own execution.
    pub timeout: Duration,
    /// Names reachable as `ctx.agent.<name>`.
    pub agents: Vec<String>,
    /// Names reachable as `ctx.cmd.<name>`.
    pub commands: Vec<String>,
    /// Whether `ctx.worktree` exists, which is whether the spec declares `git`.
    pub worktrees: bool,
}

pub(crate) struct RunRequest {
    pub(crate) epoch: u64,
    pub(crate) params: RunParams,
    pub(crate) link: RunLink,
    pub(crate) cancel: Arc<AtomicBool>,
}

/// The VM thread's ends of a run's channels.
#[derive(Clone)]
pub(crate) struct RunLink {
    pub(crate) epoch: u64,
    pub(crate) events: UnboundedSender<RunEvent>,
    pub(crate) requests: mpsc::Sender<Request>,
}

/// A call as the script made it, before the host owns its answer.
pub struct CallRequest {
    pub kind: HostKind,
    pub name: String,
    pub seq: u32,
    pub payload: Value,
    pub metadata: CallMetadata,
}

impl RunLink {
    pub(crate) fn call(&self, id: u32, request: CallRequest, agent_input: Option<AgentInput>) {
        let call = HostCall::new(
            request,
            agent_input,
            Replier::Vm {
                epoch: self.epoch,
                id,
                requests: self.requests.clone(),
            },
        );
        let event = RunEvent {
            event: ScriptEvent::Call(call),
            thrown: None,
        };
        if self.events.send(event).is_err() {
            tracing::debug!("the run's owner is gone; dropping a host call");
        }
    }

    pub(crate) fn finish(
        &self,
        result: Result<Option<Value>, ScriptError>,
        thrown: Option<Thrown>,
    ) {
        let event = RunEvent {
            event: ScriptEvent::Finished(result),
            thrown,
        };
        if self.events.send(event).is_err() {
            tracing::debug!("the run's owner is gone; dropping the run result");
        }
    }
}

/// A run in progress. Dropping it before `Finished` aborts the script.
pub struct ScriptRun {
    source: RunSource,
    finished: bool,
}

enum RunSource {
    Vm {
        epoch: u64,
        events: UnboundedReceiver<RunEvent>,
        requests: mpsc::Sender<Request>,
        cancel: Arc<AtomicBool>,
    },
    External(UnboundedReceiver<ScriptEvent>),
}

impl ScriptRun {
    pub(crate) const fn vm(
        epoch: u64,
        events: UnboundedReceiver<RunEvent>,
        requests: mpsc::Sender<Request>,
        cancel: Arc<AtomicBool>,
    ) -> Self {
        Self {
            source: RunSource::Vm {
                epoch,
                events,
                requests,
                cancel,
            },
            finished: false,
        }
    }

    /// Receive host calls and completion from a callback outside the VM.
    /// The owner closes its transport when the runner returns.
    #[must_use]
    pub const fn external(events: UnboundedReceiver<ScriptEvent>) -> Self {
        Self {
            source: RunSource::External(events),
            finished: false,
        }
    }

    pub(crate) const fn is_vm(&self) -> bool {
        matches!(self.source, RunSource::Vm { .. })
    }

    /// The next call or the final result; `None` once the VM has hung up.
    pub async fn next(&mut self) -> Option<ScriptEvent> {
        self.next_with_throw().await.map(|event| event.event)
    }

    pub(crate) async fn next_with_throw(&mut self) -> Option<RunEvent> {
        let event = match &mut self.source {
            RunSource::Vm { events, .. } => events.recv().await?,
            RunSource::External(events) => RunEvent {
                event: events.recv().await?,
                thrown: None,
            },
        };
        if matches!(event.event, ScriptEvent::Finished(_)) {
            self.finished = true;
        }
        Some(event)
    }

    /// Stop the script at its next interrupt check, or at once when it is
    /// waiting for a call. `Finished(Err(Cancelled))` follows.
    pub fn abort(&self) {
        if let RunSource::Vm {
            epoch,
            requests,
            cancel,
            ..
        } = &self.source
        {
            cancel.store(true, Ordering::Relaxed);
            if requests.send(Request::Abort { epoch: *epoch }).is_err() {
                tracing::debug!("the VM is already gone; nothing to abort");
            }
        }
    }
}

impl Drop for ScriptRun {
    fn drop(&mut self) {
        if !self.finished {
            self.abort();
        }
    }
}
