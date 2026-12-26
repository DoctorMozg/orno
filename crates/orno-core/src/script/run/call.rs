//! Host-call representation, validation, and reply routing.

use std::num::NonZeroU64;
use std::sync::mpsc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc::UnboundedSender;

use crate::error::ScriptError;
use crate::events::CallMetadata;
use crate::node::{CallControls, CustomNodeRequest};

use super::super::Request;
use super::settlement::{ExternalReply, ExternalSettlement};
use super::{CallRequest, Reply};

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
pub(super) enum Replier {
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

    pub(super) fn new(
        request: CallRequest,
        agent_input: Option<AgentInput>,
        reply: Replier,
    ) -> Self {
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
            tracing::event!(
                target: "orno_core::script::run",
                tracing::Level::DEBUG,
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
        tag: format!("untrusted-{}", crate::util::ids::new_run_id()),
    };
    // Keep the structured input for field rules and the rendered prompt for ordinary calls.
    *prompt = Value::String(input.fence(&input.prompt, &input.json));
    Ok(Some(input))
}
