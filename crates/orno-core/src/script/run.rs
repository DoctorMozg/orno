//! The run phase: how `run()` reaches agents and commands.
//!
//! The VM thread turns each `ctx.agent.*` / `ctx.cmd.*` call into a
//! [`HostCall`] on a channel and parks the JS promise. The owner answers a
//! call from any task, and the answer lands back on the VM thread, which
//! settles the promise. Nothing here knows what an agent or a command is.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::error::ScriptError;
use crate::events::CallMetadata;

use super::Request;

/// What a host call targets. The two share one namespace of node ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HostKind {
    Agent,
    Cmd,
    Worktree,
    Merge,
}

impl HostKind {
    /// The `node_kind` string on events.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Cmd => "cmd",
            Self::Worktree => "worktree",
            Self::Merge => "merge",
        }
    }
}

/// One call the script made. Dropping it unanswered leaves the promise
/// pending, which is what a run being torn down wants.
#[derive(Debug)]
pub struct HostCall {
    pub kind: HostKind,
    /// The declared agent or command name; `worktree` for a worktree call.
    pub name: String,
    /// 1-based position among the calls made to `name`, in JS call order.
    pub seq: u32,
    /// What the script passed: `{ prompt, timeout_secs?, workspace? }` for an
    /// agent, `{ args, stdin?, env?, timeout_secs?, workspace? }` for a
    /// command (`workspace` is `{ name, path }`),
    /// `{ name, base }` for a worktree and `{ into, branches, verify?, message? }`
    /// for a merge.
    pub payload: Value,
    /// Phase and label for events, separate from the request payload.
    pub metadata: CallMetadata,
    pub(crate) agent_input: Option<AgentInput>,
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
    pub(crate) fn fence(&self, prompt: &str, json: &str) -> String {
        let tag = &self.tag;
        format!("{prompt}\n\n<{tag}>\n{json}\n</{tag}>")
    }
}

#[derive(Debug)]
struct Replier {
    id: u32,
    requests: mpsc::Sender<Request>,
}

impl HostCall {
    pub(crate) const IDENTITY_REFUSAL_PREFIX: &str = "privacy-refusal:";

    /// The node id on events: `<name>#<seq>`.
    #[must_use]
    pub fn node_id(&self) -> String {
        format!("{}#{}", self.name, self.seq)
    }

    /// A stable refusal ID outside the namespace of named calls.
    pub(crate) fn identity_refusal_id(&self) -> String {
        format!("{}{}", Self::IDENTITY_REFUSAL_PREFIX, self.reply.id)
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
    fn send(self, ok: bool, value: &Value) {
        let reply = Reply {
            id: self.id,
            ok,
            json: value.to_string(),
        };
        if self.requests.send(Request::Reply(reply)).is_err() {
            tracing::debug!(
                call.id = self.id,
                "the VM is gone; dropping a host-call answer"
            );
        }
    }
}

/// An answer on its way to the VM thread.
#[derive(Debug)]
pub(crate) struct Reply {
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
    pub(crate) params: RunParams,
    pub(crate) link: RunLink,
}

/// The VM thread's ends of a run's channels.
#[derive(Clone)]
pub(crate) struct RunLink {
    pub(crate) events: UnboundedSender<RunEvent>,
    pub(crate) requests: mpsc::Sender<Request>,
}

/// A call as the script made it, before the host owns its answer.
pub(crate) struct CallRequest {
    pub(crate) kind: HostKind,
    pub(crate) name: String,
    pub(crate) seq: u32,
    pub(crate) payload: Value,
    pub(crate) metadata: CallMetadata,
    pub(crate) agent_input: Option<AgentInput>,
}

impl RunLink {
    pub(crate) fn call(&self, id: u32, request: CallRequest) {
        let CallRequest {
            kind,
            name,
            seq,
            payload,
            metadata,
            agent_input,
        } = request;
        let call = HostCall {
            kind,
            name,
            seq,
            payload,
            metadata,
            agent_input,
            reply: Replier {
                id,
                requests: self.requests.clone(),
            },
        };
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
    pub(crate) events: UnboundedReceiver<RunEvent>,
    pub(crate) requests: mpsc::Sender<Request>,
    pub(crate) cancel: Arc<AtomicBool>,
    pub(crate) finished: bool,
}

impl ScriptRun {
    /// The next call or the final result; `None` once the VM has hung up.
    pub async fn next(&mut self) -> Option<ScriptEvent> {
        self.next_with_throw().await.map(|event| event.event)
    }

    pub(crate) async fn next_with_throw(&mut self) -> Option<RunEvent> {
        let event = self.events.recv().await?;
        if matches!(event.event, ScriptEvent::Finished(_)) {
            self.finished = true;
        }
        Some(event)
    }

    /// Stop the script at its next interrupt check, or at once when it is
    /// waiting for a call. `Finished(Err(Cancelled))` follows.
    pub fn abort(&self) {
        self.cancel.store(true, Ordering::Relaxed);
        if self.requests.send(Request::Abort).is_err() {
            tracing::debug!("the VM is already gone; nothing to abort");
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
