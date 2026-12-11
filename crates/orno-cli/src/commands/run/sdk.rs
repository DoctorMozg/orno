//! Private stdio protocol between SDK clients and the Rust runner.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::io::{self, BufRead, Write};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::agent::{CancelHandle, cancel_pair};
use orno_core::error::ScriptError;
use orno_core::events::redactor::{RedactionSnapshot, valid_output_schema};
use orno_core::events::{CallMetadata, DeltaRedactor, NodeFailure, Redactor, StreamingSink};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::llm::{OrnoChatMessage, StreamDelta, StreamObserver};
use orno_core::middleware::privacy::{self, Boundary, Disposition, Payload};
use orno_core::middleware::{MiddlewareConfig, ResolvedMiddleware};
use orno_core::node::CallControls;
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::sdk_out::SdkOut;
use super::{RunFlags, max_parallel_calls};

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

/// Optional features of this protocol version, announced in the `ready` frame.
const CAPABILITIES: [&str; 2] = ["cancel", "deltas"];

/// How long `finish` or `fail` waits for cancelled calls to reply, so they end with
/// their own `cancelled` reason rather than the run's teardown.
const CANCEL_SETTLE_GRACE: Duration = Duration::from_secs(2);

/// Why the run ends when the host's stdout breaks; the drain then reports the lost output.
const STDOUT_STOPPED: &str = "SDK host stopped reading stdout";

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    pub(super) out: SdkOut,
    incoming: mpsc::Receiver<Result<Incoming>>,
    callbacks: Arc<CallbackHub>,
    callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    structured_replies: serde_json::Result<HashMap<String, Arc<StructuredReply>>>,
}

struct StructuredReply {
    schema: Value,
    policy: ResolvedMiddleware,
}

#[derive(Deserialize)]
pub(super) struct StartRequest {
    pub(super) plan: Value,
    pub(super) env: BTreeMap<String, String>,
    #[serde(deserialize_with = "secret_values")]
    pub(super) secrets: BTreeMap<String, String>,
    #[serde(default)]
    max_parallel: Option<Number>,
    #[serde(default)]
    excerpt_bytes: Option<Number>,
    #[serde(default)]
    max_node_output_bytes: Option<Number>,
}

impl StartRequest {
    fn structured_replies(&self) -> serde_json::Result<HashMap<String, Arc<StructuredReply>>> {
        let defaults = middleware_config(&self.plan)?;
        self.plan["agents"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(name, agent)| {
                let schema = agent
                    .get("output_schema")
                    .filter(|schema| !schema.is_null())?;
                Some((name, agent, schema))
            })
            .map(|(name, agent, schema)| {
                let policy = defaults.resolve(Some(&middleware_config(agent)?));
                Ok((
                    name.clone(),
                    Arc::new(StructuredReply {
                        schema: schema.clone(),
                        policy,
                    }),
                ))
            })
            .collect()
    }

    /// The run limits this session asked for, checked like the matching
    /// `orno run` flags; unset ones take the runner defaults.
    pub(super) fn run_flags(&self) -> Result<RunFlags> {
        let defaults = RunnerConfig::default();
        let max_parallel_calls = match option_count("max_parallel", self.max_parallel.as_ref())? {
            Some(value) => max_parallel_calls(value)
                .map_err(|reason| anyhow!("SDK option `max_parallel` {reason}"))?,
            None => defaults.max_parallel_calls,
        };
        Ok(RunFlags {
            max_output_bytes: option_bytes("excerpt_bytes", self.excerpt_bytes.as_ref())?
                .unwrap_or(defaults.max_output_bytes),
            max_node_output_bytes: option_bytes(
                "max_node_output_bytes",
                self.max_node_output_bytes.as_ref(),
            )?
            .unwrap_or(defaults.max_node_output_bytes),
            max_parallel_calls,
            ..RunFlags::default()
        })
    }
}

fn middleware_config(scope: &Value) -> serde_json::Result<MiddlewareConfig> {
    scope
        .get("middleware")
        .map(MiddlewareConfig::deserialize)
        .transpose()
        .map(Option::unwrap_or_default)
}

fn option_count(option: &str, value: Option<&Number>) -> Result<Option<u64>> {
    value
        .map(|number| {
            number.as_u64().with_context(|| {
                format!("SDK option `{option}` must be a non-negative integer, got {number}")
            })
        })
        .transpose()
}

fn option_bytes(option: &str, value: Option<&Number>) -> Result<Option<usize>> {
    option_count(option, value)?
        .map(|bytes| {
            usize::try_from(bytes)
                .with_context(|| format!("SDK option `{option}` is too large, got {bytes}"))
        })
        .transpose()
}

/// Secrets arrive by value. Errors name the offending secret, never its value,
/// because they reach stderr and the SDK's exception text.
fn secret_values<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<String, String>, D::Error> {
    let Value::Object(entries) = Value::deserialize(d)? else {
        return Err(D::Error::custom(
            "SDK secrets must be a map of secret names to values",
        ));
    };
    entries
        .into_iter()
        .map(|(name, value)| {
            if name.is_empty() {
                return Err(D::Error::custom("an SDK secret name is empty"));
            }
            if name.contains('=') {
                return Err(D::Error::custom(format!(
                    "SDK secret name `{name}` contains `=`"
                )));
            }
            match value {
                Value::String(value) => Ok((name, value)),
                _ => Err(D::Error::custom(format!(
                    "SDK secret `{name}` must have a string value"
                ))),
            }
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Incoming {
    Start(StartRequest),
    Call(Call),
    Finish {
        #[serde(default, deserialize_with = "present_json")]
        output: Option<Value>,
    },
    Fail {
        message: String,
        #[serde(default)]
        error_type: String,
        #[serde(default)]
        stack: String,
    },
    ToolResult {
        id: u64,
        ok: bool,
        #[serde(default)]
        content: Value,
    },
    Cancel {
        id: u32,
    },
}

#[derive(Deserialize)]
struct Call {
    id: u32,
    kind: CallKind,
    name: String,
    payload: Value,
    #[serde(default)]
    stream: bool,
    #[serde(flatten)]
    metadata: CallMetadata,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CallKind {
    Agent,
    Cmd,
    Worktree,
    Merge,
}

impl From<CallKind> for HostKind {
    fn from(kind: CallKind) -> Self {
        match kind {
            CallKind::Agent => Self::Agent,
            CallKind::Cmd => Self::Cmd,
            CallKind::Worktree => Self::Worktree,
            CallKind::Merge => Self::Merge,
        }
    }
}

impl Session {
    /// Opens the session; callback tool calls sent through `callbacks` reach the host
    /// once the run starts, and the hub closes when the host goes away.
    pub(super) async fn open(
        out: SdkOut,
        callbacks: Arc<CallbackHub>,
        callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
    ) -> Result<(Self, StartRequest)> {
        let (incoming, receiver) = mpsc::channel(32);
        let (connection, disconnected) = oneshot::channel();
        let reader_callbacks = Arc::clone(&callbacks);
        // A blocked stdin read cannot delay Tokio shutdown on a budget breach.
        thread::Builder::new()
            .name("orno-sdk-stdin".to_string())
            .spawn(move || {
                read_requests(&incoming);
                // Nothing can answer a pending callback once stdin is gone.
                reader_callbacks.close();
                drop(connection);
            })
            .context("starting the SDK protocol reader")?;
        let mut session = Self {
            run_id: new_run_id(),
            disconnected,
            out,
            incoming: receiver,
            callbacks,
            callback_calls,
            structured_replies: Ok(HashMap::new()),
        };
        send(
            &session.out,
            &json!({
                "type": "ready",
                "run_id": session.run_id,
                "version": env!("CARGO_PKG_VERSION"),
                "protocol": PROTOCOL,
                "capabilities": CAPABILITIES,
            }),
        )?;
        // A host that closed stdout but keeps stdin open would otherwise never send `start`.
        let request = tokio::select! {
            request = session.incoming.recv() => request,
            () = session.out.broken() => bail!(STDOUT_STOPPED),
        };
        match request.transpose()? {
            Some(Incoming::Start(request)) => {
                // Leave plan errors to the canonical validator, which masks rule values.
                session.structured_replies = request.structured_replies();
                Ok((session, request))
            },
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(
        mut self,
        tasks: &mut JoinSet<()>,
        redactor: Arc<Redactor>,
    ) -> Result<ScriptRun> {
        send(&self.out, &json!({"type": "started"}))?;
        let (events, receiver) = mpsc::unbounded_channel();
        tasks.spawn(async move {
            let result = bridge(&mut self, &events, &redactor).await;
            self.callbacks.close();
            if events.send(ScriptEvent::Finished(result)).is_err() {
                tracing::debug!("the SDK run ended before its callback settled");
            }
        });
        Ok(ScriptRun::external(receiver))
    }
}

fn read_requests(incoming: &mpsc::Sender<Result<Incoming>>) {
    for line in io::stdin().lock().lines() {
        let message = line
            .context("reading an SDK run request")
            .and_then(|line| serde_json::from_str(&line).context("invalid SDK run request"));
        let invalid = message.is_err();
        if incoming.blocking_send(message).is_err() || invalid {
            break;
        }
    }
}

async fn bridge(
    session: &mut Session,
    events: &mpsc::UnboundedSender<ScriptEvent>,
    redactor: &Arc<Redactor>,
) -> Result<Option<Value>, ScriptError> {
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let mut seq = HashMap::new();
    let mut in_flight = InFlight::default();
    loop {
        tokio::select! {
            request = session.incoming.recv() => match request {
                Some(Ok(Incoming::Call(call))) => {
                    // SDK clients must use distinct live call IDs because deltas, cancels, and replies share them.
                    let id = call.id;
                    let (call, pending) = call.prepare(&mut seq, reply_tx.clone(), session, redactor)
                        .map_err(|err| protocol_error(&err))?;
                    in_flight.calls.insert(id, pending);
                    events.send(ScriptEvent::Call(call)).map_err(|_| ScriptError::Cancelled)?;
                },
                Some(Ok(Incoming::Finish { output })) => {
                    in_flight.settle(session, &mut replies, redactor).await?;
                    return Ok(output);
                },
                Some(Ok(Incoming::Fail { message, error_type, stack })) => {
                    in_flight.settle(session, &mut replies, redactor).await?;
                    let message = if error_type.is_empty() {
                        message
                    } else {
                        format!("{error_type}: {message}")
                    };
                    return Err(ScriptError::Exception { message, stack });
                },
                Some(Ok(Incoming::ToolResult { id, ok, content })) => {
                    session.callbacks.resolve(id, CallbackReply { ok, content });
                },
                Some(Ok(Incoming::Cancel { id })) => in_flight.cancel(id, &session.callbacks),
                Some(Ok(Incoming::Start(_))) => {
                    return Err(ScriptError::Engine("SDK run was already started".to_string()));
                },
                Some(Err(err)) => return Err(protocol_error(&err)),
                None => return Err(ScriptError::Cancelled),
            },
            Some(reply) = replies.recv() => in_flight.write_reply(&session.out, redactor, reply)?,
            Some(call) = session.callback_calls.recv() => write_callback(session, call)?,
            () = session.out.broken() => return Err(ScriptError::Engine(STDOUT_STOPPED.to_string())),
        }
    }
}

/// Calls whose replies have yet to be written, keyed by call id.
#[derive(Default)]
struct InFlight {
    calls: HashMap<u32, PendingCall>,
    /// Calls the host cancelled whose `reply` is not written yet.
    cancelled: BTreeSet<u32>,
}

struct PendingCall {
    kind: HostKind,
    node_id: Arc<str>,
    structured_reply: Option<Arc<StructuredReply>>,
    agent: Option<AgentCall>,
}

struct AgentCall {
    cancel: CancelHandle,
    deltas: Option<Arc<SdkDeltas>>,
}

impl InFlight {
    fn cancel(&mut self, id: u32, hub: &CallbackHub) {
        let Some(PendingCall {
            agent: Some(AgentCall { cancel, .. }),
            node_id,
            ..
        }) = self.calls.get(&id)
        else {
            tracing::debug!(
                sdk.call_id = id,
                "ignoring a cancel for no in-flight agent call"
            );
            return;
        };
        // The agent loop rechecks this signal if the hub reports callback retirement.
        cancel.cancel();
        hub.cancel_node(node_id);
        self.cancelled.insert(id);
        tracing::debug!(sdk.call_id = id, node.id = %node_id, "SDK agent call cancelled");
    }

    fn write_reply(
        &mut self,
        out: &SdkOut,
        redactor: &Redactor,
        mut reply: ExternalReply,
    ) -> Result<(), ScriptError> {
        let call = self
            .calls
            .remove(&reply.id)
            .ok_or_else(|| ScriptError::Engine("SDK reply has no in-flight call".to_string()))?;
        let deltas_safe = call
            .agent
            .as_ref()
            .and_then(|agent| agent.deltas.as_deref())
            .map_or(Ok(true), SdkDeltas::finish)
            .map_err(|err| protocol_error(&err))?;
        self.cancelled.remove(&reply.id);
        redactor
            .with_snapshot(|snapshot| {
                if (!reply.ok || deltas_safe)
                    && call.protect_reply(&mut reply, snapshot)
                    && admit_reply(out, snapshot, &reply)?
                {
                    return Ok(());
                }

                call.admit_privacy_failure(out, snapshot, reply)
            })
            .map_err(|err| protocol_error(&err))
    }

    /// Forwards replies and callbacks until every cancelled call replied or the grace
    /// passed; calls never cancelled are left to the run's teardown.
    async fn settle(
        &mut self,
        session: &mut Session,
        replies: &mut mpsc::UnboundedReceiver<ExternalReply>,
        redactor: &Redactor,
    ) -> Result<(), ScriptError> {
        let grace = tokio::time::sleep(CANCEL_SETTLE_GRACE);
        tokio::pin!(grace);
        while !self.cancelled.is_empty() {
            tokio::select! {
                Some(reply) = replies.recv() => self.write_reply(&session.out, redactor, reply)?,
                Some(call) = session.callback_calls.recv() => write_callback(session, call)?,
                () = session.out.broken() => {
                    return Err(ScriptError::Engine(STDOUT_STOPPED.to_string()));
                },
                () = &mut grace => {
                    tracing::warn!(
                        sdk.call_ids = ?self.cancelled,
                        "cancelled SDK calls did not reply before the run ended"
                    );
                    break;
                },
            }
        }
        // The terminal request may win the select, or its last reply may trip the cap.
        if session.out.is_broken() {
            return Err(ScriptError::Engine(STDOUT_STOPPED.to_string()));
        }
        Ok(())
    }
}

impl PendingCall {
    fn admit_privacy_failure(
        &self,
        out: &SdkOut,
        snapshot: &RedactionSnapshot<'_>,
        mut reply: ExternalReply,
    ) -> Result<()> {
        let original_node_id = if reply.ok {
            None
        } else {
            reply.value["node_id"].as_str()
        };
        let node_id = original_node_id.unwrap_or(&self.node_id);
        let failure = NodeFailure::PrivacyBlocked;
        let mut detail = serde_json::to_value(&failure).context("encoding SDK privacy failure")?;
        detail["message"] = Value::String(failure.message());
        detail["node_id"] = Value::String(node_id.to_owned());
        reply.ok = false;
        reply.value = detail;
        if self.protect_reply(&mut reply, snapshot) && admit_reply(out, snapshot, &reply)? {
            return Ok(());
        }
        // The call's identity may have become unsafe after dispatch.
        reply
            .value
            .as_object_mut()
            .expect("SDK privacy failure object")
            .remove("node_id");
        ensure!(
            self.protect_reply(&mut reply, snapshot) && admit_reply(out, snapshot, &reply)?,
            "SDK reply blocked by privacy rules"
        );
        Ok(())
    }

    fn protect_reply(&self, reply: &mut ExternalReply, snapshot: &RedactionSnapshot<'_>) -> bool {
        let structured = self.structured_reply.as_deref().filter(|_| reply.ok);
        if structured.is_some() {
            let Some(text) = reply.value.get_mut("text") else {
                return false;
            };
            // Protect the answer first so both reply representations come from the same value.
            *text = Value::Null;
        }
        let valid_agent =
            |value: &Value| value.get("text").is_some() && value.get("state").is_some();
        let boundary = if reply.ok {
            match self.kind {
                HostKind::Agent => Boundary::Structured {
                    protected: &["/usage", "/finish_reason", "/transcript"],
                    is_valid: &valid_agent,
                },
                HostKind::Cmd => Boundary::Structured {
                    protected: &["/ok", "/exit_code", "/signal", "/timed_out"],
                    is_valid: &|value| value["stdout"].is_string() && value["stderr"].is_string(),
                },
                HostKind::Merge => Boundary::Content,
                _ => Boundary::Identity,
            }
        } else {
            Boundary::Structured {
                protected: &["/kind", "/node_id"],
                is_valid: &|value| {
                    value["message"].is_string() && NodeFailure::deserialize(value).is_ok()
                },
            }
        };
        let transcript = if reply.ok && matches!(self.kind, HostKind::Agent) {
            take_array_contents(&mut reply.value, "transcript")
        } else {
            None
        };
        if !snapshot.protect_json(&mut reply.value, boundary) {
            return false;
        }
        if let Some(structured) = structured {
            let Some(text) = structured.safe_text(snapshot, &reply.value) else {
                return false;
            };
            reply.value["text"] = text;
        }
        if let Some(mut messages) = transcript {
            for message in &mut messages {
                if !protect_transcript_message(snapshot, message) {
                    return false;
                }
            }
            reply.value["transcript"] = Value::Array(messages);
        }
        true
    }
}

impl StructuredReply {
    fn safe_text(&self, snapshot: &RedactionSnapshot<'_>, reply: &Value) -> Option<Value> {
        let answer = reply.get("json")?;
        if !valid_output_schema(&self.schema, answer) {
            return None;
        }
        let canonical = answer.to_string();
        let safe = |text: String| {
            if serde_json::from_str::<Value>(&text).ok().as_ref() != Some(answer) {
                return None;
            }
            let mut text = Value::String(text);
            if !snapshot.protect_json(&mut text, Boundary::Identity) {
                return None;
            }
            if self.policy.pii.is_some() {
                let mut candidate = reply.clone();
                // Core checks the result and its transcript separately.
                if candidate["transcript"].is_array() {
                    candidate.as_object_mut()?.remove("transcript");
                }
                candidate["text"] = text.clone();
                // The snapshot already checked secrets. Do not reenter its redactor.
                let decision = privacy::apply(
                    Payload::Json(&mut candidate),
                    Boundary::Identity,
                    &self.policy,
                    None,
                );
                if decision.disposition != Disposition::Unchanged {
                    return None;
                }
            }
            Some(text)
        };
        if let Some(text) = safe(canonical.clone()) {
            return Some(text);
        }
        for spelling in JsonSpelling::ALTERNATES {
            let text = repair_json_spelling(snapshot, &canonical, None, spelling);
            // A collision can appear only after this JSON is encoded as the reply's text string.
            let quoted = serde_json::to_string(&text).expect("serializing JSON text");
            let alternate = repair_json_spelling(snapshot, &text, Some(&quoted), spelling);
            if let Some(text) = safe(alternate.into_owned()) {
                return Some(text);
            }
        }
        None
    }
}

fn take_array_contents(value: &mut Value, field: &str) -> Option<Vec<Value>> {
    value
        .get_mut(field)
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
}

/// Core has already applied PII rules. Recheck only secrets registered before admission.
fn protect_transcript_message(snapshot: &RedactionSnapshot<'_>, message: &mut Value) -> bool {
    let reasoning = take_array_contents(message, "reasoning");
    let keep_reasoning_key = reasoning.is_none()
        || snapshot.protect_json(
            &mut Value::String("reasoning".to_string()),
            Boundary::Identity,
        );
    let mut protected = vec!["/call_id".to_string()];
    if reasoning.is_some() {
        if keep_reasoning_key {
            protected.push("/reasoning".to_string());
        } else {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        }
    }
    if let Some(calls) = message.get("calls").and_then(Value::as_array) {
        for index in 0..calls.len() {
            protected.push(format!("/calls/{index}/call_id"));
            protected.push(format!("/calls/{index}/fn_name"));
        }
    }
    let protected = protected.iter().map(String::as_str).collect::<Vec<_>>();
    let boundary = Boundary::Structured {
        protected: &protected,
        is_valid: &|clean| OrnoChatMessage::deserialize(clean).is_ok(),
    };
    if !snapshot.protect_json(message, boundary) {
        return false;
    }
    if !keep_reasoning_key {
        return OrnoChatMessage::deserialize(&*message).is_ok();
    }
    if let Some(parts) = reasoning {
        let total = parts.len();
        let kept = keep_safe_reasoning(snapshot, parts);
        let edited = kept.len() != total;
        if edited && kept.is_empty() {
            message
                .as_object_mut()
                .expect("chat message object")
                .remove("reasoning");
        } else {
            message["reasoning"] = Value::Array(kept);
        }
        return !edited || OrnoChatMessage::deserialize(&*message).is_ok();
    }
    true
}

fn keep_safe_reasoning(snapshot: &RedactionSnapshot<'_>, parts: Vec<Value>) -> Vec<Value> {
    let mut kept = Vec::with_capacity(parts.len());
    for mut part in parts {
        if snapshot.protect_json(&mut part, Boundary::Identity) {
            kept.push(part);
        } else if matches!(part["type"].as_str(), Some("text" | "signature")) {
            // Changing signed thinking invalidates the provider signature.
            return Vec::new();
        }
    }
    kept
}

struct SdkDeltas {
    id: u32,
    node_id: Arc<str>,
    out: SdkOut,
    redactor: Mutex<Option<DeltaRedactor>>,
}

impl SdkDeltas {
    fn send_text(&self, snapshot: &RedactionSnapshot<'_>, text: &str) -> Result<bool> {
        if text.is_empty() {
            return Ok(true);
        }
        let mut node_id = Value::String(self.node_id.to_string());
        if !snapshot.protect_json(&mut node_id, Boundary::Identity) {
            return Ok(false);
        }
        admit_frame(
            &self.out,
            snapshot,
            &DeltaFrame {
                id: self.id,
                kind: "text",
                node_id: &self.node_id,
                text,
                frame_type: "delta",
            },
            &["id", "kind", "text", "node_id", "type", "delta"],
        )
    }

    fn finish(&self) -> Result<bool> {
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        redactor.take().map_or(Ok(false), |mut stream| {
            stream.finish_with_snapshot(|text, snapshot| self.send_text(snapshot, &text))
        })
    }
}

impl StreamObserver for SdkDeltas {
    fn on_delta(&self, delta: &StreamDelta) {
        let StreamDelta::Text { text } = delta else {
            return;
        };
        let mut redactor = self.redactor.lock().expect("SDK delta redactor poisoned");
        let Some(stream) = redactor.as_mut() else {
            return;
        };
        let admitted =
            stream.push_with_snapshot(text, |text, snapshot| self.send_text(snapshot, &text));
        if !matches!(admitted, Ok(true)) {
            // The redactor already counted these bytes; a later delta could join a different suffix.
            *redactor = None;
        }
        if let Err(err) = admitted {
            tracing::debug!(sdk.call_id = self.id, error = %err, "SDK delta encoding failed");
        }
    }
}

fn write_callback(session: &Session, call: CallbackCall) -> Result<(), ScriptError> {
    match callback_frame(&session.callbacks, call) {
        Some(frame) => send(&session.out, &frame).map_err(|err| protocol_error(&err)),
        None => Ok(()),
    }
}

/// The `tool_call` frame for `call`; `None` when nothing waits for it any more, as after
/// its agent call was cancelled.
fn callback_frame(hub: &CallbackHub, call: CallbackCall) -> Option<Value> {
    if !hub.is_pending(call.id) {
        tracing::debug!(
            callback.id = call.id,
            node.id = %call.agent_node_id,
            "skipping a callback nothing waits for"
        );
        return None;
    }
    Some(json!({
        "type": "tool_call",
        "id": call.id,
        "tool": Value::String(call.tool),
        "args": call.args,
        "agent_node_id": Value::String(call.agent_node_id),
    }))
}

impl Call {
    /// Prepare the host call and any agent controls the bridge needs through its reply.
    fn prepare(
        self,
        seq: &mut HashMap<String, u32>,
        replies: mpsc::UnboundedSender<ExternalReply>,
        session: &Session,
        redactor: &Arc<Redactor>,
    ) -> Result<(HostCall, PendingCall)> {
        let kind = HostKind::from(self.kind);
        ensure!(
            kind == HostKind::Agent || !self.stream,
            "only agent calls stream"
        );
        ensure!(
            self.payload.is_object(),
            "SDK call payload must be an object"
        );
        if matches!(kind, HostKind::Worktree | HostKind::Merge) {
            ensure!(self.name == kind.as_str(), "invalid SDK operation name");
        }
        let ordinal = seq.entry(self.name.clone()).or_default();
        *ordinal += 1;
        let call = HostCall::external(
            self.id,
            CallRequest {
                kind,
                name: self.name,
                seq: *ordinal,
                payload: self.payload,
                metadata: self.metadata,
            },
            replies,
        )
        .context("preparing SDK host call")?;
        let mut pending = PendingCall {
            kind,
            node_id: Arc::from(call.node_id()),
            structured_reply: None,
            agent: None,
        };
        if kind != HostKind::Agent {
            return Ok((call, pending));
        }
        let structured = session.structured_replies.as_ref();
        let structured = structured.map_err(|_| anyhow!("invalid SDK reply middleware"))?;
        pending.structured_reply = structured.get(&call.name).cloned();
        let (handle, signal) = cancel_pair();
        let deltas = self.stream.then(|| {
            Arc::new(SdkDeltas {
                id: self.id,
                node_id: Arc::clone(&pending.node_id),
                out: session.out.clone(),
                redactor: Mutex::new(Some(DeltaRedactor::new(Arc::clone(redactor)))),
            })
        });
        let controls = CallControls {
            cancel: Some(signal),
            stream: deltas
                .clone()
                .map(|deltas| -> Arc<dyn StreamObserver> { deltas }),
        };
        pending.agent = Some(AgentCall {
            cancel: handle,
            deltas,
        });
        Ok((call.with_controls(controls), pending))
    }
}

fn present_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

pub(super) fn send_finished(out: &SdkOut, outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    send(out, &finished)
}

fn send(out: &SdkOut, message: &Value) -> Result<()> {
    let line = serde_json::to_vec(message).context("encoding an SDK run response")?;
    out.enqueue(line);
    Ok(())
}

#[derive(Serialize)]
struct ReplyFrame<'a> {
    id: u32,
    ok: bool,
    #[serde(rename = "type")]
    frame_type: &'static str,
    value: &'a Value,
}

#[derive(Serialize)]
struct DeltaFrame<'a> {
    id: u32,
    kind: &'static str,
    node_id: &'a str,
    text: &'a str,
    #[serde(rename = "type")]
    frame_type: &'static str,
}

fn admit_reply(
    out: &SdkOut,
    snapshot: &RedactionSnapshot<'_>,
    reply: &ExternalReply,
) -> Result<bool> {
    admit_frame(
        out,
        snapshot,
        &ReplyFrame {
            id: reply.id,
            ok: reply.ok,
            frame_type: "reply",
            value: &reply.value,
        },
        &["id", "ok", "type", "reply", "value"],
    )
}

/// Screen the actual NDJSON line while registration is ordered behind its admission.
fn admit_frame(
    out: &SdkOut,
    snapshot: &RedactionSnapshot<'_>,
    frame: &impl Serialize,
    fixed_metadata: &[&str],
) -> Result<bool> {
    let mut line = serde_json::to_vec(frame).context("encoding SDK frame")?;
    line.push(b'\n');
    if snapshot.has_wire_match(&line, 0..line.len()) {
        // Fixed ASCII metadata appears verbatim in the canonical JSON.
        if fixed_metadata.iter().any(|value| {
            !snapshot.protect_json(&mut Value::String((*value).to_string()), Boundary::Identity)
        }) {
            return Ok(false);
        }
        let canonical = std::str::from_utf8(&line).expect("JSON is UTF-8");
        let Some(candidate) = repair_wire_line(snapshot, canonical) else {
            return Ok(false);
        };
        line = candidate;
    }
    line.pop(); // SdkOut supplies the newline included in the safety check.
    out.enqueue(line);
    ensure!(!out.is_broken(), "{STDOUT_STOPPED}");
    Ok(true)
}

fn repair_wire_line(snapshot: &RedactionSnapshot<'_>, canonical: &str) -> Option<Vec<u8>> {
    let mut shortest = None;
    for spelling in JsonSpelling::ALTERNATES {
        let Cow::Owned(alternate) = repair_json_spelling(snapshot, canonical, None, spelling)
        else {
            continue;
        };
        let alternate = alternate.into_bytes();
        if snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            consider_marker_encodings(snapshot, &alternate, &mut shortest);
        } else if shorter(shortest.as_deref(), alternate.len()) {
            if alternate.len() == canonical.len() + 1 {
                // Every spelling change adds at least a byte.
                return Some(alternate);
            }
            shortest = Some(alternate);
        }
    }
    consider_marker_encodings(snapshot, canonical.as_bytes(), &mut shortest);
    consider_single_escapes(snapshot, canonical, &mut shortest);
    shortest
}

fn shorter(shortest: Option<&[u8]>, len: usize) -> bool {
    shortest.is_none_or(|line| len < line.len())
}

fn consider_single_escapes(
    snapshot: &RedactionSnapshot<'_>,
    canonical: &str,
    shortest: &mut Option<Vec<u8>>,
) {
    const MAX_SCALAR_CHOICES: usize = 16;
    // A single edit must touch the first match. Cap the number of full rescans.
    let Some(matched) = first_wire_match(snapshot, canonical.as_bytes()) else {
        return;
    };
    let sites = json_edit_sites(canonical, false, JsonSpelling::LowerEscape)
        .skip_while(|site| site.source < matched.start)
        .take_while(|site| site.source < matched.end)
        .take(MAX_SCALAR_CHOICES);
    let mut candidate = canonical.to_owned();
    let mut escape = String::new();
    for site in sites {
        let ch = site.scalar.expect("scalar escape site");
        let source = site.source..site.source + ch.len_utf8();
        for spelling in [JsonSpelling::LowerEscape, JsonSpelling::UpperEscape] {
            escape.clear();
            write_json_escape(&mut escape, ch, spelling);
            if !shorter(
                shortest.as_deref(),
                canonical.len() + escape.len() - source.len(),
            ) {
                continue;
            }
            candidate.replace_range(source.clone(), &escape);
            if !snapshot.has_wire_match(candidate.as_bytes(), 0..candidate.len()) {
                *shortest = Some(candidate.as_bytes().to_vec());
            }
            candidate.replace_range(
                site.source..site.source + escape.len(),
                &canonical[source.clone()],
            );
        }
    }
}

fn consider_marker_encodings(
    snapshot: &RedactionSnapshot<'_>,
    line: &[u8],
    shortest: &mut Option<Vec<u8>>,
) {
    if !shorter(shortest.as_deref(), line.len() + 5) {
        return;
    }
    let encoded = std::str::from_utf8(line).expect("JSON is UTF-8");
    let mut markers = encoded
        .match_indices("***")
        .filter_map(|(offset, marker)| {
            snapshot
                .has_wire_match(line, offset..offset + marker.len())
                .then_some(offset)
        })
        .collect::<Vec<_>>();
    let Some(&first) = markers.first() else {
        return;
    };
    let prefix = &encoded[..first];
    if snapshot.has_wire_match(prefix.as_bytes(), 0..prefix.len()) {
        return;
    }
    markers.push(line.len());
    let suffixes = markers
        .windows(2)
        .map(|pair| &encoded[pair[0] + 3..pair[1]]);

    // Asterisks only occur inside JSON strings. Each marker scalar has three spellings.
    let stars = ["*", r"\u002a", r"\u002A"];
    let spellings: [String; 27] = std::array::from_fn(|variant| {
        [
            stars[variant / 9],
            stars[variant / 3 % 3],
            stars[variant % 3],
        ]
        .concat()
    });
    if let Some(alternate) =
        independent_marker_spelling(snapshot, prefix, suffixes.clone(), &spellings)
        && shorter(shortest.as_deref(), alternate.len())
        && !snapshot.has_wire_match(&alternate, 0..alternate.len())
    {
        *shortest = Some(alternate);
    }
    // A later match can invalidate an earlier greedy choice. Try uniform spellings as a fallback.
    for spelling in &spellings[1..] {
        let len = line.len() + (spelling.len() - 3) * (markers.len() - 1);
        if !shorter(shortest.as_deref(), len) {
            continue;
        }
        let mut alternate = Vec::with_capacity(len);
        alternate.extend_from_slice(prefix.as_bytes());
        for suffix in suffixes.clone() {
            alternate.extend_from_slice(spelling.as_bytes());
            alternate.extend_from_slice(suffix.as_bytes());
        }
        if !snapshot.has_wire_match(&alternate, 0..alternate.len()) {
            *shortest = Some(alternate);
        }
    }
}

fn independent_marker_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    prefix: &str,
    suffixes: impl Iterator<Item = &'a str>,
    spellings: &[String],
) -> Option<Vec<u8>> {
    let mut candidate = prefix.as_bytes().to_vec();
    for suffix in suffixes {
        let start = candidate.len();
        let accepted = spellings.iter().any(|spelling| {
            candidate.truncate(start);
            candidate.extend_from_slice(spelling.as_bytes());
            candidate.extend_from_slice(suffix.as_bytes());
            !snapshot.has_wire_match(&candidate, start..candidate.len())
        });
        if !accepted {
            return None;
        }
    }
    Some(candidate)
}

#[derive(Clone, Copy)]
enum JsonSpelling {
    LowerEscape,
    UpperEscape,
    Space,
}

impl JsonSpelling {
    const ALTERNATES: [Self; 3] = [Self::Space, Self::LowerEscape, Self::UpperEscape];
}

struct JsonEdit {
    source: usize,
    wire: usize,
    scalar: Option<char>,
}

fn repair_json_spelling<'a>(
    snapshot: &RedactionSnapshot<'_>,
    source: &'a str,
    quoted: Option<&str>,
    spelling: JsonSpelling,
) -> Cow<'a, str> {
    let bytes = quoted
        .map_or(source, |text| &text[1..text.len() - 1])
        .as_bytes();
    let mut sites = json_edit_sites(source, quoted.is_some(), spelling).peekable();
    let mut alternate = String::new();
    let mut copied = 0;
    let mut scanned = 0;
    while let Some(matched) = first_wire_match(snapshot, &bytes[scanned..]) {
        let start = scanned + matched.start;
        let end = scanned + matched.end;
        while sites
            .next_if(|site| site.wire < start || site.wire == start && site.scalar.is_none())
            .is_some()
        {}
        let Some(site) = sites.next_if(|site| site.wire < end) else {
            scanned = start + 1;
            continue;
        };
        if alternate.is_empty() {
            alternate.reserve(source.len());
        }
        alternate.push_str(&source[copied..site.source]);
        let width = if let Some(ch) = site.scalar {
            write_json_escape(&mut alternate, ch, spelling);
            ch.len_utf8()
        } else {
            alternate.push(' ');
            0
        };
        copied = site.source + width;
        scanned = site.wire + width;
    }
    if alternate.is_empty() {
        Cow::Borrowed(source)
    } else {
        alternate.push_str(&source[copied..]);
        Cow::Owned(alternate)
    }
}

fn write_json_escape(out: &mut String, ch: char, spelling: JsonSpelling) {
    for unit in ch.encode_utf16(&mut [0; 2]) {
        if matches!(spelling, JsonSpelling::UpperEscape) {
            write!(out, r"\u{unit:04X}").expect("write to String");
        } else {
            write!(out, r"\u{unit:04x}").expect("write to String");
        }
    }
}

fn first_wire_match(snapshot: &RedactionSnapshot<'_>, bytes: &[u8]) -> Option<Range<usize>> {
    if !snapshot.has_wire_match(bytes, 0..bytes.len()) {
        return None;
    }
    // Narrow to the first matching byte without repeatedly scanning the safe prefix.
    let mut start = 0;
    let mut limit = bytes.len();
    while limit - start > 1 {
        let mid = usize::midpoint(start, limit);
        if snapshot.has_wire_match(bytes, start..mid) {
            limit = mid;
        } else {
            start = mid;
        }
    }
    // Find the earliest end, then the last possible start of a match ending there.
    let tail = &bytes[start..];
    let mut end = 1;
    while !snapshot.has_wire_match(&tail[..end], 0..end) {
        end = end.saturating_mul(2).min(tail.len());
    }
    let mut lower = end / 2 + 1;
    while lower < end {
        let mid = usize::midpoint(lower, end);
        if snapshot.has_wire_match(&tail[..mid], 0..mid) {
            end = mid;
        } else {
            lower = mid + 1;
        }
    }
    let mut first = 0;
    let mut limit = end;
    while limit - first > 1 {
        let mid = usize::midpoint(first, limit);
        if snapshot.has_wire_match(&tail[mid..end], 0..end - mid) {
            first = mid;
        } else {
            limit = mid;
        }
    }
    Some(start + first..start + end)
}

fn json_edit_sites(
    source: &str,
    quoted: bool,
    spelling: JsonSpelling,
) -> impl Iterator<Item = JsonEdit> {
    let mut wire_offset = 0;
    let mut in_string = false;
    let mut escaped = false;
    let mut digits = 0;
    let mut at_token_boundary = false;
    source.char_indices().filter_map(move |(source, ch)| {
        let wire = wire_offset;
        // Compact JSON has already escaped all controls. Quoting it doubles quotes and slashes.
        wire_offset += ch.len_utf8() + usize::from(quoted && matches!(ch, '"' | '\\'));
        let punctuation = matches!(ch, '{' | '}' | '[' | ']' | ':' | ',' | '"');
        let can_space = !in_string && (at_token_boundary || punctuation);
        let mut scalar = None;
        if digits > 0 {
            digits -= 1;
        } else if std::mem::take(&mut escaped) {
            if ch == 'u' {
                digits = 4;
            }
        } else if ch == '"' {
            in_string = !in_string;
        } else if in_string {
            escaped = ch == '\\';
            if !escaped {
                scalar = Some(ch);
            }
        }
        at_token_boundary = !in_string && punctuation;
        match spelling {
            JsonSpelling::Space => can_space.then_some(JsonEdit {
                source,
                wire,
                scalar: None,
            }),
            _ => scalar.map(|ch| JsonEdit {
                source,
                wire,
                scalar: Some(ch),
            }),
        }
    })
}

pub(super) fn event_sink(out: SdkOut) -> StreamingSink {
    StreamingSink::new(Box::new(EventWriter {
        frame: Vec::new(),
        out,
    }))
}

// StreamingSink assigns and serializes the envelope. Queue the whole
// frame as one line so a concurrent reply cannot split it.
struct EventWriter {
    frame: Vec<u8>,
    out: SdkOut,
}

impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.frame.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let envelope = self.frame.trim_ascii_end();
        let line = [br#"{"type":"event","event":"#.as_slice(), envelope, b"}"].concat();
        self.frame.clear();
        self.out.enqueue(line);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::io;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::Poll;

    use orno_core::error::{ScriptError, ToolError};
    use orno_core::events::{InMemorySink, Redactor, RunFailure};
    use orno_core::execution::{RunnerConfig, ScriptRunInputs, ScriptRunner, ScriptTape};
    use orno_core::node::NodeRegistry;
    use orno_core::pipeline::{BashEnv, CallbackToolSpec, SearchPolicy};
    use orno_core::tool::net_guard::DomainRules;
    use orno_core::tool::{
        CallbackCall, CallbackHub, CallbackToolHandler, ToolHandler, ToolInvocation,
    };
    use serde_json::json;
    use tokio::sync::mpsc::UnboundedReceiver;
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinSet;

    use super::{
        InFlight, Incoming, STDOUT_STOPPED, ScriptEvent, SdkOut, Session, bridge, callback_frame,
    };

    type Invoke<'a> = Pin<Box<dyn Future<Output = Result<String, ToolError>> + Send + 'a>>;

    fn lookup(hub: &Arc<CallbackHub>) -> CallbackToolHandler {
        let spec: CallbackToolSpec = serde_json::from_value(json!({
            "description": "Look a user up by name.",
            "input_schema": {"type": "object"},
            "effect": "read_only"
        }))
        .expect("callback tool spec");
        CallbackToolHandler::new("lookup", &spec, Arc::clone(hub))
    }

    fn invocation(bash_env: &BashEnv) -> ToolInvocation<'_> {
        ToolInvocation {
            run_id: "run_test",
            node_id: "helper#1",
            call_id: "c1",
            depth: 0,
            state_handle: None,
            budget: None,
            roots: &[],
            ancestor_roots: &[],
            search: SearchPolicy::default(),
            bash_env,
            domains: DomainRules::default(),
            sandbox: None,
            middleware: None,
            redactor: None,
            deadline: None,
            workspace: None,
            output_cap: None,
        }
    }

    /// The call `helper#1` queued for the host; it stays pending while `Invoke` is held unpolled.
    async fn queued_call<'a>(
        handler: &'a CallbackToolHandler,
        bash_env: &'a BashEnv,
        calls: &mut UnboundedReceiver<CallbackCall>,
    ) -> (CallbackCall, Invoke<'a>) {
        let mut invoke = handler.invoke(invocation(bash_env), json!({"q": "ada"}));
        let call = tokio::select! {
            result = &mut invoke => panic!("no reply was sent, yet invoke finished: {result:?}"),
            call = calls.recv() => call.expect("the handler sent a call"),
        };
        (call, invoke)
    }

    #[tokio::test]
    async fn callback_frame_is_the_tool_call_frame_of_a_pending_call() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;
        let id = call.id;

        let frame = callback_frame(&hub, call);

        assert_eq!(
            frame,
            Some(json!({
                "type": "tool_call",
                "id": id,
                "tool": "lookup",
                "args": {"q": "ada"},
                "agent_node_id": "helper#1",
            }))
        );
    }

    #[tokio::test]
    async fn callback_frame_skips_a_call_queued_before_its_node_was_cancelled() {
        let (hub, mut calls) = CallbackHub::new();
        let handler = lookup(&hub);
        let bash_env = BashEnv::default();
        let (call, _invoke) = queued_call(&handler, &bash_env, &mut calls).await;

        hub.cancel_node("helper#1");

        assert_eq!(callback_frame(&hub, call), None);
    }

    fn session_with_queue_cap(cap: usize) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
        session_with_output(SdkOut::new(io::sink(), cap).expect("start writer"))
    }

    fn session_with_output(out: SdkOut) -> (Session, mpsc::Sender<anyhow::Result<Incoming>>) {
        let (callbacks, callback_calls) = CallbackHub::new();
        let (requests, incoming) = mpsc::channel(8);
        let session = Session {
            run_id: "run_test".to_string(),
            disconnected: oneshot::channel().1,
            out,
            incoming,
            callbacks,
            callback_calls,
            structured_replies: Ok(std::collections::HashMap::new()),
        };
        (session, requests)
    }

    #[tokio::test]
    async fn idle_bridge_returns_engine_error_after_one_stdout_write_failure() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        struct FailingWriter(Arc<AtomicUsize>);

        impl io::Write for FailingWriter {
            fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let writes = Arc::new(AtomicUsize::new(0));
        let out = SdkOut::new(FailingWriter(Arc::clone(&writes)), 1024).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        let (events, _received_events) = mpsc::unbounded_channel();
        let redactor = Arc::new(Redactor::default());
        let mut bridge = std::pin::pin!(bridge(&mut session, &events, &redactor));
        let first_poll = std::future::poll_fn(|cx| Poll::Ready(bridge.as_mut().poll(cx))).await;
        assert!(first_poll.is_pending(), "{first_poll:?}");

        out.enqueue(br#"{"type":"event"}"#.to_vec());
        let result = tokio::time::timeout(Duration::from_secs(5), bridge)
            .await
            .expect("stdout failure must wake the idle bridge");
        drop(requests);

        assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
        assert_eq!(writes.load(Ordering::Relaxed), 1);
    }

    #[derive(Clone, Default)]
    struct CapturedFrames(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for CapturedFrames {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn sdk_reply_rechecks_protected_fields_after_settlement() {
        let late_token = "tok-ABC123";
        let settled = json!({"text": "safe", "state": {}, "finish_reason": late_token});
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
        assert!(reply["value"]["message"].is_string());
        assert_eq!(reply["value"]["node_id"], "helper#1");
    }

    #[tokio::test]
    async fn sdk_reply_redacts_editable_transcript_content_after_settlement() {
        let late_token = "tok-ABC123";
        let settled = json!({
            "text": "safe", "state": {},
            "transcript": [{"role": "user", "content": format!("Use {late_token}")}],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"]["text"], "safe");
        assert_eq!(
            reply["value"]["transcript"],
            json!([{"role": "user", "content": "Use ***"}])
        );
    }

    #[tokio::test]
    async fn sdk_reply_rejects_a_late_secret_in_transcript_identity() {
        let late_token = "tok-ABC123";
        let settled = json!({
            "text": "safe", "state": {},
            "transcript": [
                {"role": "tool_calls",
                    "calls": [{"call_id": late_token, "fn_name": "Read", "fn_arguments": {}}]},
                {"role": "tool_result", "call_id": late_token, "content": "safe"},
            ],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
        assert_eq!(reply["value"]["node_id"], "helper#1");
    }

    #[tokio::test]
    async fn sdk_reply_drops_signed_reasoning_with_late_secret() {
        let late_token = "tok-ABC123";
        let call = json!({"call_id": "call-17", "fn_name": "Read", "fn_arguments": {}});
        let safe_turn = json!({
            "role": "tool_calls", "calls": [call],
            "reasoning": [{"type": "text", "text": "clean reasoning"},
                {"type": "signature", "signature": "clean signature"}],
        });
        let mut unsafe_turn = safe_turn.clone();
        unsafe_turn["reasoning"][0]["text"] = json!(late_token);
        let settled = json!({
            "text": "safe", "state": {}, "transcript": [safe_turn, unsafe_turn],
        });
        let reply = reply_after_registration(settled, None, &[late_token]).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(
            reply["value"]["transcript"],
            json!([safe_turn, {"role": "tool_calls", "calls": [call]}])
        );
    }

    #[tokio::test]
    async fn sdk_reply_rechecks_the_output_schema_after_settlement() {
        let late_token = "tok-ABC123";
        let schema = json!({
            "type": "object",
            "required": ["answer"],
            "properties": {"answer": {"const": late_token}},
        });
        let settled = json!({"text": "safe", "state": {}, "json": {"answer": late_token}});
        assert!(super::valid_output_schema(&schema, &settled["json"]));
        let reply = reply_after_registration(settled, Some(schema), &[late_token]).await;
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["value"]["kind"], "privacy_blocked");
    }

    #[tokio::test]
    async fn sdk_reply_preserves_equivalent_structured_text_after_registration() {
        let schema = json!({"type": "object", "required": ["answer"]});
        let answer = json!({"answer": "clean"});
        let settled = json!({"text": answer.to_string(), "state": {}, "json": answer});
        let cases = [
            (r#""answer":"#, answer.clone()),
            (r#"\"answer\":"#, answer.clone()),
            (r#"clean""#, answer),
            ("clean", json!({"answer": "***"})),
        ];
        for (late_token, admitted) in cases {
            let reply =
                reply_after_registration(settled.clone(), Some(schema.clone()), &[late_token])
                    .await;
            assert_eq!(reply["ok"], true);
            assert_eq!(reply["value"]["json"], admitted);
            let text = reply["value"]["text"].as_str().expect("structured text");
            assert!(!text.contains(late_token));
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(text).expect("valid structured text"),
                admitted
            );
        }
    }

    #[test]
    fn sdk_reply_keeps_clean_command_output_within_fifo_after_wire_repair() {
        command_output_within_fifo(&[r#"true,"type""#], &"x".repeat(1500));
    }

    #[test]
    fn sdk_reply_finds_an_alternate_scalar_within_fifo() {
        command_output_within_fifo(&[r#"fixturetail""#, r"\u0066ixture"], "fixturetail");
    }

    #[test]
    fn sdk_reply_uses_a_single_edit_for_overlapping_matches_within_fifo() {
        command_output_within_fifo(&[r#""x***"#, r#"***y""#], "x***y");
    }

    fn command_output_within_fifo(late_tokens: &[&str], stdout: &str) {
        let redactor = Redactor::default();
        for token in late_tokens {
            redactor.register(token);
        }
        let captured = CapturedFrames::default();
        let value = json!({"ok": true, "stdout": stdout, "stderr": "y".repeat(1500)});
        let canonical = serde_json::to_string(&super::ReplyFrame {
            id: 41,
            ok: true,
            frame_type: "reply",
            value: &value,
        })
        .unwrap();
        assert!(late_tokens.iter().any(|token| canonical.contains(token)));
        // Allow the newline and one alternate scalar escape above the compact reply size.
        let out = SdkOut::new(captured.clone(), canonical.len() + 6).expect("start writer");
        let mut in_flight = InFlight::default();
        in_flight.calls.insert(
            41,
            super::PendingCall {
                kind: super::HostKind::Cmd,
                node_id: Arc::from("fixture#1"),
                structured_reply: None,
                agent: None,
            },
        );
        in_flight
            .write_reply(
                &out,
                &redactor,
                super::ExternalReply {
                    id: 41,
                    ok: true,
                    value: value.clone(),
                },
            )
            .expect("command reply");
        assert_eq!(
            out.shutdown(std::time::Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );
        let bytes = captured.0.lock().unwrap();
        let wire = std::str::from_utf8(&bytes).unwrap();
        assert!(!late_tokens.iter().any(|token| wire.contains(token)));
        let reply: serde_json::Value = serde_json::from_str(wire).expect("single reply");
        assert_eq!(
            reply,
            json!({"type": "reply", "id": 41, "ok": true, "value": value})
        );
    }

    #[tokio::test]
    async fn sdk_reply_can_redact_late_text_with_a_null_output_schema() {
        let late_token = "tok-ABC123";
        let settled = json!({"text": late_token, "state": {}});
        let reply =
            reply_after_registration(settled, Some(serde_json::Value::Null), &[late_token]).await;
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"], json!({"text": "***", "state": {}}));
    }

    #[tokio::test]
    async fn sdk_reply_repairs_marker_collisions_with_different_escapes_in_one_frame() {
        let canaries = [r#"*"}"#, r#"*"]"#, r#"\u002A"}"#, r#"\u002a"]"#];
        let settled = json!({
            "text": "safe", "state": {},
            "json": {"left": {"part": "***"}, "right": ["***"]},
        });
        let reply = reply_after_registration(settled.clone(), None, &canaries).await;
        assert_eq!(reply["id"], 41);
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["value"], settled);
    }

    async fn reply_after_registration(
        mut settled: serde_json::Value,
        schema: Option<serde_json::Value>,
        late_tokens: &[&str],
    ) -> serde_json::Value {
        use orno_core::middleware::{ResolvedMiddleware, privacy::Boundary};

        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let (mut session, requests) = session_with_output(out.clone());
        let mut agent = json!({});
        if let Some(schema) = schema {
            agent["output_schema"] = schema;
        }
        let start: super::StartRequest = serde_json::from_value(json!({
            "plan": {"agents": {"helper": agent}},
            "env": {},
            "secrets": {},
        }))
        .expect("SDK start request");
        session.structured_replies = start.structured_replies();
        let (events, mut runner_events) = mpsc::unbounded_channel();
        let redactor = Arc::new(Redactor::default());
        let request = serde_json::from_value(json!({
            "type": "call", "id": 41, "kind": "agent", "name": "helper",
            "payload": {"prompt": "hello"},
        }))
        .expect("agent call");
        requests.try_send(Ok(request)).expect("queue call");

        let mut run = std::pin::pin!(bridge(&mut session, &events, &redactor));
        let poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");
        let ScriptEvent::Call(call) = runner_events.try_recv().expect("runner received call")
        else {
            panic!("expected an agent call");
        };
        let boundary = Boundary::Structured {
            protected: &["/usage", "/finish_reason"],
            is_valid: &|value| value.get("text").is_some() && value.get("state").is_some(),
        };
        assert!(redactor.protect_json(&mut settled, &ResolvedMiddleware::default(), boundary));
        call.resolve(&settled);
        for token in late_tokens {
            redactor.register(token);
        }

        let poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");
        requests
            .try_send(Ok(Incoming::Finish { output: None }))
            .expect("queue finish");
        assert!(run.await.expect("bridge finished").is_none());
        assert_eq!(
            out.shutdown(std::time::Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );

        let bytes = captured.0.lock().unwrap();
        let wire = std::str::from_utf8(&bytes).unwrap();
        assert!(
            !late_tokens.iter().any(|token| wire.contains(token)),
            "stale protected field reached stdout"
        );
        let reply: serde_json::Value = serde_json::from_str(wire).expect("single reply");
        assert_eq!(reply["type"], "reply");
        reply
    }

    #[test]
    fn streamed_call_flushes_its_redacted_tail_before_the_reply() {
        use orno_core::llm::{StreamDelta, StreamObserver};

        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::new(&BTreeMap::from([(
            "KEY".into(),
            "abc".into(),
        )])));
        let call = prepare_test_agent(&out, &redactor, true);
        let deltas = call
            .agent
            .as_ref()
            .unwrap()
            .deltas
            .as_ref()
            .expect("stream observer");
        for text in ["ab", "c tail", ""] {
            deltas.on_delta(&StreamDelta::Text { text: text.into() });
        }

        let mut in_flight = InFlight::default();
        in_flight.calls.insert(41, call);
        in_flight
            .write_reply(
                &out,
                &redactor,
                super::ExternalReply {
                    id: 41,
                    ok: true,
                    value: json!({"text": "*** tail"}),
                },
            )
            .expect("reply");
        assert_eq!(
            out.shutdown(std::time::Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );

        let bytes = captured.0.lock().unwrap();
        let frames: Vec<serde_json::Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("SDK frame"))
            .collect();
        assert_eq!(
            frames,
            [
                json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": "***"}),
                json!({"type": "delta", "id": 41, "node_id": "helper#1", "kind": "text", "text": " tail"}),
                json!({"type": "reply", "id": 41, "ok": true, "value": {"text": "*** tail"}}),
            ]
        );
    }

    #[test]
    fn sdk_delta_admission_rechecks_the_node_id_after_registration() {
        use orno_core::llm::{StreamDelta, StreamObserver};

        for (late_token, wire_only) in [("helper#1", false), ("helper#1\"", true)] {
            let captured = CapturedFrames::default();
            let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
            let redactor = Arc::new(Redactor::default());
            let call = prepare_test_agent(&out, &redactor, true);
            let deltas = call
                .agent
                .as_ref()
                .unwrap()
                .deltas
                .as_ref()
                .expect("stream observer");
            deltas.on_delta(&StreamDelta::Text {
                text: "first safe chunk".into(),
            });
            redactor.register(late_token);
            deltas.on_delta(&StreamDelta::Text {
                text: "another safe chunk ".repeat(4),
            });

            let mut in_flight = InFlight::default();
            in_flight.calls.insert(41, call);
            in_flight
                .write_reply(
                    &out,
                    &redactor,
                    super::ExternalReply {
                        id: 41,
                        ok: true,
                        value: json!({"text": "safe reply", "state": {}}),
                    },
                )
                .expect("reply");
            let frames = drain_captured_frames(&out, &captured);
            assert_eq!(frames[0]["type"], "delta");
            assert_eq!(frames[0]["text"], "first safe chunk");
            assert_eq!(frames[0]["node_id"], "helper#1");
            let reply = frames.last().unwrap();
            assert_eq!(reply["type"], "reply");
            if wire_only {
                assert_eq!(reply["ok"], true);
                let mut joined = String::new();
                for delta in &frames[1..frames.len() - 1] {
                    assert_eq!(delta["type"], "delta");
                    assert_eq!(delta["node_id"], "helper#1");
                    joined.push_str(delta["text"].as_str().unwrap());
                }
                assert_eq!(joined, "another safe chunk ".repeat(4));
            } else {
                assert_eq!(frames.len(), 2);
                assert_eq!(reply["ok"], false);
                assert_eq!(reply["value"]["kind"], "privacy_blocked");
                assert!(reply["value"].get("node_id").is_none());
            }
            let bytes = captured.0.lock().unwrap();
            let mut lines = std::str::from_utf8(&bytes).unwrap().lines();
            assert!(lines.next().unwrap().contains(late_token));
            assert!(lines.all(|line| !line.contains(late_token)));
        }
    }

    #[test]
    fn sdk_privacy_fallback_keeps_a_safe_core_failure_identity() {
        let captured = CapturedFrames::default();
        let out = SdkOut::new(captured.clone(), 4096).expect("start writer");
        let redactor = Arc::new(Redactor::default());
        let mut in_flight = InFlight::default();
        in_flight
            .calls
            .insert(41, prepare_test_agent(&out, &redactor, false));
        redactor.register("cancelled");
        in_flight
            .write_reply(
                &out,
                &redactor,
                super::ExternalReply {
                    id: 41,
                    ok: false,
                    value: json!({
                        "kind": "cancelled", "reason": "host decision", "message": "host decision",
                        "node_id": "privacy-refusal:41",
                    }),
                },
            )
            .expect("reply");
        let frames = drain_captured_frames(&out, &captured);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["value"]["kind"], "privacy_blocked");
        assert_eq!(frames[0]["value"]["node_id"], "privacy-refusal:41");
    }

    fn drain_captured_frames(out: &SdkOut, captured: &CapturedFrames) -> Vec<serde_json::Value> {
        assert_eq!(
            out.shutdown(std::time::Duration::from_secs(5)),
            super::super::sdk_out::Drain::Clean
        );
        let bytes = captured.0.lock().unwrap();
        std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).expect("SDK frame"))
            .collect()
    }

    fn prepare_test_agent(
        out: &SdkOut,
        redactor: &Arc<Redactor>,
        stream: bool,
    ) -> super::PendingCall {
        let call: super::Call = serde_json::from_value(json!({
            "id": 41, "kind": "agent", "name": "helper", "stream": stream,
            "payload": {"prompt": "hello"},
        }))
        .expect("agent call");
        let (session, _requests) = session_with_output(out.clone());
        let (replies, _receiver) = mpsc::unbounded_channel();
        let (_, pending) = call
            .prepare(
                &mut std::collections::HashMap::new(),
                replies,
                &session,
                redactor,
            )
            .expect("prepare agent call");
        pending
    }

    #[tokio::test]
    async fn settling_a_terminal_request_checks_the_latch_even_without_cancelled_calls() {
        let (mut session, _requests) = session_with_queue_cap(1);
        session.out.enqueue(b"too wide".to_vec());
        assert!(session.out.is_broken());
        let (_replies, mut replies) = mpsc::unbounded_channel();

        let result = InFlight::default()
            .settle(&mut session, &mut replies, &Redactor::default())
            .await;

        assert!(matches!(result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED));
    }

    #[tokio::test]
    async fn a_finish_queued_after_stdout_breaks_leaves_the_runner_failed() {
        let (session, requests) = session_with_queue_cap(1);
        session.out.enqueue(b"too wide".to_vec());
        assert!(session.out.is_broken());
        requests
            .try_send(Ok(Incoming::Finish { output: None }))
            .expect("queue finish");

        let plan = json!({"budget": {"max_agent_calls": 1, "timeout_secs": 5}});
        let inputs = ScriptRunInputs {
            run_id: session.run_id.clone(),
            spec: Arc::new(serde_json::from_value(plan.clone()).expect("run plan")),
            env: BTreeMap::new(),
            clock_ms: 0.0,
            plan_value: plan,
            tape: ScriptTape::default(),
            started_at: tokio::time::Instant::now(),
        };
        let runner = ScriptRunner::new(
            Arc::new(InMemorySink::new()),
            Arc::new(NodeRegistry::new()),
            Arc::new(Redactor::default()),
            RunnerConfig::default(),
        );
        let mut tasks = JoinSet::new();
        let script = session
            .start(&mut tasks, Arc::new(Redactor::default()))
            .expect("start session");

        let outcome = runner.run_with(inputs, |_| Ok(script)).await;

        let expected = ScriptError::Engine(STDOUT_STOPPED.to_string()).to_string();
        assert!(!outcome.ok, "{outcome:?}");
        assert!(
            matches!(&outcome.error, Some(RunFailure::Internal { message }) if message == &expected),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn last_cancelled_reply_breaking_stdout_overrides_either_terminal_request() {
        for terminal in [
            Incoming::Finish {
                output: Some(json!({"done": true})),
            },
            Incoming::Fail {
                message: "host error".to_string(),
                error_type: String::new(),
                stack: String::new(),
            },
        ] {
            let (mut session, requests) = session_with_queue_cap(1);
            let (events, mut runner_events) = mpsc::unbounded_channel();
            let call = serde_json::from_value(json!({
                "type": "call", "id": 1, "kind": "agent", "name": "helper",
                "payload": {"prompt": "who is ada?"},
            }))
            .expect("agent call");
            requests.try_send(Ok(call)).expect("queue call");
            requests
                .try_send(Ok(Incoming::Cancel { id: 1 }))
                .expect("queue cancel");
            requests
                .try_send(Ok(terminal))
                .expect("queue terminal request");

            let redactor = Arc::new(Redactor::default());
            let run = bridge(&mut session, &events, &redactor);
            tokio::pin!(run);
            // Enter settle before replying, so only the reply can trip the latch.
            let first_poll = std::future::poll_fn(|cx| Poll::Ready(run.as_mut().poll(cx))).await;
            assert!(
                first_poll.is_pending(),
                "terminal request returned before the cancelled reply"
            );
            let ScriptEvent::Call(call) = runner_events.try_recv().expect("runner received call")
            else {
                panic!("expected an agent call");
            };
            call.reject(&json!({"kind": "cancelled"}));

            let result = run.await;

            assert!(
                matches!(&result, Err(ScriptError::Engine(message)) if message == STDOUT_STOPPED),
                "{result:?}"
            );
        }
    }
}
