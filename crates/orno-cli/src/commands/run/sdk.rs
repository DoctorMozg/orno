//! Private stdio protocol between SDK clients and the Rust runner.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::thread;

use anyhow::{Context, Result, anyhow, bail, ensure};
use orno_core::error::ScriptError;
use orno_core::events::{CallMetadata, StreamingSink};
use orno_core::execution::{RunnerConfig, ScriptRunOutcome, new_run_id};
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use orno_core::tool::{CallbackCall, CallbackHub, CallbackReply};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer};
use serde_json::{Number, Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use super::{RunFlags, max_parallel_calls};

/// Version of the frames below; the `ready` frame announces it.
const PROTOCOL: u32 = 1;

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    incoming: mpsc::Receiver<Result<Incoming>>,
    callbacks: Arc<CallbackHub>,
    callback_calls: mpsc::UnboundedReceiver<CallbackCall>,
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
}

#[derive(Deserialize)]
struct Call {
    id: u32,
    kind: CallKind,
    name: String,
    payload: Value,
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
            incoming: receiver,
            callbacks,
            callback_calls,
        };
        send(&json!({
            "type": "ready",
            "run_id": session.run_id,
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": PROTOCOL,
        }))?;
        match session.incoming.recv().await.transpose()? {
            Some(Incoming::Start(plan)) => Ok((session, plan)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(mut self, tasks: &mut JoinSet<()>) -> Result<ScriptRun> {
        send(&json!({"type": "started"}))?;
        let (events, receiver) = mpsc::unbounded_channel();
        tasks.spawn(async move {
            let result = bridge(&mut self, &events).await;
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
) -> Result<Option<Value>, ScriptError> {
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let mut seq = HashMap::new();
    loop {
        tokio::select! {
            request = session.incoming.recv() => match request {
                Some(Ok(Incoming::Call(call))) => {
                    let call = call.prepare(&mut seq, reply_tx.clone())
                        .map_err(|err| protocol_error(&err))?;
                    events.send(ScriptEvent::Call(call)).map_err(|_| ScriptError::Cancelled)?;
                },
                Some(Ok(Incoming::Finish { output })) => return Ok(output),
                Some(Ok(Incoming::Fail { message, error_type, stack })) => {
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
                Some(Ok(Incoming::Start(_))) => {
                    return Err(ScriptError::Engine("SDK run was already started".to_string()));
                },
                Some(Err(err)) => return Err(protocol_error(&err)),
                None => return Err(ScriptError::Cancelled),
            },
            Some(reply) = replies.recv() => {
                send(&json!({"type": "reply", "id": reply.id, "ok": reply.ok, "value": reply.value}))
                    .map_err(|err| protocol_error(&err))?;
            },
            Some(call) = session.callback_calls.recv() => {
                send(&json!({
                    "type": "tool_call",
                    "id": call.id,
                    "tool": call.tool,
                    "args": call.args,
                    "agent_node_id": call.agent_node_id,
                }))
                .map_err(|err| protocol_error(&err))?;
            },
        }
    }
}

impl Call {
    fn prepare(
        self,
        seq: &mut HashMap<String, u32>,
        replies: mpsc::UnboundedSender<ExternalReply>,
    ) -> Result<HostCall> {
        let kind = HostKind::from(self.kind);
        ensure!(
            self.payload.is_object(),
            "SDK call payload must be an object"
        );
        if matches!(kind, HostKind::Worktree | HostKind::Merge) {
            ensure!(self.name == kind.as_str(), "invalid SDK operation name");
        }
        let ordinal = seq.entry(self.name.clone()).or_default();
        *ordinal += 1;
        HostCall::external(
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
        .context("preparing SDK host call")
    }
}

fn present_json<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

fn protocol_error(err: &anyhow::Error) -> ScriptError {
    tracing::debug!(error = %err, "SDK run protocol closed");
    ScriptError::Engine(err.to_string())
}

pub(super) fn send_finished(outcome: &ScriptRunOutcome) -> Result<()> {
    let error = outcome.error.as_ref().map(ToString::to_string);
    let mut finished = json!({"type": "finished", "ok": outcome.ok});
    if let Some(output) = &outcome.output {
        finished["output"] = output.clone();
    }
    if let Some(error) = error {
        finished["error"] = Value::String(error);
    }
    send(&finished)
}

fn send(message: &Value) -> Result<()> {
    let line = serde_json::to_vec(message).context("encoding an SDK run response")?;
    write_line(&[&line]).context("writing an SDK run response")
}

pub(super) fn event_sink() -> StreamingSink {
    StreamingSink::new(Box::new(EventWriter(Vec::new())))
}

// StreamingSink assigns and serializes the envelope. Keep the whole
// frame under one stdout lock so a concurrent reply cannot split it.
struct EventWriter(Vec<u8>);

impl Write for EventWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = write_line(&[
            br#"{"type":"event","event":"#,
            self.0.trim_ascii_end(),
            b"}",
        ]);
        self.0.clear();
        result
    }
}

fn write_line(parts: &[&[u8]]) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    for part in parts {
        stdout.write_all(part)?;
    }
    stdout.write_all(b"\n")?;
    stdout.flush()
}
