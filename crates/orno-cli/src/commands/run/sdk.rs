//! Private stdio protocol between SDK clients and the Rust runner.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead, Write};
use std::thread;

use anyhow::{Context, Result, bail, ensure};
use orno_core::error::ScriptError;
use orno_core::events::{CallMetadata, StreamingSink};
use orno_core::execution::{ScriptRunOutcome, new_run_id};
use orno_core::script::{CallRequest, ExternalReply, HostCall, HostKind, ScriptEvent, ScriptRun};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

pub(super) struct Session {
    pub(super) run_id: String,
    pub(super) disconnected: oneshot::Receiver<()>,
    incoming: mpsc::Receiver<Result<Incoming>>,
}

#[derive(Deserialize)]
pub(super) struct StartRequest {
    pub(super) plan: Value,
    pub(super) env: BTreeMap<String, String>,
    pub(super) secrets: Vec<String>,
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
    pub(super) async fn open() -> Result<(Self, StartRequest)> {
        let (incoming, receiver) = mpsc::channel(32);
        let (connection, disconnected) = oneshot::channel();
        // A blocked stdin read cannot delay Tokio shutdown on a budget breach.
        thread::Builder::new()
            .name("orno-sdk-stdin".to_string())
            .spawn(move || {
                read_requests(&incoming);
                drop(connection);
            })
            .context("starting the SDK protocol reader")?;
        let mut session = Self {
            run_id: new_run_id(),
            disconnected,
            incoming: receiver,
        };
        send(&json!({"type": "ready", "run_id": session.run_id}))?;
        match session.incoming.recv().await.transpose()? {
            Some(Incoming::Start(plan)) => Ok((session, plan)),
            _ => bail!("expected an SDK run plan"),
        }
    }

    pub(super) fn start(mut self, tasks: &mut JoinSet<()>) -> Result<ScriptRun> {
        send(&json!({"type": "started"}))?;
        let (events, receiver) = mpsc::unbounded_channel();
        tasks.spawn(async move {
            let result = bridge(&mut self.incoming, &events).await;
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
    incoming: &mut mpsc::Receiver<Result<Incoming>>,
    events: &mpsc::UnboundedSender<ScriptEvent>,
) -> Result<Option<Value>, ScriptError> {
    let (reply_tx, mut replies) = mpsc::unbounded_channel::<ExternalReply>();
    let mut seq = HashMap::new();
    loop {
        tokio::select! {
            request = incoming.recv() => match request {
                Some(Ok(Incoming::Call(call))) => {
                    let call = call.prepare(&mut seq, reply_tx.clone())
                        .map_err(|err| protocol_error(&err))?;
                    events.send(ScriptEvent::Call(call)).map_err(|_| ScriptError::Cancelled)?;
                },
                Some(Ok(Incoming::Finish { output })) => return Ok(output),
                Some(Ok(Incoming::Fail { message })) => {
                    return Err(ScriptError::Exception { message, stack: String::new() });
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
