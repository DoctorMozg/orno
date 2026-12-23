//! Tape capture at the event sink and ordered writes on a dedicated I/O thread.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use async_trait::async_trait;
use tokio::sync::oneshot;
use tracing::instrument;

use crate::error::TapeError;
use crate::events::{CallMetadata, Event, EventSink, NodeFailure};
use crate::util::TapeFile;
use crate::util::tape::{TapeIoHooks, copy_io_error};

use super::{
    CallEntry, CallLine, CallResult, CallUsage, InterruptStage, QueuedCall, RunEventLine,
    TapeHeader, TapeLine, TapePhase,
};

/// Sink decorator that captures a run's events for its tape.
pub struct TapeRecorder {
    inner: Arc<dyn EventSink>,
    path: PathBuf,
    writer: mpsc::Sender<WriteRequest>,
    state: Mutex<State>,
    // The order assigned in capture must agree with downstream publication.
    publication: tokio::sync::Mutex<()>,
}

struct State {
    phase: TapePhase,
    run_started: bool,
    pending: HashMap<String, CapturedCall>,
    next_position: u64,
}

#[derive(Default)]
struct CapturedCall {
    events: Vec<Event>,
    positions: Vec<u64>,
}

impl State {
    fn capture_call(&mut self, node_id: &str, event: Option<&Event>) {
        let call = self.pending.entry(node_id.to_string()).or_default();
        call.positions.push(self.next_position);
        self.next_position += 1;
        call.events.extend(event.cloned());
    }
}

impl std::fmt::Debug for TapeRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TapeRecorder")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

/// What a finished call hands the recorder.
pub(crate) struct FinishedCall {
    pub(crate) node_id: String,
    pub(crate) metadata: CallMetadata,
    pub(crate) request_hash: String,
    pub(crate) failure: Option<NodeFailure>,
    pub(crate) result: CallResult,
    pub(crate) usage: CallUsage,
    pub(crate) terminal_succeeded: bool,
}

enum WriteRequest {
    Append(Box<TapeLine>),
    Sync(oneshot::Sender<io::Result<()>>),
}

impl TapeRecorder {
    /// Create the recording at `path` and wait until its header has been written.
    ///
    /// Errors: `TapeError::Io` when the file exists or cannot be written.
    #[instrument(level = "debug", skip_all)]
    pub async fn create(
        path: &Path,
        header: TapeHeader,
        inner: Arc<dyn EventSink>,
    ) -> Result<Arc<Self>, TapeError> {
        Self::create_with_hooks(path, header, inner, TapeIoHooks::default()).await
    }

    /// Create a recorder with injectable I/O checkpoints.
    #[doc(hidden)]
    pub async fn create_with_hooks(
        path: &Path,
        header: TapeHeader,
        inner: Arc<dyn EventSink>,
        hooks: TapeIoHooks,
    ) -> Result<Arc<Self>, TapeError> {
        let (writer, requests) = mpsc::channel();
        let (ready, opened) = oneshot::channel();
        let worker_path = path.to_path_buf();
        std::thread::Builder::new()
            .name("orno-tape".into())
            .spawn(move || {
                let file = TapeFile::create_with_hooks(worker_path, hooks).and_then(|file| {
                    file.append(&TapeLine::Header(header))?;
                    Ok(file)
                });
                match file {
                    Ok(file) => {
                        if ready.send(Ok(())).is_ok() {
                            write_tape(&file, &requests);
                        }
                    },
                    Err(error) => drop(ready.send(Err(error))),
                }
            })
            .map_err(|source| tape_io(path, source))?;
        opened
            .await
            .unwrap_or_else(|_| Err(writer_stopped()))
            .map_err(|source| tape_io(path, source))?;
        Ok(Arc::new(Self {
            inner,
            path: path.to_path_buf(),
            writer,
            publication: tokio::sync::Mutex::new(()),
            state: Mutex::new(State {
                phase: TapePhase::Before,
                run_started: false,
                pending: HashMap::new(),
                next_position: 0,
            }),
        }))
    }

    /// Enqueue a terminal call with the events captured for it.
    pub(crate) fn complete(&self, call: FinishedCall) {
        let captured = self
            .lock()
            .pending
            .remove(&call.node_id)
            .unwrap_or_default();
        let entry = CallEntry {
            node_id: call.node_id,
            metadata: call.metadata,
            request_hash: call.request_hash,
            failure: call.failure,
            result: call.result,
            usage: call.usage,
            events: captured.events,
        };
        self.append(TapeLine::Call(CallLine {
            entry,
            order: Some(captured.positions),
            terminal_succeeded: call.terminal_succeeded,
        }));
    }

    /// After the run stops publishing events, wait for queued lines and durable sync.
    ///
    /// Errors: `TapeError::Io` for the first failed write or synchronization.
    #[instrument(level = "debug", skip_all)]
    pub async fn finish(&self) -> Result<(), TapeError> {
        let (reply, result) = oneshot::channel();
        self.writer
            .send(WriteRequest::Sync(reply))
            .map_err(|_| tape_io(&self.path, writer_stopped()))?;
        result
            .await
            .unwrap_or_else(|_| Err(writer_stopped()))
            .map_err(|source| tape_io(&self.path, source))
    }

    pub(in crate::execution) fn record_terminal(
        &self,
        interruption: Option<InterruptStage>,
        queued: Vec<QueuedCall>,
    ) {
        let mut state = self.lock();
        if state.phase != TapePhase::After {
            state.phase = TapePhase::After;
            if let Some(stage) = interruption {
                self.append(TapeLine::Interrupted {
                    stage,
                    run_started: state.run_started,
                    queued: if stage == InterruptStage::AfterScript {
                        queued
                    } else {
                        Vec::new()
                    },
                });
            }
        }
    }

    fn capture(&self, event: &Event) {
        let mut state = self.lock();
        match event {
            Event::RunFinished { .. } => state.phase = TapePhase::After,
            Event::RunStarted { .. } => {
                if state.phase == TapePhase::Before {
                    state.phase = TapePhase::Drain;
                    state.run_started = true;
                }
            },
            Event::NodeStarted { node_id, .. } | Event::NodeFinished { node_id, .. } => {
                state.capture_call(node_id, None);
            },
            other => {
                if let Some(node_id) = other.node_id() {
                    state.capture_call(node_id, Some(other));
                } else {
                    let position = (state.phase == TapePhase::Drain).then(|| {
                        state.next_position += 1;
                        state.next_position - 1
                    });
                    self.append(TapeLine::RunEvent(RunEventLine {
                        phase: state.phase,
                        event: other.clone(),
                        position,
                    }));
                }
            },
        }
    }

    fn append(&self, line: TapeLine) {
        // A disconnected writer is reported by the awaited finish path.
        drop(self.writer.send(WriteRequest::Append(Box::new(line))));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn write_tape(file: &TapeFile, requests: &mpsc::Receiver<WriteRequest>) {
    let mut failed = None;
    for request in requests {
        match request {
            WriteRequest::Append(line) if failed.is_none() => {
                failed = file.append(&*line).err();
            },
            WriteRequest::Append(_) => {},
            WriteRequest::Sync(reply) => {
                let result = failed
                    .as_ref()
                    .map_or_else(|| file.flush(), |error| Err(copy_io_error(error)));
                drop(reply.send(result));
            },
        }
    }
}

fn writer_stopped() -> io::Error {
    io::Error::other("recording writer stopped")
}

fn tape_io(path: &Path, source: io::Error) -> TapeError {
    TapeError::Io {
        path: path.display().to_string(),
        source,
    }
}

#[async_trait]
impl EventSink for TapeRecorder {
    #[instrument(level = "trace", skip_all)]
    async fn record(&self, event: Event) {
        let _publication = self.publication.lock().await;
        self.capture(&event);
        self.inner.record(event).await;
    }
}
