//! Tape capture at the event sink and ordered writes on a dedicated I/O thread.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use async_trait::async_trait;
use tokio::sync::oneshot;
use tracing::instrument;

use crate::error::TapeError;
use crate::events::{BudgetKind, CallMetadata, Event, EventSink, NodeFailure, RunFailure};
use crate::util::TapeFile;
use crate::util::tape::{TapeIoHooks, copy_io_error};

use super::{
    CallEntry, CallLine, CallResult, CallUsage, InterruptStage, RecordedCall, RunEventLine,
    TAPE_FORMAT_VERSION, TapeHeader, TapeLine, TapePhase, TerminalRecord,
};

/// Sink decorator or external recorder that captures a run's events for its tape.
pub struct TapeRecorder {
    inner: Option<Arc<dyn EventSink>>,
    path: PathBuf,
    writer: mpsc::Sender<WriteRequest>,
    state: Mutex<State>,
    // The order assigned in capture must agree with downstream publication.
    publication: tokio::sync::Mutex<()>,
}

enum PendingOutput {
    Call(String),
    DrainEvent(Box<RunEventLine>),
}

struct State {
    phase: TapePhase,
    run_started: bool,
    pending: HashMap<String, CapturedCall>,
    pending_output: VecDeque<PendingOutput>,
    completed: HashMap<String, CallLine>,
    recorded_nodes: HashSet<String>,
    next_position: u64,
    halted: bool,
    finalized: bool,
}

#[derive(Default)]
struct CapturedCall {
    events: Vec<Event>,
    positions: Vec<u64>,
    finished: bool,
}

impl State {
    fn capture_call(&mut self, node_id: &str, event: Option<&Event>, finished: bool) {
        let call = self.pending.entry(node_id.to_string()).or_default();
        call.positions.push(self.next_position);
        self.next_position += 1;
        call.events.extend(event.cloned());
        if finished {
            call.finished = true;
            self.pending_output
                .push_back(PendingOutput::Call(node_id.to_string()));
        }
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
        Self::create_impl(path, header, Some(inner), hooks).await
    }

    /// Create an external recorder whose caller supplies events via [`Self::capture_event`].
    ///
    /// Errors: `TapeError::Io` when the file exists or cannot be written.
    #[instrument(level = "debug", skip_all)]
    pub async fn create_external(path: &Path, header: TapeHeader) -> Result<Arc<Self>, TapeError> {
        Self::create_external_with_hooks(path, header, TapeIoHooks::default()).await
    }

    /// Create an external recorder with injectable I/O checkpoints.
    #[doc(hidden)]
    pub async fn create_external_with_hooks(
        path: &Path,
        header: TapeHeader,
        hooks: TapeIoHooks,
    ) -> Result<Arc<Self>, TapeError> {
        Self::create_impl(path, header, None, hooks).await
    }

    /// Write a durable single-line refused header (validates non-empty message, cleans up partial file on error).
    ///
    /// Errors: `TapeError::Header` if `header.refused` is missing or empty, `TapeError::Io` on I/O failure.
    #[instrument(level = "debug", skip_all)]
    pub async fn write_refused_header(path: &Path, header: TapeHeader) -> Result<(), TapeError> {
        Self::write_refused_header_with_hooks(path, header, TapeIoHooks::default()).await
    }

    /// Write a durable single-line refused header with injectable I/O checkpoints.
    #[doc(hidden)]
    pub async fn write_refused_header_with_hooks(
        path: &Path,
        header: TapeHeader,
        hooks: TapeIoHooks,
    ) -> Result<(), TapeError> {
        if header
            .refused
            .as_ref()
            .is_none_or(|refusal| refusal.message.is_empty())
        {
            return Err(TapeError::Header {
                path: path.display().to_string(),
                expected: TAPE_FORMAT_VERSION,
                reason: "a refused recording header must carry a non-empty refusal message"
                    .to_owned(),
            });
        }
        let worker_path = path.to_path_buf();
        let (tx, rx) = oneshot::channel();
        let (ack_tx, ack_rx) = oneshot::channel::<()>();
        std::thread::Builder::new()
            .name("orno-tape-io".into())
            .spawn(move || {
                let result =
                    TapeFile::create_with_hooks(worker_path.clone(), hooks).and_then(|file| {
                        let written = file
                            .append(&TapeLine::Header(header))
                            .and_then(|()| file.flush());
                        drop(file);
                        if let Err(error) = written {
                            drop(std::fs::remove_file(&worker_path));
                            return Err(error);
                        }
                        Ok(())
                    });
                let ok = result.is_ok();
                if (tx.send(result).is_err() || ack_rx.blocking_recv().is_err()) && ok {
                    drop(std::fs::remove_file(&worker_path));
                }
            })
            .map_err(|source| tape_io(path, source))?;
        rx.await
            .unwrap_or_else(|_| Err(writer_stopped()))
            .map_err(|source| tape_io(path, source))?;
        let _ = ack_tx.send(());
        Ok(())
    }

    async fn create_impl(
        path: &Path,
        header: TapeHeader,
        inner: Option<Arc<dyn EventSink>>,
        hooks: TapeIoHooks,
    ) -> Result<Arc<Self>, TapeError> {
        let (writer, requests) = mpsc::channel();
        let (ready, opened) = oneshot::channel();
        let (ack_tx, ack_rx) = oneshot::channel::<()>();
        let worker_path = path.to_path_buf();
        std::thread::Builder::new()
            .name("orno-tape".into())
            .spawn(move || {
                let file =
                    TapeFile::create_with_hooks(worker_path.clone(), hooks).and_then(|file| {
                        if let Err(error) = file.append(&TapeLine::Header(header)) {
                            drop(file);
                            drop(std::fs::remove_file(&worker_path));
                            return Err(error);
                        }
                        Ok(file)
                    });
                match file {
                    Ok(file) => {
                        if ready.send(Ok(())).is_ok() && ack_rx.blocking_recv().is_ok() {
                            write_tape(&file, &requests);
                        } else {
                            drop(file);
                            drop(std::fs::remove_file(&worker_path));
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
        let recorder = Arc::new(Self {
            inner,
            path: path.to_path_buf(),
            writer,
            publication: tokio::sync::Mutex::new(()),
            state: Mutex::new(State {
                phase: TapePhase::Before,
                run_started: false,
                pending: HashMap::new(),
                pending_output: VecDeque::new(),
                completed: HashMap::new(),
                recorded_nodes: HashSet::new(),
                next_position: 0,
                halted: false,
                finalized: false,
            }),
        });
        let _ = ack_tx.send(());
        Ok(recorder)
    }

    pub(crate) fn has_inner(&self) -> bool {
        self.inner.is_some()
    }

    /// Observe an event in exact publication order for an external recorder.
    pub fn capture_event(&self, event: &Event) {
        self.capture(event);
    }

    /// Commit a settled call from an external publisher in exact finish order.
    pub fn record_settled_call(&self, call: RecordedCall) {
        self.complete(FinishedCall {
            node_id: call.node_id,
            metadata: call.metadata,
            request_hash: call.request_hash,
            failure: call.failure,
            result: call.result,
            usage: call.usage,
            terminal_succeeded: false,
        });
    }

    /// Enqueue a terminal call with the events captured for it.
    pub(crate) fn complete(&self, call: FinishedCall) {
        let mut state = self.lock();
        if state.halted || state.finalized {
            return;
        }
        if !state
            .pending
            .get(&call.node_id)
            .is_some_and(|captured| captured.finished)
        {
            return;
        }
        if !state.recorded_nodes.insert(call.node_id.clone()) {
            return;
        }
        let captured = state
            .pending
            .remove(&call.node_id)
            .expect("finished call present");
        let node_id = call.node_id.clone();
        let entry = CallEntry {
            node_id: call.node_id,
            metadata: call.metadata,
            request_hash: call.request_hash,
            failure: call.failure,
            result: call.result,
            usage: call.usage,
            events: captured.events,
        };
        state.completed.insert(
            node_id,
            CallLine {
                entry,
                order: Some(captured.positions),
                terminal_succeeded: call.terminal_succeeded,
            },
        );
        self.flush_ready(&mut state);
    }

    /// Record a startup failure before script start and halt further writes.
    #[cfg_attr(
        not(feature = "mcp"),
        expect(
            dead_code,
            reason = "called by start_mcp when the mcp feature is enabled"
        )
    )]
    pub(in crate::execution) fn record_startup_failure(&self, failure: RunFailure) {
        let mut state = self.lock();
        if state.halted || state.finalized {
            return;
        }
        state.phase = TapePhase::After;
        state.halted = true;
        state.finalized = true;
        self.append(TapeLine::StartupFailed { failure });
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

    pub(in crate::execution) fn record_terminal(&self, terminal: TerminalRecord) {
        let mut state = self.lock();
        if state.finalized {
            return;
        }
        self.flush_ready(&mut state);
        state.phase = TapePhase::After;
        state.halted = true;
        state.finalized = true;
        if !state.pending_output.is_empty() || !state.pending.is_empty() {
            return;
        }
        if let Some(stage) = terminal.interruption {
            self.append(TapeLine::Interrupted {
                stage,
                run_started: state.run_started,
                queued: if stage == InterruptStage::AfterScript {
                    terminal.queued
                } else {
                    Vec::new()
                },
            });
        } else if let Some(kind @ BudgetKind::WallClock) = terminal.budget_breach {
            self.append(TapeLine::BudgetBreached { kind });
        }
    }

    fn flush_ready(&self, state: &mut State) {
        while let Some(front) = state.pending_output.front() {
            match front {
                PendingOutput::Call(node_id) => {
                    if let Some(line) = state.completed.remove(node_id) {
                        state.pending_output.pop_front();
                        self.append(TapeLine::Call(line));
                    } else {
                        break;
                    }
                },
                PendingOutput::DrainEvent(_) => {
                    let Some(PendingOutput::DrainEvent(line)) = state.pending_output.pop_front()
                    else {
                        unreachable!("checked DrainEvent at front");
                    };
                    self.append(TapeLine::RunEvent(*line));
                },
            }
        }
    }

    fn capture(&self, event: &Event) {
        let mut state = self.lock();
        if state.halted || state.finalized {
            return;
        }
        match event {
            Event::RunFinished { .. } => state.phase = TapePhase::After,
            Event::RunStarted { .. } => {
                if state.phase == TapePhase::Before {
                    state.phase = TapePhase::Drain;
                    state.run_started = true;
                }
            },
            Event::NodeStarted { node_id, .. } => state.capture_call(node_id, None, false),
            Event::NodeFinished { node_id, .. } => state.capture_call(node_id, None, true),
            other => {
                if let Some(node_id) = other.node_id() {
                    state.capture_call(node_id, Some(other), false);
                } else if state.phase == TapePhase::Drain {
                    let position = state.next_position;
                    state.next_position += 1;
                    state
                        .pending_output
                        .push_back(PendingOutput::DrainEvent(Box::new(RunEventLine {
                            phase: TapePhase::Drain,
                            event: other.clone(),
                            position: Some(position),
                        })));
                    self.flush_ready(&mut state);
                } else {
                    self.append(TapeLine::RunEvent(RunEventLine {
                        phase: state.phase,
                        event: other.clone(),
                        position: None,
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
        if let Some(inner) = &self.inner {
            inner.record(event).await;
        }
    }
}
