//! The writing side of a recording: an `EventSink` that captures each
//! node's events as they pass and appends a call entry when the call ends.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;

use crate::error::TapeError;
use crate::events::{CallMetadata, Event, EventSink};
use crate::util::TapeFile;

use super::{CallEntry, CallResult, CallUsage, RunEventLine, TapeHeader, TapeLine, TapePhase};
use crate::events::NodeFailure;

/// Sink decorator that records a run. Hand it the sink events normally go
/// to; give the same `Arc` to everything that emits.
pub struct TapeRecorder {
    inner: Arc<dyn EventSink>,
    file: TapeFile,
    state: Mutex<State>,
}

struct State {
    phase: TapePhase,
    /// Events of calls still running, by node id.
    pending: HashMap<String, Vec<Event>>,
    /// First write failure; later writes are skipped and `finish` reports it.
    failed: Option<String>,
}

impl std::fmt::Debug for TapeRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TapeRecorder")
            .field("path", &self.file.path())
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
}

impl TapeRecorder {
    /// Create the recording at `path` and write `header`.
    ///
    /// Errors: `TapeError::Io` when the file exists or cannot be written.
    pub fn create(
        path: &Path,
        header: TapeHeader,
        inner: Arc<dyn EventSink>,
    ) -> Result<Arc<Self>, TapeError> {
        let io = |source| TapeError::Io {
            path: path.display().to_string(),
            source,
        };
        let file = TapeFile::create(path).map_err(io)?;
        file.append(&TapeLine::Header(header)).map_err(io)?;
        Ok(Arc::new(Self {
            inner,
            file,
            state: Mutex::new(State {
                phase: TapePhase::Before,
                pending: HashMap::new(),
                failed: None,
            }),
        }))
    }

    /// Append the entry of a finished call, with the events captured for it.
    pub(crate) fn complete(&self, call: FinishedCall) {
        let mut state = self.lock();
        let events = state.pending.remove(&call.node_id).unwrap_or_default();
        let entry = CallEntry {
            node_id: call.node_id,
            metadata: call.metadata,
            request_hash: call.request_hash,
            failure: call.failure,
            result: call.result,
            usage: call.usage,
            events,
        };
        self.append(&mut state, &TapeLine::Call(entry));
    }

    /// Fsync the recording and report a write that failed along the way.
    ///
    /// Errors: `TapeError::Io` for the first failed write, or the sync.
    pub fn finish(&self) -> Result<(), TapeError> {
        let io = |source| TapeError::Io {
            path: self.file.path().display().to_string(),
            source,
        };
        if let Some(message) = self.lock().failed.clone() {
            return Err(io(std::io::Error::other(message)));
        }
        self.file.flush().map_err(io)
    }

    fn capture(&self, event: &Event) {
        let mut state = self.lock();
        match event {
            Event::RunFinished { .. } => state.phase = TapePhase::After,
            // The driver emits these around every call itself, live or
            // replayed, and the run's own bookends are not a call's.
            Event::RunStarted { .. } | Event::NodeStarted { .. } | Event::NodeFinished { .. } => {},
            other => {
                if let Some(node_id) = other.node_id() {
                    state
                        .pending
                        .entry(node_id.to_string())
                        .or_default()
                        .push(other.clone());
                } else {
                    let line = TapeLine::RunEvent(RunEventLine {
                        phase: state.phase,
                        event: other.clone(),
                    });
                    self.append(&mut state, &line);
                }
            },
        }
    }

    fn append(&self, state: &mut State, line: &TapeLine) {
        if state.failed.is_some() {
            return;
        }
        if let Err(error) = self.file.append(line) {
            tracing::error!(file.path = %self.file.path().display(), %error, "recording write failed");
            state.failed = Some(error.to_string());
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl EventSink for TapeRecorder {
    async fn record(&self, event: Event) {
        self.capture(&event);
        self.inner.record(event).await;
    }
}
