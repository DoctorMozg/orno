//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

mod loader;
mod matching;
mod timeline_scan;

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::OnceLock;

use tracing::instrument;

use crate::error::TapeError;
use crate::events::{BudgetKind, Event, RunFailure};
use crate::script::HostCall;
#[cfg(all(test, unix))]
use crate::util::tape::REPLAY_LOAD_PROBE;
use crate::util::tape::{TapeReadError, TapeReader};

use super::order::Publication;
use super::{CallLine, InterruptStage, QueuedCall, TapeHeader, TapeHost, TapeLine, TapePhase};
use loader::{LoadedEntries, header_error, load_entries, read_header};

/// What to do with a call the recording cannot answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnMiss {
    /// End the run: a replay must not touch the outside world.
    Fail,
    /// Run it live, and every call that starts after it (`--resume`).
    GoLive,
}

/// The verdict on one call.
#[derive(Debug)]
pub(crate) enum Decision {
    /// Answer from this entry.
    Replay(Box<CallLine>),
    /// Run for real.
    Live,
    /// Refuse; the run ends. Carries why.
    Miss(String),
}

/// A loaded recording that answers calls by node id and request hash.
///
/// A call takes the entry with its node id when the request hash agrees,
/// and otherwise the earliest unused entry with the same hash. Ids count
/// calls in start order. On a tape without active publication ordering, sibling
/// completion can differ from the recording. Equal hashes mean equal requests,
/// so either recorded answer is valid. Strict replay with complete
/// ordering data matches requests against the recorded start positions.
/// An unsettled entry publishes its terminal event in strict replay of an
/// interruption. It is a miss on resume, where a hit must supply an answer.
/// The driver asks in JS call order. The first call no entry answers is the
/// miss. With `OnMiss::GoLive` the tape is
/// then closed: that call and every call started after it run live, even
/// one whose key would still match. A later call may read what the live
/// one changed, such as a test command run after a rewritten fix, so its
/// recorded answer cannot be trusted. Calls already replayed stay replayed.
/// Under `Promise.all` the order is the order the calls were made in, so a
/// killed run's finished siblings that follow an unfinished call re-run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AfterScriptQueueMode {
    None,
    Ordered,
    LegacySingleReply,
    InsufficientTimeline,
}

#[derive(Debug, Clone)]
pub struct ReplayTape {
    /// The file as given to [`Self::load`], for error messages.
    path: String,
    header: TapeHeader,
    /// Keyed by node id, with each entry's line order for tie-breaking.
    calls: HashMap<String, (usize, CallLine)>,
    /// Built on the first full-hash fallback from the remaining replayable calls.
    fallback: OnceLock<HashMap<String, VecDeque<String>>>,
    /// Resume only: recorded ids consumed by a call under another id, so still recorded.
    displaced: HashSet<String>,
    /// Unpositioned events before and after the run, in file order.
    run_events: Vec<(TapePhase, Event)>,
    /// Shutdown events recorded after every call publication, in position order.
    trailing: Vec<Event>,
    interruption: Option<(InterruptStage, bool)>,
    startup_failure: Option<RunFailure>,
    budget_breach: Option<BudgetKind>,
    has_terminal_call_cutoff: bool,
    queued: VecDeque<QueuedCall>,
    after_script_queue_mode: AfterScriptQueueMode,
    publications: VecDeque<Publication>,
    on_miss: OnMiss,
    closed: bool,
}

impl ReplayTape {
    pub(crate) const REQUEST_DIFFERS: &'static str = "its request differs from the recorded one";
    pub(in crate::execution::script_run) const MISSING_CALL: &'static str =
        "the recording has no such call";
    pub(in crate::execution::script_run) const INSUFFICIENT_TIMELINE: &'static str =
        "the recording cannot establish the call order for queued replay";
    pub(in crate::execution::script_run) const UNRESOLVED_FRONTIER: &'static str =
        "the recording has unresolved replay evidence";
    pub(in crate::execution::script_run) const AMBIGUOUS_IDENTITY: &'static str =
        "the recording cannot identify the call unambiguously";

    /// Load a recording. A torn last line, left by a killed run, is dropped.
    ///
    /// The file is opened once and its header checked before any other line
    /// is decoded.
    ///
    /// Strict replay (`OnMiss::Fail`) checks that calls and shutdown events
    /// cover one publication order; resume drops recorded run events.
    ///
    /// Errors: `TapeError::Io` for an unreadable or malformed file,
    /// `Header` when the first line is not a current header,
    /// `DuplicateCall` when two entries share a node id,
    /// `Timeline` when strict replay cannot order the recorded positions.
    pub fn load(path: &Path, on_miss: OnMiss) -> Result<Self, TapeError> {
        let shown = path.display().to_string();
        let io = |source| TapeError::Io {
            path: shown.clone(),
            source,
        };
        let mut reader = TapeReader::open(path).map_err(io)?;
        let header = read_header(reader.next_raw().map_err(io)?, &shown)?;
        let (lines, torn_tail) = reader.decode_rest::<TapeLine>().map_err(|err| match err {
            TapeReadError::Io(source) => io(source),
            TapeReadError::CorruptBody { line, .. } => TapeError::CorruptBody {
                path: shown.clone(),
                line,
            },
        })?;
        if header.refused.is_some() && (!lines.is_empty() || torn_tail) {
            return Err(header_error(
                &shown,
                "a refused recording must not contain trailing data",
            ));
        }
        let LoadedEntries {
            calls,
            run_events,
            trailing,
            interruption,
            startup_failure,
            budget_breach,
            has_terminal_call_cutoff,
            queued,
            publications,
            after_script_queue_mode,
        } = load_entries(lines.into_iter(), &shown, on_miss, torn_tail)?;
        tracing::debug!(
            calls = calls.len(),
            ordered_publications = publications.len(),
            "recording loaded"
        );
        Ok(Self {
            path: shown,
            header,
            calls,
            fallback: OnceLock::new(),
            displaced: HashSet::new(),
            run_events,
            trailing,
            interruption,
            startup_failure,
            budget_breach,
            has_terminal_call_cutoff,
            queued,
            after_script_queue_mode,
            publications,
            on_miss,
            closed: false,
        })
    }

    /// Load and decode a recording off the async scheduler.
    ///
    /// Reports the same file and format errors as [`Self::load`].
    #[instrument(level = "debug", skip_all)]
    pub async fn load_async(path: &Path, on_miss: OnMiss) -> Result<Self, TapeError> {
        let path = path.to_path_buf();
        let shown = path.display().to_string();
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        #[cfg(all(test, unix))]
        let probe = REPLAY_LOAD_PROBE.try_with(Clone::clone).ok();
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("orno-tape-io".into())
            .spawn(move || {
                let result = tracing::dispatcher::with_default(&dispatch, || {
                    let load = || Self::load(&path, on_miss);
                    #[cfg(all(test, unix))]
                    if let Some(probe) = probe {
                        return REPLAY_LOAD_PROBE.sync_scope(probe, load);
                    }
                    load()
                });
                drop(tx.send(result));
            })
            .map_err(|source| TapeError::Io {
                path: shown.clone(),
                source,
            })?;
        rx.await.unwrap_or_else(|_| {
            Err(TapeError::Io {
                path: shown,
                source: std::io::Error::other("recording loader stopped"),
            })
        })
    }

    /// The recorded entry digest, environment, and deterministic run inputs.
    #[must_use]
    pub fn header(&self) -> &TapeHeader {
        &self.header
    }

    /// Whether a `target` host running a plan with `workflow` may play this recording.
    ///
    /// Errors: `TapeError::Identity` when the workflows differ, only one side
    /// names one, or neither does and the hosts differ.
    pub fn check_playback(
        &self,
        target: TapeHost,
        workflow: Option<&str>,
    ) -> Result<(), TapeError> {
        let reason = match (self.header.workflow.as_deref(), workflow) {
            (Some(recorded), Some(plan)) if recorded != plan => {
                "the recording's workflow differs from the plan's"
            },
            (Some(_), None) => "workflow identity must match: only the recording names a workflow",
            (None, Some(_)) => "workflow identity must match: only the plan names a workflow",
            (None, None) if self.header.host != target => {
                "cross-host playback needs the same plan workflow on both sides"
            },
            _ => return Ok(()),
        };
        Err(TapeError::Identity {
            path: self.path.clone(),
            reason,
        })
    }

    /// The recorded run-level events of `phase`, in order. For
    /// [`TapePhase::Drain`] only the events after every call publication;
    /// earlier ones publish with the call publication they preceded.
    pub fn run_events(&self, phase: TapePhase) -> impl Iterator<Item = &Event> {
        let trailing = (phase == TapePhase::Drain).then_some(self.trailing.iter());
        self.run_events
            .iter()
            .filter(move |(p, _)| *p == phase)
            .map(|(_, event)| event)
            .chain(trailing.into_iter().flatten())
    }

    /// The recorded boundary of a graceful interruption, if present.
    #[must_use]
    pub fn interrupt_stage(&self) -> Option<InterruptStage> {
        self.interruption.map(|(stage, _)| stage)
    }

    /// Whether the interrupted recording captured `RunStarted`.
    #[must_use]
    pub fn interrupted_run_started(&self) -> Option<bool> {
        self.interruption.map(|(_, started)| started)
    }

    /// The recorded pre-script startup failure, if present in strict replay.
    #[must_use]
    pub fn startup_failure(&self) -> Option<&RunFailure> {
        self.startup_failure.as_ref()
    }

    /// The recorded run-level budget breach, if present in strict replay.
    #[must_use]
    pub fn budget_breach(&self) -> Option<BudgetKind> {
        self.budget_breach
    }

    pub(in crate::execution::script_run) fn is_wall_clock_breach(&self) -> bool {
        self.is_offline() && self.budget_breach == Some(BudgetKind::WallClock)
    }

    /// Entries no call has used yet.
    #[must_use]
    pub fn unused(&self) -> usize {
        self.calls.len()
    }

    pub(crate) fn is_offline(&self) -> bool {
        matches!(self.on_miss, OnMiss::Fail)
    }

    pub(in crate::execution::script_run) fn is_during_script_interruption(&self) -> bool {
        self.is_offline() && self.interrupt_stage() == Some(InterruptStage::DuringScript)
    }

    fn is_after_script_interruption(&self) -> bool {
        self.is_offline() && self.interrupt_stage() == Some(InterruptStage::AfterScript)
    }

    pub(in crate::execution::script_run) fn reached_after_script_queue(&self) -> bool {
        self.is_after_script_interruption() && self.calls.is_empty()
    }

    pub(in crate::execution::script_run) fn next_queued_call(&self) -> Option<&QueuedCall> {
        self.queued.front()
    }

    pub(in crate::execution::script_run) fn queued_at(&self, index: usize) -> Option<&QueuedCall> {
        self.queued.get(index)
    }

    pub(in crate::execution::script_run) fn pop_queued_call(&mut self) {
        drop(self.queued.pop_front());
    }

    pub(in crate::execution::script_run) fn has_after_script_queue(&self) -> bool {
        self.after_script_queue_mode != AfterScriptQueueMode::None
    }

    pub(in crate::execution::script_run) fn has_insufficient_after_script_timeline(&self) -> bool {
        self.after_script_queue_mode == AfterScriptQueueMode::InsufficientTimeline
    }

    pub(in crate::execution::script_run) fn is_legacy_single_reply_queue(&self) -> bool {
        self.after_script_queue_mode == AfterScriptQueueMode::LegacySingleReply
    }

    pub(in crate::execution::script_run) fn has_ordinary_call(&self, node_id: &str) -> bool {
        self.calls.contains_key(node_id) && self.identity_refusal_hash(node_id).is_none()
    }

    pub(in crate::execution::script_run) fn exact_ordinary_matches(
        &self,
        node_id: &str,
        hash: &str,
        custom: bool,
    ) -> bool {
        if !self.has_ordinary_call(node_id) {
            return false;
        }
        let recorded = self.calls[node_id].1.entry.request_hash.as_str();
        let recorded = if custom {
            Self::custom_raw_hash(recorded)
        } else {
            recorded
        };
        recorded == hash
    }

    pub(in crate::execution::script_run) fn line_order(&self, node_id: &str) -> Option<usize> {
        self.calls.get(node_id).map(|(order, _)| *order)
    }

    /// Whether live resume still has a prefix to match.
    pub(crate) fn resumes_calls(&self) -> bool {
        !self.is_offline() && !self.closed
    }

    /// Read the hash of a recorded identity refusal for offline replay.
    pub(crate) fn identity_refusal_hash(&self, node_id: &str) -> Option<&str> {
        if !self.is_offline() {
            return None;
        }
        node_id
            .strip_prefix(HostCall::IDENTITY_REFUSAL_PREFIX)?
            .parse::<u64>()
            .ok()?;
        let (_, line) = self.calls.get(node_id)?;
        line.entry
            .events
            .is_empty()
            .then_some(line.entry.request_hash.as_str())
    }

    pub(crate) fn take_publications(&mut self) -> VecDeque<Publication> {
        std::mem::take(&mut self.publications)
    }
}

#[cfg(test)]
mod verdict_tests;

#[cfg(test)]
mod tape_tests;
