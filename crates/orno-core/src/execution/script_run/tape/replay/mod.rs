//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

mod loader;
mod matching;
mod mode;
mod recording;
mod timeline_scan;

use std::collections::VecDeque;
use std::path::Path;

use tracing::instrument;

use crate::error::TapeError;
use crate::events::{BudgetKind, Event, RunFailure};
#[cfg(all(test, unix))]
use crate::util::tape::REPLAY_LOAD_PROBE;
use crate::util::tape::{TapeReadError, TapeReader};

use super::order::Publication;
use super::{
    CallEntry, CallLine, InterruptStage, QueuedCall, TapeHeader, TapeHost, TapeLine, TapePhase,
};
use loader::{LoadedEntries, header_error, load_entries, read_header};
use matching::{CallProbe, MatchContext, ReplayMatcher};
use mode::{AfterScriptQueueMode, ReplayMode};
use recording::{Recording, RecordingParts};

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

/// A loaded recording that answers host calls by node id and request hash.
///
/// Matches exact node ids first and falls back to equal-hash calls when
/// ordering allows; on `OnMiss::GoLive`, a never-recorded id or miss closes
/// replay so later calls run live against the changed state.
#[derive(Debug, Clone)]
pub struct ReplayTape {
    recording: Recording,
    matcher: ReplayMatcher,
    mode: ReplayMode,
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
    /// Strict replay (`OnMiss::Fail`) checks that calls and shutdown events
    /// cover one publication order; resume drops recorded run events.
    ///
    /// Errors: `TapeError::Io`, `Header`, `CorruptBody`, `DuplicateCall`, or `Timeline`.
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
            recording: Recording::new(RecordingParts {
                path: shown,
                header,
                run_events,
                trailing,
                interruption,
                startup_failure,
                budget_breach,
                has_terminal_call_cutoff,
            }),
            matcher: ReplayMatcher::new(calls, queued, publications),
            mode: ReplayMode::from_loaded(on_miss, after_script_queue_mode),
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

    fn match_context(&self) -> MatchContext<'_> {
        MatchContext {
            recording: &self.recording,
            mode: self.mode,
        }
    }

    /// The recorded entry digest, environment, and deterministic run inputs.
    #[must_use]
    pub fn header(&self) -> &TapeHeader {
        self.recording.header()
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
        self.recording.check_playback(target, workflow)
    }

    /// The recorded run-level events of `phase`, in order. For
    /// [`TapePhase::Drain`] only the events after every call publication;
    /// earlier ones publish with the call publication they preceded.
    pub fn run_events(&self, phase: TapePhase) -> impl Iterator<Item = &Event> {
        self.recording.run_events(phase)
    }

    /// The recorded boundary of a graceful interruption, if present.
    #[must_use]
    pub fn interrupt_stage(&self) -> Option<InterruptStage> {
        self.recording.interrupt_stage()
    }

    /// Whether the interrupted recording captured `RunStarted`.
    #[must_use]
    pub fn interrupted_run_started(&self) -> Option<bool> {
        self.recording.interrupted_run_started()
    }

    /// The recorded pre-script startup failure, if present in strict replay.
    #[must_use]
    pub fn startup_failure(&self) -> Option<&RunFailure> {
        self.recording.startup_failure()
    }

    /// The recorded run-level budget breach, if present in strict replay.
    #[must_use]
    pub fn budget_breach(&self) -> Option<BudgetKind> {
        self.recording.budget_breach()
    }

    pub(in crate::execution::script_run) fn is_wall_clock_breach(&self) -> bool {
        self.is_offline() && self.budget_breach() == Some(BudgetKind::WallClock)
    }

    /// Entries no call has used yet.
    #[must_use]
    pub fn unused(&self) -> usize {
        self.matcher.unused()
    }

    pub(crate) fn is_offline(&self) -> bool {
        self.mode.is_offline()
    }

    pub(in crate::execution::script_run) fn is_during_script_interruption(&self) -> bool {
        self.is_offline() && self.interrupt_stage() == Some(InterruptStage::DuringScript)
    }

    pub(in crate::execution::script_run) fn reached_after_script_queue(&self) -> bool {
        self.is_offline()
            && self.interrupt_stage() == Some(InterruptStage::AfterScript)
            && self.matcher.is_empty()
    }

    pub(in crate::execution::script_run) fn next_queued_call(&self) -> Option<&QueuedCall> {
        self.matcher.next_queued_call()
    }

    pub(in crate::execution::script_run) fn queued_at(&self, index: usize) -> Option<&QueuedCall> {
        self.matcher.queued_at(index)
    }

    pub(in crate::execution::script_run) fn pop_queued_call(&mut self) {
        self.matcher.pop_queued_call();
    }

    pub(in crate::execution::script_run) fn has_after_script_queue(&self) -> bool {
        self.mode.has_after_script_queue()
    }

    pub(in crate::execution::script_run) fn has_insufficient_after_script_timeline(&self) -> bool {
        self.mode.has_insufficient_after_script_timeline()
    }

    pub(in crate::execution::script_run) fn is_legacy_single_reply_queue(&self) -> bool {
        self.mode.is_legacy_single_reply_queue()
    }

    pub(in crate::execution::script_run) fn has_ordinary_call(&self, node_id: &str) -> bool {
        self.matcher.has_ordinary_call(node_id, self.is_offline())
    }

    pub(in crate::execution::script_run) fn exact_ordinary_matches(
        &self,
        node_id: &str,
        hash: &str,
        custom: bool,
    ) -> bool {
        self.matcher
            .exact_ordinary_matches(node_id, hash, custom, self.is_offline())
    }

    pub(in crate::execution::script_run) fn line_order(&self, node_id: &str) -> Option<usize> {
        self.matcher.line_order(node_id)
    }

    /// Whether live resume still has a prefix to match.
    pub(crate) fn resumes_calls(&self) -> bool {
        !self.is_offline() && !self.matcher.is_closed()
    }

    /// Read the hash of a recorded identity refusal for offline replay.
    pub(crate) fn identity_refusal_hash(&self, node_id: &str) -> Option<&str> {
        self.matcher
            .identity_refusal_hash(node_id, self.is_offline())
    }

    pub(crate) fn take_publications(&mut self) -> VecDeque<Publication> {
        self.matcher.take_publications()
    }

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(
        &mut self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
    ) -> Decision {
        let ctx = MatchContext {
            recording: &self.recording,
            mode: self.mode,
        };
        self.matcher.decide_matching(
            ctx,
            CallProbe {
                node_id,
                ordered_node,
                hash: Some(hash),
                custom_raw: false,
            },
        )
    }

    /// Strict replay uses the historical raw key, while resume needs admitted input evidence.
    pub(crate) fn decide_custom(
        &mut self,
        node_id: &str,
        raw_hash: &str,
        admitted_key: Option<&str>,
        ordered_node: Option<&str>,
    ) -> Decision {
        let ctx = MatchContext {
            recording: &self.recording,
            mode: self.mode,
        };
        let (hash, custom_raw) = if self.mode.is_offline() {
            (Some(raw_hash), true)
        } else {
            (admitted_key, false)
        };
        self.matcher.decide_matching(
            ctx,
            CallProbe {
                node_id,
                ordered_node,
                hash,
                custom_raw,
            },
        )
    }

    /// Match the request without consuming its eventual start position.
    pub(in crate::execution::script_run) fn matching_entry(
        &self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
        custom: bool,
    ) -> Result<&CallEntry, &'static str> {
        self.matcher.matching_entry(
            self.match_context(),
            CallProbe {
                node_id,
                ordered_node,
                hash: Some(hash),
                custom_raw: custom,
            },
        )
    }
}

#[cfg(test)]
mod verdict_tests;

#[cfg(test)]
mod replay_tests;
