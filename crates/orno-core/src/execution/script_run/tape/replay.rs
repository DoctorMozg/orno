//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

use std::collections::{HashMap, VecDeque};
use std::path::Path;

use tracing::instrument;

use crate::error::TapeError;
use crate::events::Event;
use crate::script::HostCall;
use crate::util::read_tape;
#[cfg(all(test, unix))]
use crate::util::tape::REPLAY_LOAD_PROBE;

use super::order::Publication;
use super::{
    CallEntry, CallLine, CallResult, InterruptStage, QueuedCall, TAPE_FORMAT_VERSION, TapeHeader,
    TapeLine, TapePhase,
};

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
#[derive(Debug, Clone)]
pub struct ReplayTape {
    header: TapeHeader,
    /// Keyed by node id, with each entry's line order for tie-breaking.
    calls: HashMap<String, (usize, CallLine)>,
    run_events: Vec<(TapePhase, Event)>,
    interruption: Option<(InterruptStage, bool)>,
    queued: VecDeque<QueuedCall>,
    reorders_after_script_queue: bool,
    publications: VecDeque<Publication>,
    on_miss: OnMiss,
    closed: bool,
}

impl ReplayTape {
    pub(crate) const REQUEST_DIFFERS: &'static str = "its request differs from the recorded one";

    /// Load a recording. A torn last line, left by a killed run, is dropped.
    ///
    /// Errors: `TapeError::Io` for an unreadable or malformed file,
    /// `Header` when the first line is not a current header,
    /// `DuplicateCall` when two entries share a node id.
    pub fn load(path: &Path, on_miss: OnMiss) -> Result<Self, TapeError> {
        let shown = path.display().to_string();
        let lines: Vec<TapeLine> = read_tape(path).map_err(|source| TapeError::Io {
            path: shown.clone(),
            source,
        })?;
        let mut lines = lines.into_iter();
        let header = read_header(lines.next(), &shown)?;
        let (mut calls, mut run_events, mut interruption) = (HashMap::new(), Vec::new(), None);
        let mut queued = VecDeque::new();
        let mut positions = (on_miss == OnMiss::Fail).then(Vec::new);
        for (order, line) in lines.enumerate() {
            match line {
                TapeLine::Call(mut line) => {
                    let node_id = line.entry.node_id.clone();
                    collect_call_order(&mut positions, &mut line);
                    if calls.insert(node_id.clone(), (order, line)).is_some() {
                        return Err(TapeError::DuplicateCall {
                            path: shown,
                            node_id,
                        });
                    }
                },
                TapeLine::RunEvent(line) => run_events.push((line.phase, line.event)),
                TapeLine::Interrupted {
                    stage,
                    run_started,
                    queued: pending,
                } => {
                    if interruption.replace((stage, run_started)).is_some() {
                        return Err(header_error(&shown, "a second interruption marker follows"));
                    }
                    if stage == InterruptStage::AfterScript && on_miss == OnMiss::Fail {
                        queued = pending.into();
                    }
                },
                TapeLine::Header(_) => return Err(header_error(&shown, "a second header follows")),
            }
        }
        let publications = Publication::schedule(positions.unwrap_or_default());
        let reorders_after_script_queue = publications.is_empty() && !queued.is_empty();
        tracing::debug!(
            calls = calls.len(),
            ordered_publications = publications.len(),
            "recording loaded"
        );
        Ok(Self {
            header,
            calls,
            run_events,
            interruption,
            queued,
            reorders_after_script_queue,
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
        tokio::task::spawn_blocking(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                let load = || Self::load(&path, on_miss);
                #[cfg(all(test, unix))]
                if let Some(probe) = probe {
                    return REPLAY_LOAD_PROBE.sync_scope(probe, load);
                }
                load()
            })
        })
        .await
        .map_err(|source| TapeError::Io {
            path: shown,
            source: std::io::Error::other(source),
        })?
    }

    /// The recorded entry digest, environment, and deterministic run inputs.
    #[must_use]
    pub fn header(&self) -> &TapeHeader {
        &self.header
    }

    /// The recorded run-level events of `phase`, in order.
    pub fn run_events(&self, phase: TapePhase) -> impl Iterator<Item = &Event> {
        self.run_events
            .iter()
            .filter(move |(p, _)| *p == phase)
            .map(|(_, event)| event)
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

    pub(in crate::execution::script_run) fn reorders_after_script_queue(&self) -> bool {
        self.reorders_after_script_queue
    }

    pub(in crate::execution::script_run) fn queued_call_for_node(
        &self,
        node_id: &str,
    ) -> Option<&QueuedCall> {
        let hash = QueuedCall::node_hash(node_id);
        self.queued.iter().find(|entry| entry.node_hash == hash)
    }

    pub(in crate::execution::script_run) fn matching_queued_call(
        &self,
        evidence: &QueuedCall,
    ) -> Option<usize> {
        self.queued
            .iter()
            .position(|entry| entry == evidence)
            .or_else(|| {
                self.queued
                    .iter()
                    .position(|entry| entry.request_hash == evidence.request_hash)
            })
    }

    pub(in crate::execution::script_run) fn consume_queued_call(&mut self, index: usize) {
        drop(self.queued.remove(index));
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
            .parse::<u32>()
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

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(
        &mut self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
    ) -> Decision {
        self.decide_matching(node_id, ordered_node, |recorded| recorded == hash)
    }

    /// Strict replay uses the historical raw key, while resume needs admitted input evidence.
    pub(crate) fn decide_custom(
        &mut self,
        node_id: &str,
        raw_hash: &str,
        admitted_key: Option<&str>,
        ordered_node: Option<&str>,
    ) -> Decision {
        let offline = self.is_offline();
        self.decide_matching(node_id, ordered_node, |recorded| {
            if offline {
                Self::custom_raw_hash(recorded) == raw_hash
            } else {
                admitted_key == Some(recorded)
            }
        })
    }

    fn custom_raw_hash(recorded: &str) -> &str {
        recorded.split_once(':').map_or(recorded, |(raw, _)| raw)
    }

    /// Match the request without consuming its eventual start position.
    pub(in crate::execution::script_run) fn matching_entry(
        &self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
        custom: bool,
    ) -> Result<&CallEntry, &'static str> {
        let key = self.matching_key(node_id, ordered_node, |recorded| {
            let recorded = if custom {
                Self::custom_raw_hash(recorded)
            } else {
                recorded
            };
            recorded == hash
        })?;
        Ok(&self.calls[&key].1.entry)
    }

    fn matching_key(
        &self,
        node_id: &str,
        ordered_node: Option<&str>,
        matches: impl Fn(&str) -> bool,
    ) -> Result<String, &'static str> {
        let recorded_id = ordered_node.unwrap_or(node_id);
        let own = self.calls.get(recorded_id).map(|(_, line)| &line.entry);
        let own_matches = own.is_some_and(|entry| matches(&entry.request_hash));
        let can_replay = |result: &CallResult| {
            result.has_reply()
                || self.is_during_script_interruption()
                || (self.reorders_after_script_queue && matches!(result, CallResult::Unsettled))
        };
        let lacks_reply = ordered_node.is_none()
            && own_matches
            && own.is_some_and(|entry| {
                !(can_replay(&entry.result)
                    || (self.is_after_script_interruption()
                        && matches!(entry.result, CallResult::Unsettled)))
            });
        let reason = if lacks_reply {
            "the recorded call has no reply"
        } else if own.is_some() {
            Self::REQUEST_DIFFERS
        } else {
            "the recording has no such call"
        };
        let key = if own_matches && !lacks_reply {
            Some(recorded_id.to_string())
        } else if ordered_node.is_some() || lacks_reply {
            None
        } else {
            self.calls
                .iter()
                .filter(|(_, (_, line))| {
                    matches(&line.entry.request_hash) && can_replay(&line.entry.result)
                })
                .min_by_key(|(_, (order, _))| *order)
                .map(|(id, _)| id.clone())
        };
        key.ok_or(reason)
    }

    fn decide_matching(
        &mut self,
        node_id: &str,
        ordered_node: Option<&str>,
        matches: impl Fn(&str) -> bool,
    ) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let reason = match self.matching_key(node_id, ordered_node, matches) {
            Err(reason) => reason,
            Ok(key) => {
                let (_, mut line) = self.calls.remove(&key).expect("matched recording entry");
                let entry = &mut line.entry;
                if entry.node_id != node_id {
                    tracing::debug!(
                        node.id = %node_id,
                        recorded.id = %entry.node_id,
                        "replaying a call recorded under another id"
                    );
                    entry.renumber(node_id);
                }
                // Resume publishes the freshly protected result under current conditions.
                line.terminal_succeeded &= self.is_offline();
                return Decision::Replay(Box::new(line));
            },
        };
        self.calls.remove(ordered_node.unwrap_or(node_id));
        match self.on_miss {
            OnMiss::Fail => Decision::Miss(reason.to_string()),
            OnMiss::GoLive => {
                tracing::info!(node.id = %node_id, %reason, "recording ends here; running live");
                self.closed = true;
                Decision::Live
            },
        }
    }
}

fn collect_call_order(capture: &mut Option<Vec<(u64, Publication)>>, line: &mut CallLine) {
    let order = line.order.take();
    let Some(positions) = capture.as_mut() else {
        return;
    };
    if !order.is_some_and(|order| {
        Publication::collect(
            positions,
            &line.entry.node_id,
            line.entry.events.len(),
            order,
        )
    }) {
        *capture = None;
    }
}

fn read_header(line: Option<TapeLine>, path: &str) -> Result<TapeHeader, TapeError> {
    let Some(TapeLine::Header(header)) = line else {
        return Err(header_error(path, "the first line is not a header"));
    };
    if header.format_version != TAPE_FORMAT_VERSION {
        return Err(header_error(
            path,
            format!("it is version {}", header.format_version),
        ));
    }
    Ok(header)
}

fn header_error(path: &str, reason: impl Into<String>) -> TapeError {
    TapeError::Header {
        path: path.to_string(),
        expected: TAPE_FORMAT_VERSION,
        reason: reason.into(),
    }
}
