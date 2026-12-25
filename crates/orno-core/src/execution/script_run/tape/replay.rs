//! The reading side of a recording: loads it and decides, call by call,
//! whether a call is answered from it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::OnceLock;

use serde_json::Value;
use tracing::instrument;

use crate::error::TapeError;
use crate::events::{BudgetKind, Event, RunFailure};
use crate::pipeline::is_valid_workflow;
use crate::script::HostCall;
#[cfg(all(test, unix))]
use crate::util::tape::REPLAY_LOAD_PROBE;
use crate::util::tape::{TapeReadError, TapeReader};

use super::order::Publication;
use super::timeline::{self, OrderScan, Split};
use super::{
    CallEntry, CallLine, CallResult, InterruptStage, QueuedCall, TAPE_FORMAT_VERSION, TapeHeader,
    TapeHost, TapeLine, TapePhase,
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

    fn can_replay(&self, result: &CallResult) -> bool {
        result.has_reply()
            || self.is_during_script_interruption()
            || (self.is_offline()
                && matches!(
                    result,
                    CallResult::BudgetExceeded { .. } | CallResult::ProtocolFailure { .. }
                ))
            || (self.is_offline()
                && self.has_terminal_call_cutoff
                && matches!(result, CallResult::Unsettled))
            || (self.is_wall_clock_breach() && matches!(result, CallResult::Unsettled))
            || (self.is_legacy_single_reply_queue() && matches!(result, CallResult::Unsettled))
    }

    fn fallback_id(&self, hash: &str) -> Option<String> {
        let queues = self.fallback.get_or_init(|| {
            let mut entries: Vec<_> = self
                .calls
                .values()
                .filter(|(_, line)| self.can_replay(&line.entry.result))
                .collect();
            entries.sort_unstable_by_key(|(order, _)| *order);
            let mut queues = HashMap::<_, VecDeque<_>>::new();
            for (_, line) in entries {
                queues
                    .entry(line.entry.request_hash.clone())
                    .or_default()
                    .push_back(line.entry.node_id.clone());
            }
            queues
        });
        queues.get(hash)?.front().cloned()
    }

    fn remove_call(&mut self, id: &str) -> Option<CallLine> {
        let (_, line) = self.calls.remove(id)?;
        if let Some(queued) = self
            .fallback
            .get_mut()
            .and_then(|queues| queues.get_mut(&line.entry.request_hash))
        {
            while queued
                .front()
                .is_some_and(|id| !self.calls.contains_key(id))
            {
                drop(queued.pop_front());
            }
        }
        Some(line)
    }

    /// Decide how to answer the call `node_id` with request `hash`.
    pub(crate) fn decide(
        &mut self,
        node_id: &str,
        hash: &str,
        ordered_node: Option<&str>,
    ) -> Decision {
        self.decide_matching(node_id, ordered_node, Some(hash), false)
    }

    /// Strict replay uses the historical raw key, while resume needs admitted input evidence.
    pub(crate) fn decide_custom(
        &mut self,
        node_id: &str,
        raw_hash: &str,
        admitted_key: Option<&str>,
        ordered_node: Option<&str>,
    ) -> Decision {
        if self.is_offline() {
            self.decide_matching(node_id, ordered_node, Some(raw_hash), true)
        } else {
            self.decide_matching(node_id, ordered_node, admitted_key, false)
        }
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
        let key = self.matching_key(node_id, ordered_node, Some(hash), custom)?;
        Ok(&self.calls[&key].1.entry)
    }

    fn matching_key(
        &self,
        node_id: &str,
        ordered_node: Option<&str>,
        hash: Option<&str>,
        custom_raw: bool,
    ) -> Result<String, &'static str> {
        let recorded_id = ordered_node.unwrap_or(node_id);
        if self.has_after_script_queue() && recorded_id != node_id {
            return Err(Self::MISSING_CALL);
        }
        let own = self.calls.get(recorded_id).map(|(_, line)| &line.entry);
        let matches = |recorded: &str| {
            let recorded = if custom_raw {
                Self::custom_raw_hash(recorded)
            } else {
                recorded
            };
            hash == Some(recorded)
        };
        let own_matches = own.is_some_and(|entry| matches(&entry.request_hash));
        let lacks_reply = ordered_node.is_none()
            && own_matches
            && own.is_some_and(|entry| {
                !(self.can_replay(&entry.result)
                    || (self.is_after_script_interruption()
                        && matches!(entry.result, CallResult::Unsettled)))
            });
        let reason = if lacks_reply {
            "the recorded call has no reply"
        } else if own.is_some() {
            Self::REQUEST_DIFFERS
        } else {
            Self::MISSING_CALL
        };
        let key = if own_matches && !lacks_reply {
            Some(recorded_id.to_string())
        } else if ordered_node.is_some()
            || lacks_reply
            || self.has_after_script_queue()
            // Resume runs a never-recorded call live rather than borrow a later equal request.
            || (own.is_none() && !self.is_offline() && !self.displaced.contains(recorded_id))
        {
            None
        } else {
            match hash {
                Some(_) if custom_raw => self
                    .calls
                    .iter()
                    .filter(|(_, (_, line))| {
                        matches(&line.entry.request_hash) && self.can_replay(&line.entry.result)
                    })
                    .min_by_key(|(_, (order, _))| *order)
                    .map(|(id, _)| id.clone()),
                Some(hash) => self.fallback_id(hash),
                None => None,
            }
        };
        key.ok_or(reason)
    }

    fn decide_matching(
        &mut self,
        node_id: &str,
        ordered_node: Option<&str>,
        hash: Option<&str>,
        custom_raw: bool,
    ) -> Decision {
        if self.closed {
            return Decision::Live;
        }
        let reason = match self.matching_key(node_id, ordered_node, hash, custom_raw) {
            Err(reason) => reason,
            Ok(key) => {
                let mut line = self.remove_call(&key).expect("matched recording entry");
                let entry = &mut line.entry;
                if entry.node_id != node_id {
                    tracing::debug!(
                        node.id = %node_id,
                        recorded.id = %entry.node_id,
                        "replaying a call recorded under another id"
                    );
                    if !self.is_offline() {
                        self.displaced.insert(entry.node_id.clone());
                    }
                    entry.renumber(node_id);
                }
                // Resume publishes the freshly protected result under current conditions.
                line.terminal_succeeded &= self.is_offline();
                return Decision::Replay(Box::new(line));
            },
        };
        if !self.has_after_script_queue() {
            self.remove_call(ordered_node.unwrap_or(node_id));
        }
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

struct LoadedEntries {
    calls: HashMap<String, (usize, CallLine)>,
    run_events: Vec<(TapePhase, Event)>,
    trailing: Vec<Event>,
    interruption: Option<(InterruptStage, bool)>,
    startup_failure: Option<RunFailure>,
    budget_breach: Option<BudgetKind>,
    has_terminal_call_cutoff: bool,
    queued: VecDeque<QueuedCall>,
    publications: VecDeque<Publication>,
    after_script_queue_mode: AfterScriptQueueMode,
}

const STARTUP_FAILURE_FORBIDDEN: &str =
    "a startup failure recording cannot contain calls, interruptions, or budget breaches";
const STARTUP_FAILURE_BEFORE_ONLY: &str =
    "a startup failure recording may only contain before-phase run events";
const BUDGET_BREACH_COMBINED: &str =
    "recording cannot combine budget breach with interruption or startup failure";

struct EntryLoader<'a> {
    shown: &'a str,
    strict: bool,
    calls: HashMap<String, (usize, CallLine)>,
    run_events: Vec<super::RunEventLine>,
    interruption: Option<(InterruptStage, bool)>,
    startup_failure: Option<RunFailure>,
    budget_breach: Option<BudgetKind>,
    saw_non_before_run_event: bool,
    has_terminal_call_cutoff: bool,
    queued: VecDeque<QueuedCall>,
    positions: Option<Vec<(u64, Publication)>>,
    scan: OrderScan,
    timeline: TimelineScan,
}

impl<'a> EntryLoader<'a> {
    fn new(shown: &'a str, strict: bool) -> Self {
        Self {
            shown,
            strict,
            calls: HashMap::new(),
            run_events: Vec::new(),
            interruption: None,
            startup_failure: None,
            budget_breach: None,
            saw_non_before_run_event: false,
            has_terminal_call_cutoff: false,
            queued: VecDeque::new(),
            positions: strict.then(Vec::new),
            scan: OrderScan::default(),
            timeline: TimelineScan::default(),
        }
    }

    fn observe_call(&mut self, order: usize, mut line: CallLine) -> Result<(), TapeError> {
        if self.startup_failure.is_some() {
            return Err(header_error(self.shown, STARTUP_FAILURE_FORBIDDEN));
        }
        if matches!(
            line.entry.result,
            CallResult::BudgetExceeded { .. } | CallResult::ProtocolFailure { .. }
        ) {
            self.has_terminal_call_cutoff = true;
        }
        let node_id = line.entry.node_id.clone();
        self.timeline.observe_call(&line);
        if self.strict {
            self.scan.observe(line.order.as_deref());
        }
        collect_call_order(&mut self.positions, &mut line);
        if self.calls.insert(node_id.clone(), (order, line)).is_some() {
            return Err(TapeError::DuplicateCall {
                path: self.shown.to_owned(),
                node_id,
            });
        }
        Ok(())
    }

    fn observe_run_event(&mut self, line: super::RunEventLine) -> Result<(), TapeError> {
        if line.phase != TapePhase::Before || line.position.is_some() {
            if self.startup_failure.is_some() {
                return Err(header_error(self.shown, STARTUP_FAILURE_BEFORE_ONLY));
            }
            self.saw_non_before_run_event = true;
        }
        if self.strict {
            self.run_events.push(line);
        }
        Ok(())
    }

    fn observe_interrupted(
        &mut self,
        stage: InterruptStage,
        run_started: bool,
        pending: Vec<QueuedCall>,
    ) -> Result<(), TapeError> {
        if self.startup_failure.is_some() {
            return Err(header_error(self.shown, STARTUP_FAILURE_FORBIDDEN));
        }
        if self.budget_breach.is_some() {
            return Err(header_error(self.shown, BUDGET_BREACH_COMBINED));
        }
        if self.interruption.replace((stage, run_started)).is_some() {
            return Err(header_error(
                self.shown,
                "a second interruption marker follows",
            ));
        }
        self.timeline.saw_interrupted = true;
        if stage == InterruptStage::AfterScript && self.strict {
            self.queued = pending.into();
        }
        Ok(())
    }

    fn observe_startup_failed(&mut self, failure: RunFailure) -> Result<(), TapeError> {
        if self.startup_failure.is_some() {
            return Err(header_error(
                self.shown,
                "a second startup failure marker follows",
            ));
        }
        if !matches!(failure, RunFailure::McpServerFailed { .. }) {
            return Err(header_error(
                self.shown,
                "startup failure marker must record an mcp_server_failed error",
            ));
        }
        if !self.calls.is_empty() || self.interruption.is_some() || self.budget_breach.is_some() {
            return Err(header_error(self.shown, STARTUP_FAILURE_FORBIDDEN));
        }
        if self.saw_non_before_run_event {
            return Err(header_error(self.shown, STARTUP_FAILURE_BEFORE_ONLY));
        }
        self.startup_failure = Some(failure);
        Ok(())
    }

    fn observe_budget_breached(&mut self, kind: BudgetKind) -> Result<(), TapeError> {
        if self.budget_breach.is_some() {
            return Err(header_error(
                self.shown,
                "a second budget breach marker follows",
            ));
        }
        if kind != BudgetKind::WallClock {
            return Err(header_error(
                self.shown,
                "recording budget breach marker must be wall_clock",
            ));
        }
        if self.interruption.is_some() || self.startup_failure.is_some() {
            return Err(header_error(self.shown, BUDGET_BREACH_COMBINED));
        }
        self.budget_breach = Some(kind);
        Ok(())
    }
}

fn load_entries(
    lines: impl Iterator<Item = TapeLine>,
    shown: &str,
    on_miss: OnMiss,
    torn_tail: bool,
) -> Result<LoadedEntries, TapeError> {
    let strict = on_miss == OnMiss::Fail;
    let mut loader = EntryLoader::new(shown, strict);
    for (order, line) in lines.enumerate() {
        match line {
            TapeLine::Call(line) => loader.observe_call(order, line)?,
            TapeLine::RunEvent(line) => loader.observe_run_event(line)?,
            TapeLine::Interrupted {
                stage,
                run_started,
                queued,
            } => loader.observe_interrupted(stage, run_started, queued)?,
            TapeLine::StartupFailed { failure } => loader.observe_startup_failed(failure)?,
            TapeLine::BudgetBreached { kind } => loader.observe_budget_breached(kind)?,
            TapeLine::Header(_) => return Err(header_error(shown, "a second header follows")),
        }
    }
    let (mut split, run_events) = if strict {
        timeline::split(
            loader.positions,
            &loader.scan,
            loader.run_events,
            torn_tail,
            shown,
        )?
    } else {
        (Split::default(), Vec::new())
    };
    let queued_run_started = loader.interruption.and_then(|(stage, started)| {
        (stage == InterruptStage::AfterScript && !loader.queued.is_empty()).then_some(started)
    });
    let mode = loader
        .timeline
        .classify_schedule(queued_run_started, &loader.calls, &mut split);
    Ok(LoadedEntries {
        calls: loader.calls,
        run_events,
        trailing: split.trailing,
        interruption: loader.interruption,
        startup_failure: strict.then_some(loader.startup_failure).flatten(),
        budget_breach: strict.then_some(loader.budget_breach).flatten(),
        has_terminal_call_cutoff: loader.has_terminal_call_cutoff,
        queued: loader.queued,
        publications: split.publications,
        after_script_queue_mode: mode,
    })
}

#[derive(Default)]
struct TimelineScan {
    saw_interrupted: bool,
    call_after_interrupted: bool,
    saw_any_order: bool,
    saw_missing_order: bool,
    order_malformed: bool,
    finish_order_conflict: bool,
    last_finish_pos: Option<u64>,
    reply_calls: usize,
    unsettled_calls: usize,
    other_no_reply_calls: usize,
    reply_after_unsettled: bool,
}

impl TimelineScan {
    fn observe_call(&mut self, line: &CallLine) {
        if self.saw_interrupted {
            self.call_after_interrupted = true;
        }
        match &line.entry.result {
            result if result.has_reply() => {
                if self.unsettled_calls > 0 {
                    self.reply_after_unsettled = true;
                }
                self.reply_calls += 1;
            },
            CallResult::Unsettled => {
                self.unsettled_calls += 1;
            },
            _ => {
                self.other_no_reply_calls += 1;
            },
        }
        match line.order.as_deref() {
            Some(order) => {
                self.saw_any_order = true;
                let valid = order.len() == line.entry.events.len() + 2
                    && order.windows(2).all(|pair| pair[0] < pair[1]);
                if valid {
                    let finish = *order.last().expect("length >= 2");
                    if self.last_finish_pos.is_some_and(|prev| finish <= prev) {
                        self.finish_order_conflict = true;
                    }
                    self.last_finish_pos = Some(finish);
                } else {
                    self.order_malformed = true;
                }
            },
            None => {
                self.saw_missing_order = true;
            },
        }
    }

    fn classify_schedule(
        &self,
        queued_run_started: Option<bool>,
        calls: &HashMap<String, (usize, CallLine)>,
        split: &mut Split,
    ) -> AfterScriptQueueMode {
        let held: usize = split
            .publications
            .iter()
            .map(Publication::run_event_count)
            .sum();
        let mode = self.classify(queued_run_started, calls, &mut split.publications);
        if mode == AfterScriptQueueMode::InsufficientTimeline {
            split.withheld += held + std::mem::take(&mut split.trailing).len();
        }
        if split.withheld > 0 {
            tracing::warn!(
                withheld = split.withheld,
                "recording cannot place its shutdown events; withholding them"
            );
        }
        mode
    }

    fn classify(
        &self,
        queued_run_started: Option<bool>,
        calls: &HashMap<String, (usize, CallLine)>,
        publications: &mut VecDeque<Publication>,
    ) -> AfterScriptQueueMode {
        let Some(run_started) = queued_run_started else {
            return AfterScriptQueueMode::None;
        };
        if !run_started
            || self.call_after_interrupted
            || self.unsettled_calls == 0
            || self.other_no_reply_calls > 0
            || self.reply_after_unsettled
        {
            publications.clear();
            return AfterScriptQueueMode::InsufficientTimeline;
        }
        if self.saw_any_order {
            let mut saw_unsettled_finish = false;
            let start_after_unsettled_finish = publications.iter().any(|publication| {
                if let Some(id) = publication.finish_node_id()
                    && calls
                        .get(id)
                        .is_some_and(|(_, line)| matches!(line.entry.result, CallResult::Unsettled))
                {
                    saw_unsettled_finish = true;
                    false
                } else {
                    saw_unsettled_finish && publication.is_start()
                }
            });
            if !self.saw_missing_order
                && !self.order_malformed
                && !self.finish_order_conflict
                && !start_after_unsettled_finish
                && !publications.is_empty()
            {
                return AfterScriptQueueMode::Ordered;
            }
            publications.clear();
            return AfterScriptQueueMode::InsufficientTimeline;
        }
        if self.reply_calls <= 1 {
            AfterScriptQueueMode::LegacySingleReply
        } else {
            AfterScriptQueueMode::InsufficientTimeline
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

/// Check the first raw line before anything else is decoded, so a recording
/// of another format is refused for its version, not for a later line.
fn read_header(first: Option<(Vec<u8>, bool)>, path: &str) -> Result<TapeHeader, TapeError> {
    let not_a_header = || header_error(path, "the first line is not a header");
    let Some((line, _)) = first else {
        return Err(not_a_header());
    };
    let Ok(Value::Object(fields)) = serde_json::from_slice::<Value>(&line) else {
        return Err(not_a_header());
    };
    if fields.get("type").and_then(Value::as_str) != Some("header") {
        return Err(not_a_header());
    }
    let version = fields.get("format_version");
    if version.and_then(Value::as_u64) != Some(u64::from(TAPE_FORMAT_VERSION)) {
        let shown = match version {
            Some(Value::Number(number)) => number.to_string(),
            _ => "unknown".to_owned(),
        };
        return Err(header_error(
            path,
            format!("it is version {shown}; record the run again with this build"),
        ));
    }
    // Serde's message could echo header values, so it is not shown.
    let header: TapeHeader = serde_json::from_value(Value::Object(fields))
        .map_err(|_| header_error(path, "its header is malformed"))?;
    match (header.host, header.script.is_some()) {
        (TapeHost::Cli, false) => {
            return Err(header_error(path, "a cli recording must name its script"));
        },
        (host, true) if host != TapeHost::Cli => {
            return Err(header_error(
                path,
                format!("a {host} recording must not name a script"),
            ));
        },
        _ => {},
    }
    if header
        .workflow
        .as_deref()
        .is_some_and(|name| !is_valid_workflow(name))
    {
        return Err(header_error(path, "its workflow name is not valid"));
    }
    if header
        .refused
        .as_ref()
        .is_some_and(|refusal| refusal.message.is_empty())
    {
        return Err(header_error(
            path,
            "a refused recording header must carry a non-empty refusal message",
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

#[cfg(test)]
mod verdict_tests;

#[cfg(test)]
mod tape_tests;
