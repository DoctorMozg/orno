//! NDJSON header validation and tape entry decoding for [`super::ReplayTape`].

use std::collections::{HashMap, VecDeque};

use serde_json::Value;

use crate::error::TapeError;
use crate::events::{BudgetKind, Event, RunFailure};
use crate::pipeline::is_valid_workflow;

use super::super::order::Publication;
use super::super::timeline::{self, OrderScan, Split};
use super::super::{
    CallLine, CallResult, InterruptStage, QueuedCall, RunEventLine, TAPE_FORMAT_VERSION,
    TapeHeader, TapeHost, TapeLine, TapePhase,
};
use super::timeline_scan::TimelineScan;
use super::{AfterScriptQueueMode, OnMiss};

pub(super) struct LoadedEntries {
    pub(super) calls: HashMap<String, (usize, CallLine)>,
    pub(super) run_events: Vec<(TapePhase, Event)>,
    pub(super) trailing: Vec<Event>,
    pub(super) interruption: Option<(InterruptStage, bool)>,
    pub(super) startup_failure: Option<RunFailure>,
    pub(super) budget_breach: Option<BudgetKind>,
    pub(super) has_terminal_call_cutoff: bool,
    pub(super) queued: VecDeque<QueuedCall>,
    pub(super) publications: VecDeque<Publication>,
    pub(super) after_script_queue_mode: AfterScriptQueueMode,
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
    run_events: Vec<RunEventLine>,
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

    fn observe_run_event(&mut self, line: RunEventLine) -> Result<(), TapeError> {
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

pub(super) fn load_entries(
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
pub(super) fn read_header(
    first: Option<(Vec<u8>, bool)>,
    path: &str,
) -> Result<TapeHeader, TapeError> {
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

pub(super) fn header_error(path: &str, reason: impl Into<String>) -> TapeError {
    TapeError::Header {
        path: path.to_string(),
        expected: TAPE_FORMAT_VERSION,
        reason: reason.into(),
    }
}
