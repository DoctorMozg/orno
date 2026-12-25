//! In-memory capture queue and call buffers for [`super::TapeRecorder`].

use std::collections::{HashMap, HashSet, VecDeque};

use crate::events::{CallMetadata, Event, NodeFailure};

use super::super::{CallLine, CallResult, CallUsage, RunEventLine, TapePhase};

pub(super) enum PendingOutput {
    Call(String),
    DrainEvent(Box<RunEventLine>),
}

pub(super) struct State {
    pub(super) phase: TapePhase,
    pub(super) run_started: bool,
    pub(super) pending: HashMap<String, CapturedCall>,
    pub(super) pending_output: VecDeque<PendingOutput>,
    pub(super) completed: HashMap<String, CallLine>,
    pub(super) recorded_nodes: HashSet<String>,
    pub(super) next_position: u64,
    pub(super) halted: bool,
    pub(super) finalized: bool,
}

#[derive(Default)]
pub(super) struct CapturedCall {
    pub(super) events: Vec<Event>,
    pub(super) positions: Vec<u64>,
    pub(super) finished: bool,
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            phase: TapePhase::Before,
            run_started: false,
            pending: HashMap::new(),
            pending_output: VecDeque::new(),
            completed: HashMap::new(),
            recorded_nodes: HashSet::new(),
            next_position: 0,
            halted: false,
            finalized: false,
        }
    }

    pub(super) fn capture_call(&mut self, node_id: &str, event: Option<&Event>, finished: bool) {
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
