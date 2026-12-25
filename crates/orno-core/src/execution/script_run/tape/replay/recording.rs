//! Immutable recording metadata and run-level events loaded once from disk.

use crate::error::TapeError;
use crate::events::{BudgetKind, Event, RunFailure};

use super::super::{InterruptStage, TapeHeader, TapeHost, TapePhase};

/// Immutable parts of a loaded recording, shared across matching steps.
#[derive(Debug, Clone)]
pub(super) struct Recording {
    /// The file as given to [`super::ReplayTape::load`], for error messages.
    path: String,
    header: TapeHeader,
    /// Unpositioned events before and after the run, in file order.
    run_events: Vec<(TapePhase, Event)>,
    /// Shutdown events recorded after every call publication, in position order.
    trailing: Vec<Event>,
    pub(super) interruption: Option<(InterruptStage, bool)>,
    startup_failure: Option<RunFailure>,
    budget_breach: Option<BudgetKind>,
    has_terminal_call_cutoff: bool,
}

pub(super) struct RecordingParts {
    pub(super) path: String,
    pub(super) header: TapeHeader,
    pub(super) run_events: Vec<(TapePhase, Event)>,
    pub(super) trailing: Vec<Event>,
    pub(super) interruption: Option<(InterruptStage, bool)>,
    pub(super) startup_failure: Option<RunFailure>,
    pub(super) budget_breach: Option<BudgetKind>,
    pub(super) has_terminal_call_cutoff: bool,
}

impl Recording {
    pub(super) fn new(parts: RecordingParts) -> Self {
        Self {
            path: parts.path,
            header: parts.header,
            run_events: parts.run_events,
            trailing: parts.trailing,
            interruption: parts.interruption,
            startup_failure: parts.startup_failure,
            budget_breach: parts.budget_breach,
            has_terminal_call_cutoff: parts.has_terminal_call_cutoff,
        }
    }

    pub(super) fn header(&self) -> &TapeHeader {
        &self.header
    }

    pub(super) fn check_playback(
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

    pub(super) fn run_events(&self, phase: TapePhase) -> impl Iterator<Item = &Event> {
        let trailing = (phase == TapePhase::Drain).then_some(self.trailing.iter());
        self.run_events
            .iter()
            .filter(move |(p, _)| *p == phase)
            .map(|(_, event)| event)
            .chain(trailing.into_iter().flatten())
    }

    pub(super) fn interrupt_stage(&self) -> Option<InterruptStage> {
        self.interruption.map(|(stage, _)| stage)
    }

    pub(super) fn interrupted_run_started(&self) -> Option<bool> {
        self.interruption.map(|(_, started)| started)
    }

    pub(super) fn startup_failure(&self) -> Option<&RunFailure> {
        self.startup_failure.as_ref()
    }

    pub(super) fn budget_breach(&self) -> Option<BudgetKind> {
        self.budget_breach
    }

    pub(super) fn has_terminal_call_cutoff(&self) -> bool {
        self.has_terminal_call_cutoff
    }
}
