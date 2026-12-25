//! A view into the driver where two events can become ready together.

use serde_json::Value;

use super::End;
use crate::script::{HostCall, ScriptEvent};

/// Which clock noticed that the run is out of time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeadlineSource {
    /// The driver's own timer.
    Driver,
    /// The watchdog inside the script VM.
    Watchdog,
}

/// Watches one runner's driver. The defaults leave a run unchanged.
pub(super) trait DriverObserver: Send + Sync {
    /// Whether the driver's own timer may end the run.
    fn polls_deadline(&self) -> bool {
        true
    }

    /// Whether to leave `event` unaccepted, as if it were still on its way.
    fn holds_event(&self, _event: &ScriptEvent) -> bool {
        false
    }

    /// `source` fired and the driver has yet to pick the run's end.
    fn deadline_ready(&self, _source: DeadlineSource) {}

    /// The driver answered a deadline from `source` with `end`.
    fn deadline_resolved(&self, _source: DeadlineSource, _end: &End) {}

    /// Answers `call` with `value`.
    fn deliver_reply(&self, call: HostCall, value: &Value) {
        call.resolve(value);
    }

    /// An agent's structured input is ready and no redactor lock is held.
    fn input_prepared(&self) {}
}

/// Observes nothing.
pub(super) struct Unobserved;

impl DriverObserver for Unobserved {}
