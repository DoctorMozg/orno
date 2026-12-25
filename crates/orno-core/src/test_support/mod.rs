//! Helpers shared by the unit tests of several modules.

pub(crate) mod agent;
pub(crate) mod observer;
pub(crate) mod rerun;
#[cfg(unix)]
pub(crate) mod shell_deadline;
#[cfg(any(feature = "mcp", feature = "script"))]
pub(crate) mod sink;
pub(crate) mod trace_capture;
