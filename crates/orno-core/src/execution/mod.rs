//! Execution of a JS pipeline's `run()`: every `ctx.agent.*` / `ctx.cmd.*`
//! call runs through a registered `NodeExecutor` and is recorded as events.

mod config;
#[cfg(all(feature = "script", feature = "mcp"))]
mod deferred_mcp;
#[cfg_attr(
    all(not(feature = "script"), not(test)),
    expect(dead_code, reason = "typed_agent_failure only serves script_run")
)]
mod failure;
#[cfg(feature = "script")]
mod run_builder;
#[cfg(feature = "script")]
mod script_run;
#[cfg(feature = "script")]
pub mod sdk_protocol;

#[cfg(feature = "script")]
pub use run_builder::{
    ManagedHooks, PreparedRun, RunBindings, RunBuilder, RunCompletion, RunPreparation,
    RunPreparationError, RunRecordingError,
};

pub use config::{DEFAULT_MAX_PARALLEL_CALLS, RunnerConfig};
pub(crate) use failure::render_error_chain;
#[cfg(feature = "script")]
pub(crate) use failure::typed_agent_failure;
#[cfg(feature = "script")]
pub use script_run::{
    CallEntry, CallResult, CallUsage, InterruptStage, OnMiss, RecordedCall, ReplayHooks,
    ReplayTape, ScriptRef, ScriptRunInputs, ScriptRunOutcome, ScriptRunner, ScriptTape,
    TAPE_FORMAT_VERSION, TapeHeader, TapeHost, TapePhase, TapeRecorder, digest_of, masked_secrets,
};
#[cfg(feature = "script")]
pub use sdk_protocol::{PreStartRefusal, RefusalKind};

#[cfg(feature = "script")]
#[doc(hidden)]
pub use crate::util::tape::TapeIoHooks;

/// Generate a fresh run identifier in the form `run_<ULID>`.
///
/// The `run_` prefix makes the id self-describing in logs, replay
/// filenames, and grep output; the ULID payload is 26 Crockford
/// base32 characters whose first 48 bits are ms-since-epoch, so
/// lexicographic sort is chronological sort. That matches what the
/// record/replay infrastructure needs as a primary key without the
/// human-hostility of raw nanosecond timestamps.
///
/// Embedders that want to pin a specific id (tests, replay drivers)
/// skip this helper and pass their own string to `ScriptRunner::run`.
#[must_use]
pub fn new_run_id() -> String {
    format!("run_{}", ulid::Ulid::generate())
}
