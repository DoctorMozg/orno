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
#[cfg(feature = "mcp")]
pub(crate) mod mcp_pool;
#[cfg(feature = "script")]
mod run_builder;
#[cfg(feature = "script")]
mod script_run;
#[cfg(feature = "script")]
#[doc(hidden)]
pub mod sdk_host;
#[cfg(feature = "script")]
pub mod sdk_protocol;

#[cfg(feature = "script")]
pub use run_builder::{
    ManagedHooks, PreparedRun, RunBindings, RunBuilder, RunCompletion, RunPreparation,
    RunPreparationError, RunRecordingError,
};

pub use config::{DEFAULT_MAX_PARALLEL_CALLS, RunnerConfig};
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

pub use crate::util::ids::new_run_id;
#[cfg(feature = "script")]
#[doc(hidden)]
pub use crate::util::tape::TapeIoHooks;
