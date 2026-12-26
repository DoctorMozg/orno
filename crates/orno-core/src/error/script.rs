//! Script VM, host-call admission, and tape recording/replay errors.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Failures of the JS pipeline VM. Everything the script itself throws is
/// `Exception`; the other variants are limits and rules enforced by the host.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ScriptError {
    #[error("failed to read `{path}`")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// A pipeline file without a `.js` / `.mjs` extension; YAML pipelines
    /// were removed in 2.0.0, so this is usually an old pipeline.
    #[error(
        "`{path}` is not a JS pipeline: expected a `.js` or `.mjs` file \
         (YAML pipelines were removed in orno 2.0.0, see the CHANGELOG migration note)"
    )]
    NotAScript { path: String },

    /// An `import` outside the allowed set: `orno` and relative paths that
    /// stay inside the pipeline directory.
    #[error("import `{specifier}` in `{importer}` rejected: {reason}")]
    ModuleRejected {
        importer: String,
        specifier: String,
        reason: String,
    },

    /// An uncaught JS exception, with the script's own message and stack.
    #[error("JS exception: {message}")]
    Exception { message: String, stack: String },

    #[error("{phase} exceeded its {limit:?} deadline")]
    Timeout {
        phase: &'static str,
        limit: std::time::Duration,
    },

    #[error("script exceeded the {limit_bytes}-byte memory limit")]
    MemoryLimit { limit_bytes: usize },

    #[error("script was cancelled")]
    Cancelled,

    #[error("pipeline file does not export `{name}`")]
    MissingExport { name: &'static str },

    #[error("export `{name}` is invalid: {reason}")]
    InvalidExport { name: &'static str, reason: String },

    #[error("plan() result is unusable: {reason}")]
    PlanResult { reason: String },

    /// `run()` resolved to something that cannot be reported as JSON.
    #[error("run() result is unusable: {reason}")]
    RunResult { reason: String },

    /// The JS engine failed for a reason that is not a script exception.
    #[error("JS engine error: {0}")]
    Engine(String),

    /// The VM thread exited before it answered.
    #[error("the JS VM thread is gone")]
    VmUnavailable,

    /// Publisher admitted `NodeFinished` without a reply, ending the run with a protected diagnostic.
    #[error("{message}")]
    ProtocolFailure { message: String },
}

/// A host call rejected before it becomes a node.
#[derive(Debug, Deserialize, Error, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum CallAdmissionError {
    /// A requested or public node identity already belongs to another call.
    #[error("the node ID is already in use")]
    DuplicateNodeId { node_id: String },
}

/// Failures of a JS run recording.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TapeError {
    #[error("recording `{path}`")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// The first line is not a header of the version this build reads.
    #[error("recording `{path}` is not a version {expected} script recording: {reason}")]
    Header {
        path: String,
        expected: u32,
        reason: String,
    },

    /// Two entries claim one call id.
    #[error("recording `{path}` holds call `{node_id}` twice")]
    DuplicateCall { path: String, node_id: String },

    /// The recording's host or workflow does not allow playback under this plan.
    #[error("recording `{path}` cannot be played here: {reason}")]
    Identity { path: String, reason: &'static str },

    /// Strict replay cannot place the recorded publications in one order.
    #[error("recording `{path}` cannot be replayed in its recorded order: {fault}")]
    Timeline { path: String, fault: TimelineFault },

    /// A recording body line could not be decoded.
    #[error("recording `{path}` has a malformed entry at line {line}")]
    CorruptBody { path: String, line: u64 },
}

/// Why a recording's positions do not form one publication order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum TimelineFault {
    /// A shutdown-phase run event has no position.
    #[error("a shutdown event has no position")]
    Unpositioned,
    /// A run event before or after the run carries a position.
    #[error("a positioned event is outside the shutdown phase")]
    OutsideDrain,
    /// Two publications claim one position.
    #[error("position {position} is used twice")]
    Duplicate { position: u64 },
    /// No publication holds a position below the highest one.
    #[error("position {position} is missing")]
    Gap { position: u64 },
}
