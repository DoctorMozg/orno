//! Recording of a JS run, one entry per host call.
//!
//! A recording is NDJSON: a header, then one `call` line per finished
//! `ctx.agent.*` / `ctx.cmd.*` call, appended the moment the call ends so a
//! killed run leaves a usable prefix. Run-level events (MCP server
//! lifecycle) go in as `run_event` lines.
//!
//! A call entry is the call's answer plus every event it emitted, keyed by
//! its node id and request hash. Replaying a call re-emits those events and
//! hands the script the recorded answer, so neither the LLM transport nor
//! the tool handlers are involved and the stream comes out the same.
//! Secrets never enter a file: events are redacted when emitted, and
//! results and the header's `env` pass the run's redactor before writing.
//!
//! Resume semantics are on [`ReplayTape`].

mod recorder;
mod replay;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::TapeError;
use crate::events::{Event, NodeFailure};

pub(crate) use recorder::FinishedCall;
pub use recorder::TapeRecorder;
pub(crate) use replay::Decision;
pub use replay::{OnMiss, ReplayTape};

/// Version of the recording layout, checked on load.
pub const TAPE_FORMAT_VERSION: u32 = 1;

/// How a run records and replays its calls. The default does neither.
#[derive(Debug, Clone, Default)]
pub struct ScriptTape {
    /// Writes finished calls; also the sink the run's events go through,
    /// since it is what captures them.
    pub recorder: Option<Arc<TapeRecorder>>,
    /// Answers calls from an earlier recording.
    pub replay: Option<ReplayTape>,
}

/// The pipeline file a recording came from.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptRef {
    pub path: String,
    /// Hex BLAKE3 of the file's bytes.
    pub blake3: String,
}

impl ScriptRef {
    /// Identify the pipeline file at `path`.
    ///
    /// Errors: `TapeError::Io` when it cannot be read.
    pub fn of_file(path: &Path) -> Result<Self, TapeError> {
        let bytes = std::fs::read(path).map_err(|source| TapeError::Io {
            path: path.display().to_string(),
            source,
        })?;
        let shown = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        Ok(Self {
            path: shown.display().to_string(),
            blake3: blake3::hash(&bytes).to_hex().to_string(),
        })
    }
}

/// First line of a recording: everything a replay must pin to get the same
/// run. `run_id` and `clock_ms` seed `Math.random`, `Date` and the fence
/// nonce.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TapeHeader {
    pub format_version: u32,
    pub script: ScriptRef,
    pub run_id: String,
    pub clock_ms: f64,
    /// The declared `env` values with secret values masked.
    pub env: BTreeMap<String, String>,
}

/// When a run-level event happened relative to `run()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TapePhase {
    /// Before `run_started`: MCP servers coming up.
    Before,
    /// After `run_finished`: MCP servers going down.
    After,
}

/// How a call settled in the script.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CallResult {
    /// The promise resolved with this value.
    Resolved(Value),
    /// The promise rejected with an `OrnoError` built from this detail.
    Rejected(Value),
}

/// What a call charged to the run budget, so a replay spends the same.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct CallUsage {
    pub tokens: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
}

/// One finished host call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallEntry {
    pub node_id: String,
    /// Hash of the request and of the declared config it ran under.
    pub request_hash: String,
    /// Why the node failed; `None` when it succeeded.
    pub failure: Option<NodeFailure>,
    pub result: CallResult,
    pub usage: CallUsage,
    /// Everything the call emitted between `node_started` and
    /// `node_finished`, in order.
    pub events: Vec<Event>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RunEventLine {
    pub(crate) phase: TapePhase,
    pub(crate) event: Event,
}

/// One line of a recording.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum TapeLine {
    Header(TapeHeader),
    RunEvent(RunEventLine),
    Call(CallEntry),
}

/// Replacement for every secret value, for callers that build a script's
/// inputs from a recording and so have no real secrets.
#[must_use]
pub fn masked_secrets(names: &[String]) -> BTreeMap<String, String> {
    names
        .iter()
        .map(|name| {
            (
                name.clone(),
                crate::events::redactor::REDACTION_MARKER.to_string(),
            )
        })
        .collect()
}
