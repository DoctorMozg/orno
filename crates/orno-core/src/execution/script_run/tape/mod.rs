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
//! Events and results are protected at their originating boundaries.
//! Header environment values must be admissible without changing them.
//!
//! Resume semantics are on [`ReplayTape`].

mod order;
mod recorder;
mod replay;
mod timeline;

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::TapeError;
use crate::events::{BudgetKind, CallMetadata, Event, NodeFailure, RunFailure};
use crate::execution::sdk_protocol::PreStartRefusal;
use crate::middleware::ResolvedMiddleware;
use crate::middleware::privacy;
use crate::pipeline::PipelineSpec;
use crate::script::read_bounded_regular_file;
use crate::util::{canonical_json, is_zero_u64};

pub(super) use order::{OrderedCall, Publication};
pub(crate) use recorder::FinishedCall;
pub use recorder::TapeRecorder;
pub(crate) use replay::Decision;
pub use replay::{OnMiss, ReplayTape};

/// Version of the recording layout, checked on load.
pub const TAPE_FORMAT_VERSION: u32 = 2;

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
    /// Relative to the recording's directory when the two share a root, so
    /// a recording moved together with its script still replays.
    pub path: String,
    /// Hex BLAKE3 of the file's bytes.
    pub blake3: String,
}

impl ScriptRef {
    /// Identify `script` for a recording that will be written to `recording`.
    ///
    /// Errors: `TapeError::Io` when the script or the recording's directory
    /// cannot be resolved.
    pub fn for_recording(script: &Path, recording: &Path) -> Result<Self, TapeError> {
        Self::for_recording_with_digest(script, recording, digest_of(script)?)
    }

    /// Identify an already loaded entry using the BLAKE3 digest of its evaluated bytes.
    ///
    /// Errors: `TapeError::Io` when either path cannot be resolved.
    pub fn for_recording_with_digest(
        script: &Path,
        recording: &Path,
        entry_blake3: impl Into<String>,
    ) -> Result<Self, TapeError> {
        let io = |path: &Path| {
            let path = path.display().to_string();
            move |source| TapeError::Io { path, source }
        };
        let script_abs = std::fs::canonicalize(script).map_err(io(script))?;
        let dir = recording_dir(recording);
        let dir_abs = std::fs::canonicalize(dir).map_err(io(dir))?;
        let shown = relative_to(&script_abs, &dir_abs).unwrap_or(script_abs);
        Ok(Self {
            path: shown.display().to_string(),
            blake3: entry_blake3.into(),
        })
    }

    /// Where the recorded script is, given the recording's own path.
    #[must_use]
    pub fn resolve(&self, recording: &Path) -> PathBuf {
        recording_dir(recording).join(&self.path)
    }
}

/// Hex BLAKE3 of the file at `path`, as `ScriptRef::blake3` holds it.
///
/// Errors: `TapeError::Io` when the bounded regular-file read fails.
pub fn digest_of(path: &Path) -> Result<String, TapeError> {
    let bytes = read_bounded_regular_file(path).map_err(|source| TapeError::Io {
        path: path.display().to_string(),
        source,
    })?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn recording_dir(recording: &Path) -> &Path {
    match recording.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    }
}

/// `path` written from `base`, both absolute; `None` across Windows drives.
fn relative_to(path: &Path, base: &Path) -> Option<PathBuf> {
    let path: Vec<Component<'_>> = path.components().collect();
    let base: Vec<Component<'_>> = base.components().collect();
    if path.first() != base.first() {
        return None;
    }
    let shared = path.iter().zip(&base).take_while(|(a, b)| a == b).count();
    let mut out: PathBuf = base[shared..]
        .iter()
        .map(|_| Component::ParentDir)
        .collect();
    out.extend(&path[shared..]);
    Some(out)
}

/// The kind of host that wrote a recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TapeHost {
    /// `orno run` with a pipeline file.
    Cli,
    /// The Python SDK.
    Python,
    /// The TypeScript SDK.
    Node,
}

impl std::fmt::Display for TapeHost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cli => "cli",
            Self::Python => "python",
            Self::Node => "node",
        })
    }
}

/// First line of a recording: everything a replay must pin to get the same
/// run. `run_id` and `clock_ms` seed `Math.random`, `Date` and the fence
/// nonce.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TapeHeader {
    pub format_version: u32,
    pub host: TapeHost,
    /// The plan's `workflow`, which lets another host play the recording.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<String>,
    /// The pipeline file; present exactly when `host` is `cli`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script: Option<ScriptRef>,
    pub run_id: String,
    pub clock_ms: f64,
    /// The original declared `env` values, checked before recording.
    pub env: BTreeMap<String, String>,
    /// Effective middleware identity. An absent identity is the all-off format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_digest: Option<String>,
    /// Pre-start refusal outcome when the worker refused before `started`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<PreStartRefusal>,
}

impl TapeHeader {
    /// Identify policy from validated declarations, before discovery expands
    /// provider or MCP catalogs. Every declared agent is callable from JS,
    /// including agents reachable as children of other agents.
    #[must_use]
    pub fn policy_digest(spec: &PipelineSpec) -> Option<String> {
        let defaults = spec.default_middleware();
        let agents: BTreeMap<_, _> = spec
            .agents
            .keys()
            .filter_map(|name| spec.resolved_middleware(name).map(|policy| (name, policy)))
            .collect();
        if defaults.is_empty() && agents.values().all(ResolvedMiddleware::is_empty) {
            return None;
        }

        let declarations = json!({
            // Old tapes may contain results from before host identity and
            // process stream completeness were enforced.
            "boundary_version": 2,
            "privacy_algorithm": privacy::ALGORITHM_VERSION,
            "defaults": defaults,
            "agents": agents,
        });
        Some(
            blake3::hash(canonical_json(&declarations).as_bytes())
                .to_hex()
                .to_string(),
        )
    }
}

/// When a run-level event happened relative to `run()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TapePhase {
    /// Before `run_started`: MCP servers coming up.
    Before,
    /// Between `run_started` and `run_finished`, including managed MCP shutdown.
    Drain,
    /// After `run_finished`, used by legacy recordings and standalone callers.
    After,
}

/// Where a run was when it received its first graceful cancellation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
#[expect(
    clippy::enum_variant_names,
    reason = "the variants define the recording wire format"
)]
pub enum InterruptStage {
    /// Before dispatch, including MCP startup.
    BeforeScript,
    /// After dispatch while the script was still running.
    DuringScript,
    /// After the script finished, while the managed run was draining.
    AfterScript,
}

/// Whether and how a call settled in the script.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CallResult {
    /// The promise resolved with this value.
    Resolved(Value),
    /// The promise rejected with an `OrnoError` built from this detail.
    Rejected(Value),
    /// Teardown published a terminal event without replying to the promise.
    Unsettled,
    /// The run budget withheld the reply at this finish publication.
    BudgetExceeded { budget_kind: BudgetKind },
    /// Publisher admitted `NodeFinished` without a reply, ending the run with an internal error.
    ProtocolFailure { message: String },
}

/// A settled call handed from an external SDK publisher to an external [`TapeRecorder`].
#[derive(Debug, Clone)]
pub struct RecordedCall {
    pub node_id: String,
    pub metadata: CallMetadata,
    pub request_hash: String,
    pub failure: Option<NodeFailure>,
    pub result: CallResult,
    pub usage: CallUsage,
}

/// Terminal run-level state committed when a recording finishes.
pub(in crate::execution) struct TerminalRecord {
    pub interruption: Option<InterruptStage>,
    pub queued: Vec<QueuedCall>,
    pub budget_breach: Option<BudgetKind>,
}

impl CallResult {
    fn has_reply(&self) -> bool {
        matches!(self, Self::Resolved(_) | Self::Rejected(_))
    }
}

/// What a call charged to the run budget, so a replay spends the same.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct CallUsage {
    /// Tokens charged to the token budget.
    pub total_tokens: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_read_tokens: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub cache_write_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Raw provider total, kept only when it exceeds
    /// [`CallUsage::implied_raw_total`]; reporting only, never charged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_total_tokens: Option<u64>,
}

impl CallUsage {
    /// The raw total a line without `raw_total_tokens` stands for: older tapes
    /// and calls whose raw total is the larger of the charge and the split.
    #[must_use]
    pub fn implied_raw_total(&self) -> u64 {
        self.total_tokens
            .max(self.input_tokens.saturating_add(self.output_tokens))
    }
}

/// One finished host call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallEntry {
    pub node_id: String,
    #[serde(flatten)]
    pub metadata: CallMetadata,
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

impl CallEntry {
    /// Move the entry, events included, to the call `node_id`.
    pub(crate) fn renumber(&mut self, node_id: &str) {
        for event in &mut self.events {
            if let Some(id) = event.node_id_mut() {
                *id = node_id.to_string();
            }
        }
        self.node_id = node_id.to_string();
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RunEventLine {
    pub(crate) phase: TapePhase,
    pub(crate) event: Event,
    /// Publication position of a shutdown-phase event, shared with call `order`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) position: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CallLine {
    #[serde(flatten)]
    pub(super) entry: CallEntry,
    /// Positions of the start, each call event, and the finish publication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    order: Option<Vec<u64>>,
    /// The terminal event reported success before the final privacy check refused the result.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) terminal_succeeded: bool,
}

/// Evidence of a call that was admitted but never started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct QueuedCall {
    node_hash: String,
    request_hash: String,
}

impl QueuedCall {
    pub(super) fn new(node_id: &str, request_hash: String) -> Self {
        Self {
            node_hash: Self::node_hash(node_id),
            request_hash,
        }
    }

    pub(super) fn matches_node(&self, node_id: &str) -> bool {
        self.node_hash == Self::node_hash(node_id)
    }

    pub(super) fn request_hash(&self) -> &str {
        &self.request_hash
    }

    fn node_hash(node_id: &str) -> String {
        blake3::Hasher::new_derive_key("orno queued node identity v1")
            .update(node_id.as_bytes())
            .finalize()
            .to_hex()
            .to_string()
    }
}

/// One line of a recording.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum TapeLine {
    Header(TapeHeader),
    RunEvent(RunEventLine),
    Call(CallLine),
    Interrupted {
        stage: InterruptStage,
        run_started: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        queued: Vec<QueuedCall>,
    },
    /// Managed startup (e.g. MCP initialization) failed before script start.
    StartupFailed {
        failure: RunFailure,
    },
    /// Run-level budget breach (specifically `BudgetKind::WallClock`, including zero-call timeouts).
    BudgetBreached {
        kind: BudgetKind,
    },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_path_is_written_from_the_recording_directory() {
        let cases = [
            ("/repo/pipeline.js", "/repo", "pipeline.js"),
            (
                "/repo/examples/a/pipeline.js",
                "/repo/runs",
                "../examples/a/pipeline.js",
            ),
            ("/a/pipeline.js", "/b/c", "../../a/pipeline.js"),
        ];
        for (script, dir, want) in cases {
            let got = relative_to(Path::new(script), Path::new(dir)).expect("same root");
            assert_eq!(got, PathBuf::from(want), "{script} from {dir}");
        }
    }
}
