//! `orno-core` — library surface for the orno orchestrator.
//!
//! Every trait seam (`LlmTransport`, `NodeExecutor`, `EventSink`, `Agent`,
//! `ToolHandler`, `McpClient`) lives in this crate.

// Crate-level allows: these lints are correct for specific design decisions
// in orno-core and are allowed here rather than inline to keep the lint
// suppression centralized and documented.
#![allow(clippy::struct_excessive_bools)] // AgentPolicy uses bool flags for the strictness contract
#![allow(clippy::struct_field_names)] // wire-format types mirror provider API naming
#![allow(clippy::unnecessary_literal_bound)] // dynamic ToolHandler::name() lifetime bound

pub mod agent;
pub(crate) mod control;
pub mod error;
pub mod events;
#[cfg_attr(
    feature = "script",
    expect(
        irrefutable_let_patterns,
        reason = "unowned script_run callers still match removed NodeError::NotImplemented"
    )
)]
pub mod execution;
pub mod llm;
pub mod mcp;
pub mod middleware;
#[cfg_attr(
    test,
    expect(
        unreachable_patterns,
        reason = "unowned node tests still match removed NodeError::NotImplemented"
    )
)]
pub mod node;
pub mod pipeline;
#[cfg_attr(
    all(test, feature = "sandbox", target_os = "linux"),
    expect(
        irrefutable_let_patterns,
        reason = "unowned sandbox tests still match removed NodeError::NotImplemented"
    )
)]
pub mod sandbox;
#[cfg(feature = "script")]
pub mod script;
#[cfg(test)]
mod test_support;
#[expect(
    unreachable_patterns,
    reason = "unowned tool::command still matches removed NodeError::NotImplemented"
)]
pub mod tool;
#[cfg_attr(
    not(feature = "script"),
    expect(
        dead_code,
        unused_imports,
        reason = "util::tape and util::canonical_json only serve script_run"
    )
)]
pub(crate) mod util;
pub(crate) mod vocab;

pub use error::{
    AgentError, LlmError, McpAuthFailure, McpError, McpStartupTimeout, MergeError, NodeError,
    PipelineError, RecoverableKind, SandboxError, ScriptError, TapeError, TimelineFault, ToolError,
    WorktreeError,
};

/// Render the JSON Schema of the `PipelineSpec` a pipeline's `plan()` returns
/// as a pretty-printed string. Used by the `orno schema` subcommand.
#[must_use = "rendered JSON schema string must be handled"]
pub fn pipeline_json_schema_string() -> Result<String, serde_json::Error> {
    sorted_pretty(schemars::schema_for!(pipeline::PipelineSpec))
}

/// Render the JSON Schema of the `EventEnvelope` lines `orno run` writes to
/// stdout. Describes serialized output, so always-written fields are required.
#[must_use = "rendered JSON schema string must be handled"]
pub fn events_json_schema_string() -> Result<String, serde_json::Error> {
    sorted_pretty(events::json_schema())
}

fn sorted_pretty(mut schema: schemars::Schema) -> Result<String, serde_json::Error> {
    // Keep the generated file stable when dependencies enable serde_json's preserve_order.
    let root = schema.ensure_object();
    root.sort_keys();
    for value in root.values_mut() {
        value.sort_all_objects();
    }
    serde_json::to_string_pretty(&schema)
}
