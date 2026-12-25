//! Error hierarchy. One enum per subsystem, `#[source]` for chaining,
//! `#[from]` only where the conversion is unambiguous.

mod agent;
mod llm;
mod mcp;
mod node;
mod pipeline;
mod sandbox;
mod script;
mod tool;

pub use agent::AgentError;
pub use llm::LlmError;
pub use mcp::{McpAuthFailure, McpError, McpStartupTimeout};
pub use node::{MergeError, NodeError, WorktreeError};
pub use pipeline::PipelineError;
pub use sandbox::SandboxError;
pub use script::{CallAdmissionError, ScriptError, TapeError, TimelineFault};
pub use tool::{RecoverableKind, ToolError};
