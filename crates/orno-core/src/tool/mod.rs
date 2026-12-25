//! Tool-handler seam. Every agent-callable tool routes through
//! a `ToolHandler` impl. Policy gates (`allow_mutations`, `allow_network`,
//! domain lists) run in `LoopAgent` before the handler sees the call —
//! handlers assume they are already cleared to act.

pub(crate) mod bash;
pub(crate) mod callback;
pub(crate) mod edit;
pub(crate) mod fs_util;
pub(crate) mod glob;
pub(crate) mod grep;
mod handler;
mod invocation;
pub(crate) mod mcp_handler;
pub(crate) mod net_guard;
mod path_guard;
pub(crate) mod read;
mod search_util;
pub(crate) mod set_state;
pub(crate) mod web_fetch;
pub(crate) mod write;

use std::sync::Arc;

use crate::events::Redactor;
use crate::pipeline::AgentPolicy;
use crate::sandbox::SandboxBackend;
pub(crate) use crate::vocab::builtin_descriptor;
pub use crate::vocab::{
    BUILTIN_TOOLS, JAILED_BUILTINS, ToolDescriptor, ToolEffect, ToolEffects, builtin_effect,
};

pub use crate::agent::subagent::SubagentHandler;
pub use crate::node::command_tool::{CommandToolHandler, command_tool_handlers};
pub use bash::BashHandler;
pub(crate) use callback::CallbackFailure;
pub use callback::{
    CallbackCall, CallbackHub, CallbackReply, CallbackToolHandler, DispatchCutoff,
    callback_tool_handlers,
};
#[cfg(feature = "script")]
pub(crate) use callback::{CutOffCause, CutoffPublication};
pub use edit::EditHandler;
pub use glob::GlobHandler;
pub use grep::GrepHandler;
pub use handler::{ToolHandler, ToolOutput};
use invocation::protect_jail_diagnostic;
pub use invocation::{StateHandle, ToolInvocation};
pub(crate) use invocation::{deadline_expired, request_timed_out};
pub use mcp_handler::{McpToolHandler, McpToolHandlerConfig};
pub use net_guard::{DomainRules, DomainVerdict};
pub use read::ReadHandler;
pub use set_state::SetStateHandler;
pub use web_fetch::WebFetchHandler;
pub use write::WriteHandler;

impl ToolEffects {
    pub(crate) fn from_policy(policy: &AgentPolicy) -> Self {
        Self {
            mutations: policy.allow_mutations,
            network: policy.allow_network,
            context_self: policy.allow_context_writes,
        }
    }
}

/// One handler per [`BUILTIN_TOOLS`] entry. The backend is what a sandboxed
/// `Bash` call runs through; without it, or without the `sandbox` feature,
/// such a call is denied. `SetState` shares the run-level redactor so secret
/// leaves are scrubbed before state reaches the wire.
#[must_use]
pub fn builtin_handlers(
    redactor: &Arc<Redactor>,
    body_excerpt_max_bytes: usize,
    backend: Option<Arc<dyn SandboxBackend>>,
) -> Vec<Arc<dyn ToolHandler>> {
    vec![
        Arc::new(BashHandler::with_sandbox(backend)),
        Arc::new(ReadHandler),
        Arc::new(WriteHandler),
        Arc::new(EditHandler),
        Arc::new(GrepHandler),
        Arc::new(GlobHandler),
        Arc::new(WebFetchHandler::default()),
        Arc::new(SetStateHandler::new(
            Arc::clone(redactor),
            body_excerpt_max_bytes,
        )),
    ]
}

#[cfg(test)]
mod builtin_table_tests;

#[cfg(all(test, unix))]
mod mutation_privacy_tests;
