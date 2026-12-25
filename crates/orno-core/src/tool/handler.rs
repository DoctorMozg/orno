//! `ToolHandler` trait and `ToolOutput` return type.

use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use crate::error::ToolError;
use crate::llm::ImagePart;
use crate::middleware::privacy::Decision;
use crate::vocab::{ToolDescriptor, ToolEffect, ToolEffects};

use super::ToolInvocation;

/// What a handler hands back to the loop: the text result plus any images
/// sent alongside it in the `ToolResult`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ToolOutput {
    /// The text result, capped and redacted by the loop like a plain `invoke` result.
    pub text: String,
    /// Images sent after the text, passed to the model whole.
    pub images: Vec<ImagePart>,
}

impl From<String> for ToolOutput {
    fn from(text: String) -> Self {
        Self {
            text,
            images: Vec::new(),
        }
    }
}

/// Every agent-callable tool implements this trait. The trait is object-safe
/// and used as `Arc<dyn ToolHandler>` in the executor's dispatch table.
///
/// Handlers must not check policy themselves — `LoopAgent` pre-clears the
/// call before invoking this. The `#[async_trait]` macro is required because
/// `async fn` in traits is not dyn-compatible without it (CLAUDE.md rule).
#[async_trait]
pub trait ToolHandler: Send + Sync {
    /// Canonical tool name, used as the key in `AgentPolicy.allowed_tools`
    /// and as the `"name"` field in the JSON schema presented to the LLM.
    ///
    /// Returns `&str` (elided lifetime tied to `&self`) rather than
    /// `&'static str` so subagent handlers — whose names are dynamic
    /// `subagent.<agent-name>` strings built at pipeline load — can
    /// return a field reference without leaking a `Box::leak` string.
    fn name(&self) -> &str;

    /// Human-readable description forwarded to the LLM as the tool's
    /// `"description"` field.
    fn description(&self) -> &str;

    /// JSON Schema object describing the arguments this tool accepts.
    /// Presented to the LLM via `OrnoChatTool.schema`.
    fn schema(&self) -> Value;

    /// Legacy effect class. The default requires mutation and network grants.
    fn effect(&self) -> ToolEffect {
        ToolEffect::MutationsAndNetwork
    }

    /// Independent grants needed for dispatch. Override to combine context writes with other effects.
    fn effects(&self) -> ToolEffects {
        ToolEffects::from(self.effect())
    }

    /// Capabilities an embedder can register for static plan validation.
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: self.name().to_owned(),
            effects: self.effects(),
            requires_jail: self.requires_jail(),
        }
    }

    /// JSON pointers to arguments whose values must remain unchanged by redaction.
    fn protected_argument_pointers(&self, _args: &Value) -> Vec<String> {
        Vec::new()
    }

    /// Whether conventional path fields name destinations and must remain unchanged.
    fn protect_target_paths(&self) -> bool {
        false
    }

    /// Check a target's handler-specific representations before network authorization.
    fn check_argument_target(
        &self,
        _inv: &ToolInvocation<'_>,
        _args: &Value,
    ) -> Result<(), Decision> {
        Ok(())
    }

    /// Whether dispatch checks URL arguments against the caller's domain policy.
    fn gate_network_arguments(&self) -> bool {
        self.effects().network
    }

    /// Total request time, including network policy checks before invocation.
    /// The loop passes the resulting deadline to `invoke`.
    #[doc(hidden)]
    fn request_timeout(&self, _args: &Value) -> Option<Duration> {
        None
    }

    /// Whether a structured result must remain intact when applying privacy and output caps.
    fn structured_output(&self) -> bool {
        false
    }

    /// Whether model-facing compression must preserve this handler's output verbatim.
    fn skip_output_compression(&self) -> bool {
        false
    }

    /// Whether protected arguments must pass the handler's schema before invocation.
    #[doc(hidden)]
    fn validate_protected_arguments(&self) -> bool {
        false
    }

    /// Whether this handler needs the original arguments when only diagnostic redaction is set.
    #[doc(hidden)]
    fn preserve_arguments_without_pii(&self) -> bool {
        false
    }

    /// The delegated agent's name. Delegation observes cancellation cooperatively.
    #[doc(hidden)]
    fn delegated_agent(&self) -> Option<&str> {
        None
    }

    /// Returns `true` when this handler must only be invoked under a
    /// non-empty `roots` list. The agent loop refuses to start when any
    /// tool in `allowed_tools` returns `true` here and `policy.roots` is
    /// empty. Override this on every handler that performs filesystem I/O
    /// relative to `roots`; the default of `false` keeps third-party
    /// handlers compatible.
    fn requires_jail(&self) -> bool {
        false
    }

    /// Tool calls the invocation holds back for its own finish, beyond the
    /// call itself: a subagent with an `output_schema` needs one for `Respond`.
    fn reserved_tool_calls(&self) -> u32 {
        0
    }

    /// Execute the tool with the per-call `inv` context and JSON `args`.
    /// Returns the tool output as a plain string (forwarded as a
    /// `ToolResult` message in the next LLM turn).
    ///
    /// Must not check policy — callers are already cleared to call this.
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError>;

    /// The loop calls this entry point, which wraps [`Self::invoke`]'s text by default.
    /// Override it to return images or render useful text within `model_cap`. The loop caps the text.
    /// Per call: at most 20 images, each at most 5 MiB of base64, at most 20 MiB in total; over any
    /// bound, or on an invalid image, the loop turns the whole call into a tool error.
    async fn invoke_output(
        &self,
        inv: ToolInvocation<'_>,
        args: Value,
        _model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        self.invoke(inv, args).await.map(ToolOutput::from)
    }
}
