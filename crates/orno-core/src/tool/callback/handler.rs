//! `CallbackToolHandler` implementation bridging declared callback tools to `CallbackHub`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use tracing::instrument;

use crate::error::{RecoverableKind, ToolError};
use crate::pipeline::CallbackToolSpec;

use super::super::{ToolEffect, ToolHandler, ToolInvocation};
use super::hub::{CallbackCall, CallbackFailure, CallbackHub, PendingGuard};

/// A declared callback tool as the agent tool `callback.<name>`.
pub struct CallbackToolHandler {
    tool_name: String,
    bare_name: String,
    description: String,
    input_schema: Value,
    effect: ToolEffect,
    timeout: Option<Duration>,
    hub: Arc<CallbackHub>,
}

impl CallbackToolHandler {
    /// The tool `callback.<name>` for `spec`, calling the host through `hub`.
    #[must_use = "a handler does nothing until it is registered on an agent"]
    pub fn new(name: &str, spec: &CallbackToolSpec, hub: Arc<CallbackHub>) -> Self {
        Self {
            tool_name: format!("callback.{name}"),
            bare_name: name.to_string(),
            description: spec.description.clone(),
            input_schema: spec.input_schema.clone(),
            effect: spec.effect.into(),
            timeout: spec.timeout_secs.map(Duration::from_secs),
            hub,
        }
    }

    fn recoverable(&self, kind: RecoverableKind, message: String) -> ToolError {
        ToolError::Recoverable {
            name: self.tool_name.clone(),
            kind,
            message,
        }
    }

    fn hub_failure(&self, failure: CallbackFailure) -> ToolError {
        let source: Box<dyn std::error::Error + Send + Sync> = match failure {
            CallbackFailure::Retired => Box::new(failure),
            CallbackFailure::HostGone => {
                tracing::event!(
                    target: "orno_core::tool::callback",
                    tracing::Level::WARN,
                    tool.name = %self.tool_name,
                    "callback host is gone"
                );
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    failure.to_string(),
                ))
            },
            CallbackFailure::CutOff(cutoff) => {
                tracing::event!(
                    target: "orno_core::tool::callback",
                    tracing::Level::WARN,
                    tool.name = %self.tool_name,
                    "callback host is gone"
                );
                Box::new(std::io::Error::new(std::io::ErrorKind::BrokenPipe, cutoff))
            },
        };
        ToolError::Invocation {
            name: self.tool_name.clone(),
            source,
        }
    }
}

/// A JSON string as its text, anything else as compact JSON.
fn content_text(content: Value) -> String {
    match content {
        Value::String(text) => text,
        other => other.to_string(),
    }
}

#[async_trait]
impl ToolHandler for CallbackToolHandler {
    fn name(&self) -> &str {
        &self.tool_name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn schema(&self) -> Value {
        self.input_schema.clone()
    }

    fn effect(&self) -> ToolEffect {
        self.effect
    }

    #[instrument(
        target = "orno_core::tool::callback",
        name = "invoke",
        skip(self, inv, args),
        fields(tool.name = %self.tool_name, node.id = %inv.node_id, tool.call_id = %inv.call_id),
    )]
    async fn invoke(&self, inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        if !args.is_object() {
            return Err(ToolError::InvalidArgs {
                name: self.tool_name.clone(),
                message: "arguments must be a JSON object".to_string(),
            });
        }
        let limit = inv.effective_timeout(&self.tool_name, self.timeout)?;
        let call = CallbackCall {
            id: 0,
            tool: self.bare_name.clone(),
            args,
            agent_node_id: inv.node_id.to_string(),
        };
        let (id, waiting) = self
            .hub
            .send(call)
            .map_err(|error| self.hub_failure(error))?;
        let _pending = PendingGuard { hub: &self.hub, id };
        tracing::event!(
            target: "orno_core::tool::callback",
            tracing::Level::DEBUG,
            callback.id = id,
            timeout_ms = limit.map(|limit| limit.as_millis()),
            "callback tool sent to the host"
        );
        let answer = match limit {
            Some(limit) => {
                let Ok(answer) = tokio::time::timeout(limit, waiting).await else {
                    tracing::event!(
                        target: "orno_core::tool::callback",
                        tracing::Level::DEBUG,
                        callback.id = id,
                        "callback tool timed out"
                    );
                    return Err(self.recoverable(
                        RecoverableKind::Timeout,
                        format!("`{}` timed out after {limit:.1?}", self.tool_name),
                    ));
                };
                answer
            },
            None => waiting.await,
        };
        let reply = answer
            .unwrap_or(Err(CallbackFailure::HostGone))
            .map_err(|error| self.hub_failure(error))?;
        if reply.ok {
            return Ok(content_text(reply.content));
        }
        tracing::event!(
            target: "orno_core::tool::callback",
            tracing::Level::DEBUG,
            callback.id = id,
            "callback tool reported a failure"
        );
        Err(self.recoverable(RecoverableKind::ToolReported, content_text(reply.content)))
    }
}

/// One handler per declared callback tool, in map order, all calling the host through `hub`.
#[must_use]
pub fn callback_tool_handlers(
    tools: &BTreeMap<String, CallbackToolSpec>,
    hub: &Arc<CallbackHub>,
) -> Vec<Arc<dyn ToolHandler>> {
    tools
        .iter()
        .map(|(name, spec)| {
            Arc::new(CallbackToolHandler::new(name, spec, Arc::clone(hub))) as Arc<dyn ToolHandler>
        })
        .collect()
}
