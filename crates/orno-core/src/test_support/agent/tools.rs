use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;

use crate::error::ToolError;
use crate::tool::{ToolEffect, ToolHandler, ToolInvocation};

/// Minimal `ToolHandler` that returns a canned output for any call. Used to
/// exercise the tool-dispatch path without real I/O.
pub(crate) struct EchoTool {
    pub(crate) effect: ToolEffect,
    pub(crate) output: &'static str,
    pub(crate) name: &'static str,
}

impl EchoTool {
    pub(crate) fn new(effect: ToolEffect, output: &'static str) -> Self {
        Self {
            effect,
            output,
            name: "EchoTool",
        }
    }
}

#[async_trait]
impl ToolHandler for EchoTool {
    fn name(&self) -> &str {
        self.name
    }
    fn description(&self) -> &str {
        "Returns a fixed string."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        self.effect
    }
    fn gate_network_arguments(&self) -> bool {
        self.name != "subagent.net" && self.effects().network
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok(self.output.to_string())
    }
}

/// Dotted-name handler used to exercise the wire-name translation path without
/// a full `SubagentHandler` dispatch. Returns a fixed string — the assertion
/// is that the LLM's wire-form tool call (`subagent_child`) routes back to
/// this handler whose declared name contains a dot.
pub(crate) struct DottedEchoTool;

#[async_trait]
impl ToolHandler for DottedEchoTool {
    fn name(&self) -> &str {
        "subagent.child"
    }
    fn description(&self) -> &str {
        "Dotted-name echo for wire translation."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    fn delegated_agent(&self) -> Option<&str> {
        Some("child")
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok("dotted ok".to_string())
    }
}

/// Dotted-name handler with `Mutations` effect — used to exercise the
/// policy-gate denial path on a dotted declared name. The `deny()` helper must
/// surface the declared form (`subagent.child`) on both the `ToolDenied` event
/// and the feed-back string, not the wire form (`subagent_child`) the LLM saw.
pub(crate) struct DottedMutationTool;

#[async_trait]
impl ToolHandler for DottedMutationTool {
    fn name(&self) -> &str {
        "subagent.child"
    }
    fn description(&self) -> &str {
        "Dotted-name mutation for denial-name translation."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::Mutations
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok("should not run".to_string())
    }
}

/// Handler whose every call fails argument parsing, so each call spends
/// (or trips) the `max_parse_retries` allowance.
pub(crate) struct AlwaysInvalid;

#[async_trait]
impl ToolHandler for AlwaysInvalid {
    fn name(&self) -> &str {
        "AlwaysInvalid"
    }
    fn description(&self) -> &str {
        "Always returns InvalidArgs."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Err(ToolError::InvalidArgs {
            name: "AlwaysInvalid".into(),
            message: "bad schema".into(),
        })
    }
}

/// Long-output tool used by truncation regression tests. Returns a string of
/// `count` ASCII bytes so byte-length assertions on the truncated payload
/// remain trivial.
pub(crate) struct LongOutputTool {
    pub(crate) len: usize,
}

impl LongOutputTool {
    pub(crate) fn new(len: usize) -> Self {
        Self { len }
    }
}

#[async_trait]
impl ToolHandler for LongOutputTool {
    fn name(&self) -> &str {
        "LongOutputTool"
    }
    fn description(&self) -> &str {
        "Returns a long ASCII string of the configured length."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok("a".repeat(self.len))
    }
}

/// Returns its scripted outputs in call order, so each turn's result can differ.
pub(crate) struct QueuedOutputTool {
    outputs: Mutex<VecDeque<String>>,
}

impl QueuedOutputTool {
    pub(crate) const NAME: &'static str = "QueuedOutputTool";

    pub(crate) fn new(outputs: Vec<String>) -> Self {
        Self {
            outputs: Mutex::new(outputs.into()),
        }
    }
}

#[async_trait]
impl ToolHandler for QueuedOutputTool {
    fn name(&self) -> &str {
        Self::NAME
    }
    fn description(&self) -> &str {
        "Returns the next scripted output."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        Ok(self
            .outputs
            .lock()
            .expect("QueuedOutputTool mutex poisoned")
            .pop_front()
            .expect("QueuedOutputTool ran out of scripted outputs"))
    }
}

/// What a [`CountingTool`] call returns.
pub(crate) const COUNTED: &str = "counted";

/// Read-only tool that counts its invocations.
#[derive(Default)]
pub(crate) struct CountingTool {
    calls: AtomicUsize,
}

impl CountingTool {
    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ToolHandler for CountingTool {
    fn name(&self) -> &str {
        "CountingTool"
    }
    fn description(&self) -> &str {
        "Counts its calls."
    }
    fn schema(&self) -> serde_json::Value {
        serde_json::json!({})
    }
    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }
    async fn invoke(
        &self,
        _inv: ToolInvocation<'_>,
        _args: serde_json::Value,
    ) -> Result<String, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(COUNTED.to_owned())
    }
}
