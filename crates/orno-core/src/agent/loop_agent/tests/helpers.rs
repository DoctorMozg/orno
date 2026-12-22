use crate::agent::AgentRequest;
use crate::agent::loop_agent::{LoopAgent, LoopAgentConfig};
use crate::error::LlmError;
use crate::error::ToolError;
use crate::events::{EventSink, Redactor};
use crate::llm::LlmTransport;
use crate::llm::{Effort, LlmRequest, LlmResponse, OrnoChatMessage};
use crate::middleware::privacy::{PiiSettings, PrivacyAction, Recognizer};
use crate::middleware::{MiddlewareConfig, ResolvedMiddleware};
use crate::pipeline::{AgentPolicy, OnHistoryOverflow, RetryPolicy};
use crate::tool::ToolHandler;
use crate::tool::net_guard::HostResolver;
use crate::tool::{ToolEffect, ToolInvocation};
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

/// Transport stub that returns a caller-chosen `LlmError`. Lives in the test
/// module because production code never wants a transport that always fails —
/// its only purpose is to exercise the `LlmRequestFailed` emission path.
pub(super) struct FailingTransport(pub(super) LlmError);

impl FailingTransport {
    pub(super) fn auth() -> Self {
        Self(LlmError::AuthFailed {
            provider: "openai".into(),
        })
    }
}

#[async_trait]
impl LlmTransport for FailingTransport {
    async fn complete(&self, _req: LlmRequest) -> Result<LlmResponse, LlmError> {
        // Cloning by reconstruction since LlmError isn't Clone — the
        // stub holds a single error and the test calls it once.
        Err(match &self.0 {
            LlmError::AuthFailed { provider } => LlmError::AuthFailed {
                provider: provider.clone(),
            },
            other => panic!("FailingTransport got an unsupported variant: {other:?}"),
        })
    }
}

pub(super) fn policy() -> AgentPolicy {
    AgentPolicy {
        max_iterations: 1,
        max_total_tokens: 1000,
        max_output_tokens: None,
        max_cost_usd: None,
        max_tool_calls: 0,
        max_subagent_depth: 0,
        max_tool_output_bytes: None,
        allow_mutations: false,
        allow_network: false,
        allow_context_writes: false,
        allowed_domains: Vec::new(),
        blocked_domains: Vec::new(),
        max_parse_retries: 0,
        on_tool_denied: Default::default(),
        on_unknown_tool: Default::default(),
        max_output_corrections: None,
        on_iteration_limit: Default::default(),
        roots: Vec::new(),
        search: Default::default(),
        bash_env: Default::default(),
        max_message_history_bytes: None,
        on_history_overflow: OnHistoryOverflow::Truncate,
        unconfined_shell: false,
        sandbox: None,
    }
}

/// Agent with no secrets to redact and the default 256-byte excerpt cap.
pub(super) fn agent_with_tools(
    transport: Arc<dyn LlmTransport>,
    sink: Arc<dyn EventSink>,
    tools: Vec<Arc<dyn ToolHandler>>,
) -> LoopAgent {
    LoopAgent::new(LoopAgentConfig {
        transport,
        sink,
        redactor: Arc::new(Redactor::default()),
        body_excerpt_max_bytes: 256,
        tools,
    })
}

pub(crate) fn request() -> AgentRequest {
    AgentRequest {
        agent_name: "greeter".into(),
        initial_prompt: Arc::from("say hi"),
        history: Vec::new(),
        system: None,
        provider: Arc::from("openai"),
        model: Arc::from("gpt-5"),
        effort: None,
        policy: policy(),
        middleware: Arc::default(),
        allowed_tools: Vec::new(),
        depth: 0,
        parent_budget: None,
        ancestor_roots: Vec::new(),
        output_schema: None,
        endpoint: None,
        retry: RetryPolicy::default(),
        deadline: None,
        price: None,
        cancel: None,
        stream: None,
        workspace: None,
    }
}

/// Minimal `ToolHandler` that returns a canned output for any call. Used to
/// exercise the tool-dispatch path without real I/O.
pub(super) struct EchoTool {
    pub(super) effect: ToolEffect,
    pub(super) output: &'static str,
    pub(super) name: &'static str,
}

impl EchoTool {
    pub(super) fn new(effect: ToolEffect, output: &'static str) -> Self {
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
pub(super) struct DottedEchoTool;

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
pub(super) struct DottedMutationTool;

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
pub(super) struct AlwaysInvalid;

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

/// Transport stub that records each request's `max_tokens` field in declaration
/// order before returning the next scripted response. Used by regression tests
/// to assert the budget is decremented across iterations rather than re-sent at
/// its original value every turn.
pub(super) struct RecordingScriptedTransport {
    pub(super) responses: Mutex<VecDeque<LlmResponse>>,
    pub(super) max_tokens_seen: Mutex<Vec<Option<u32>>>,
    pub(super) messages_seen: Mutex<Vec<Vec<OrnoChatMessage>>>,
    pub(super) systems_seen: Mutex<Vec<Option<String>>>,
    pub(super) prompts_seen: Mutex<Vec<String>>,
    pub(super) tools_seen: Mutex<Vec<Vec<String>>>,
    effort_seen: Mutex<Vec<Option<Effort>>>,
    retry_seen: Mutex<Vec<RetryPolicy>>,
}

impl RecordingScriptedTransport {
    pub(super) fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            max_tokens_seen: Mutex::new(Vec::new()),
            messages_seen: Mutex::new(Vec::new()),
            systems_seen: Mutex::new(Vec::new()),
            prompts_seen: Mutex::new(Vec::new()),
            tools_seen: Mutex::new(Vec::new()),
            effort_seen: Mutex::new(Vec::new()),
            retry_seen: Mutex::new(Vec::new()),
        }
    }

    /// Names of the tools offered on each request.
    pub(super) fn tools_seen(&self) -> Vec<Vec<String>> {
        self.tools_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn prompts_seen(&self) -> Vec<String> {
        self.prompts_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn systems_seen(&self) -> Vec<Option<String>> {
        self.systems_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn max_tokens_seen(&self) -> Vec<Option<u32>> {
        self.max_tokens_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn messages_seen(&self) -> Vec<Vec<OrnoChatMessage>> {
        self.messages_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn effort_seen(&self) -> Vec<Option<Effort>> {
        self.effort_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }

    pub(super) fn retry_seen(&self) -> Vec<RetryPolicy> {
        self.retry_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .clone()
    }
}

#[async_trait]
impl LlmTransport for RecordingScriptedTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.max_tokens_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.max_tokens);
        self.effort_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.effort);
        self.retry_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.retry);
        self.systems_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.system.as_deref().map(str::to_string));
        self.prompts_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.prompt.to_string());
        self.tools_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push(req.tools.iter().map(|t| t.name.clone()).collect());
        self.messages_seen
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .push((*req.messages).clone());
        self.responses
            .lock()
            .expect("RecordingScriptedTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }
}

/// Long-output tool used by truncation regression tests. Returns a string of
/// `count` ASCII bytes so byte-length assertions on the truncated payload
/// remain trivial.
pub(super) struct LongOutputTool {
    pub(super) len: usize,
}

impl LongOutputTool {
    pub(super) fn new(len: usize) -> Self {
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
pub(super) struct QueuedOutputTool {
    outputs: Mutex<VecDeque<String>>,
}

impl QueuedOutputTool {
    pub(super) const NAME: &'static str = "QueuedOutputTool";

    pub(super) fn new(outputs: Vec<String>) -> Self {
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

/// Synthetic address used wherever a test needs personal data.
pub(super) const SYNTHETIC_EMAIL: &str = "jane.doe@example.test";

/// The summary's shape on the wire: no tools and no structured history.
/// The agents using `CapturingTransport` always offer a tool, so their turns never match.
fn looks_like_summary(req: &LlmRequest) -> bool {
    req.tools.is_empty() && req.messages.is_empty()
}

/// Keeps every request whole; `summary_overhead_bytes` inflates only the summary's estimate.
pub(super) struct CapturingTransport {
    responses: Mutex<VecDeque<LlmResponse>>,
    requests: Mutex<Vec<LlmRequest>>,
    summary_overhead_bytes: usize,
}

impl CapturingTransport {
    pub(super) fn new(responses: Vec<LlmResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            requests: Mutex::new(Vec::new()),
            summary_overhead_bytes: 0,
        }
    }

    pub(super) fn with_summary_overhead(mut self, bytes: usize) -> Self {
        self.summary_overhead_bytes = bytes;
        self
    }

    pub(super) fn requests(&self) -> Vec<LlmRequest> {
        self.requests
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .clone()
    }

    /// How many requests were sent, all of them tool-bearing turns.
    pub(super) fn turns_sent(&self) -> usize {
        let requests = self.requests();
        assert!(
            !requests.iter().any(looks_like_summary),
            "a summary request was sent"
        );
        requests.len()
    }

    pub(super) fn summary_request(&self) -> LlmRequest {
        let summaries: Vec<_> = self
            .requests()
            .into_iter()
            .filter(looks_like_summary)
            .collect();
        assert_eq!(summaries.len(), 1, "expected exactly one summary request");
        summaries.into_iter().next().expect("one summary")
    }

    pub(super) fn summary_prompt(&self) -> String {
        self.summary_request().prompt.to_string()
    }
}

#[async_trait]
impl LlmTransport for CapturingTransport {
    async fn complete(&self, req: LlmRequest) -> Result<LlmResponse, LlmError> {
        self.requests
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .push(req);
        self.responses
            .lock()
            .expect("CapturingTransport mutex poisoned")
            .pop_front()
            .ok_or_else(|| LlmError::Rejected("no more scripted responses".to_string()))
    }

    fn estimate_input_bytes(&self, req: &LlmRequest) -> usize {
        let overhead = if looks_like_summary(req) {
            self.summary_overhead_bytes
        } else {
            0
        };
        crate::middleware::budget::wire_input_bytes(req) + overhead
    }
}

pub(super) fn email_rule() -> Recognizer {
    Recognizer::Email {
        id: "synthetic_email".into(),
        action: PrivacyAction::Redact,
    }
}

pub(super) fn regex_rule(id: &str, pattern: &str) -> Recognizer {
    Recognizer::Regex {
        id: id.into(),
        action: PrivacyAction::Redact,
        pattern: pattern.into(),
    }
}

/// Built as a struct literal, the way an embedder can, without going through resolution.
pub(super) fn literal_pii(recognizers: Vec<Recognizer>) -> Arc<ResolvedMiddleware> {
    Arc::new(ResolvedMiddleware {
        pii: Some(PiiSettings {
            recognizers,
            ..PiiSettings::default()
        }),
        ..ResolvedMiddleware::default()
    })
}

/// Resolved through the declaration path a pipeline uses, so compilation happens where it would.
pub(super) fn resolved_pii(recognizers: &[Recognizer]) -> Arc<ResolvedMiddleware> {
    let config: MiddlewareConfig =
        serde_json::from_value(serde_json::json!({"pii": {"recognizers": recognizers}}))
            .expect("valid pii declaration");
    Arc::new(config.resolve(None))
}

/// Resolver that answers every hostname with one fixed public address,
/// so gate tests never touch real DNS.
#[derive(Debug)]
pub(super) struct FixedResolver(pub(super) std::net::IpAddr);

impl FixedResolver {
    pub(super) fn public() -> Arc<Self> {
        Arc::new(Self(std::net::IpAddr::from([93, 184, 216, 34])))
    }
}

#[async_trait]
impl HostResolver for FixedResolver {
    async fn resolve(&self, _host: &str) -> std::io::Result<Vec<std::net::IpAddr>> {
        Ok(vec![self.0])
    }
}

/// Response asking for one or more tool calls, each given as
/// `(call_id, tool name, args)`.
pub(super) fn tool_calls_response(calls: &[(&str, &str, serde_json::Value)]) -> LlmResponse {
    LlmResponse {
        finish_reason: Some("tool_calls".to_string()),
        tool_calls: calls
            .iter()
            .map(|(id, name, args)| crate::llm::OrnoChatToolCall {
                call_id: (*id).into(),
                fn_name: (*name).into(),
                fn_arguments: args.clone(),
            })
            .collect(),
        ..LlmResponse::default()
    }
}

pub(super) fn text_response(content: &str) -> LlmResponse {
    LlmResponse {
        content: content.into(),
        finish_reason: Some("stop".to_string()),
        ..LlmResponse::default()
    }
}

// U11 grouped repair 1 test region
/// Projects failed delegation events in sink order, checking the caller identity.
pub(crate) fn failed_descendant_lifecycle<'a>(
    events: &'a [crate::events::EventEnvelope],
    expected_run: &str,
    expected_node: &str,
) -> Vec<(&'static str, &'a str, usize)> {
    use crate::events::Event;

    let mut observed = Vec::new();
    for env in events {
        let (kind, run_id, node, agent, depth) = match &env.event {
            Event::SubagentStarted {
                run_id,
                parent_node_id,
                child_agent,
                depth,
            } => ("start", run_id, parent_node_id, child_agent, depth),
            Event::SubagentFailed {
                run_id,
                parent_node_id,
                child_agent,
                depth,
                ..
            } => ("failure", run_id, parent_node_id, child_agent, depth),
            Event::SubagentCompleted { child_agent, .. } => panic!("{child_agent} completed"),
            _ => continue,
        };
        assert_eq!(
            (run_id.as_str(), node.as_str()),
            (expected_run, expected_node)
        );
        observed.push((kind, agent.as_str(), *depth as usize));
    }
    observed
}

/// Checks exactly one reply per started model request at the expected caller.
pub(crate) fn assert_paired_agent_replies(
    events: &[crate::events::EventEnvelope],
    expected_run: &str,
    expected_node: &str,
    calls: usize,
) {
    use crate::events::Event;

    let llm: Vec<_> = events
        .iter()
        .filter_map(|env| {
            let (phase, run, node) = match &env.event {
                Event::LlmRequestStarted {
                    run_id, node_id, ..
                } => ("start", run_id, node_id),
                Event::LlmResponseReceived {
                    run_id, node_id, ..
                } => ("response", run_id, node_id),
                Event::LlmRequestFailed {
                    run_id, node_id, ..
                } => ("failure", run_id, node_id),
                _ => return None,
            };
            assert_eq!((run.as_str(), node.as_str()), (expected_run, expected_node));
            Some(phase)
        })
        .collect();
    assert_eq!(llm, ["start", "response"].repeat(calls));
}
// End U11 grouped repair 1 test region
