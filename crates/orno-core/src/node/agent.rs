//! Adapter between the `NodeExecutor` seam and the [`Agent`] seam.
//!
//! `AgentExecutor` translates `NodeRequest::Agent` into an `AgentRequest`,
//! delegates to an `Arc<dyn Agent>`, and packages the `AgentOutput` back
//! into `NodeResponse` JSON. All loop behavior — LLM dispatch, event
//! emission, policy checks — lives inside the injected `Agent` impl
//! (`LoopAgent` today).

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tracing::instrument;

use crate::agent::{Agent, AgentOutput, AgentRequest, LoopAgent, LoopAgentConfig};
use crate::error::{AgentError, NodeError};
use crate::events::EventSink;
use crate::llm::LlmTransport;
use crate::middleware::ResolvedMiddleware;

use super::{AgentNodeRequest, NodeExecutor, NodeRequest, NodeResponse};

pub struct AgentExecutor {
    agent: Arc<dyn Agent>,
    middleware: BTreeMap<String, Arc<ResolvedMiddleware>>,
}

impl AgentExecutor {
    /// Construct an adapter backed by a caller-supplied `Agent`. Primary
    /// construction point for embedders and tests that want to swap in
    /// a fake agent implementation.
    #[must_use]
    pub fn from_agent(agent: Arc<dyn Agent>) -> Self {
        Self {
            agent,
            middleware: BTreeMap::new(),
        }
    }

    /// Use the pipeline's resolved policies when constructing root agent requests.
    #[must_use]
    pub fn with_middleware(
        mut self,
        middleware: BTreeMap<String, Arc<ResolvedMiddleware>>,
    ) -> Self {
        self.middleware = middleware;
        self
    }

    /// Construct an adapter backed by a fresh [`LoopAgent`] built from
    /// the supplied [`LoopAgentConfig`]. The CLI hands transport, sink,
    /// redactor, body-excerpt cap, and the registered tool-handler
    /// set; the executor wires them into the default agent. The
    /// redactor is shared with the runner so secret values redact
    /// consistently across agent-emitted `LlmRequestStarted` excerpts
    /// and runner-emitted `NodeFailure` tails.
    #[must_use]
    pub fn new(config: LoopAgentConfig) -> Self {
        Self::from_agent(Arc::new(LoopAgent::new(config)))
    }

    /// Construct an adapter backed by a [`LoopAgent`] with the default
    /// body-excerpt cap. Mirrors `LoopAgent::with_defaults` so embedders
    /// that don't thread an `RunnerConfig` get the same truncation
    /// policy the CLI threads through.
    #[must_use]
    pub fn with_defaults(transport: Arc<dyn LlmTransport>, sink: Arc<dyn EventSink>) -> Self {
        Self::from_agent(Arc::new(LoopAgent::with_defaults(transport, sink)))
    }
}

#[async_trait]
impl NodeExecutor for AgentExecutor {
    #[instrument(
        skip(self, req),
        fields(node.id = %node_id, node.kind = "agent", pipeline.run_id = %run_id),
    )]
    async fn execute(
        &self,
        run_id: &str,
        node_id: &str,
        req: NodeRequest,
    ) -> Result<NodeResponse, NodeError> {
        let NodeRequest::Agent(agent_node) = req else {
            return Err(NodeError::Execution {
                id: node_id.to_string(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "AgentExecutor received non-agent NodeRequest",
                )
                .into(),
            });
        };
        let AgentNodeRequest {
            agent,
            initial_prompt,
            system,
            provider,
            model,
            effort,
            policy,
            allowed_tools,
            output_schema,
            endpoint,
            price,
            parent_budget,
        } = *agent_node;

        let agent_req = AgentRequest {
            middleware: self.middleware.get(&agent).cloned().unwrap_or_default(),
            agent_name: agent,
            initial_prompt: Arc::from(initial_prompt),
            system: system.map(Arc::from),
            provider: Arc::from(provider),
            model: Arc::from(model),
            effort,
            policy,
            allowed_tools,
            // Root agent calls always enter at depth 0. A
            // subagent tool call from depth N dispatches the child at
            // `N + 1`; see `LoopAgent::run` for the recursion gate.
            depth: 0,
            // A root call has no parent loop to charge; it charges the
            // run-level scope. Children get theirs from `SubagentHandler`.
            parent_budget,
            output_schema: output_schema.map(|schema| *schema),
            endpoint,
            price,
        };

        let output = self
            .agent
            .run(run_id, node_id, agent_req)
            .await
            .map_err(|err| agent_error_to_node(node_id, err))?;

        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: agent_output_to_json(&output),
        })
    }
}

/// The agent error stays reachable through the `source()` chain.
fn agent_error_to_node(id: &str, err: AgentError) -> NodeError {
    NodeError::Execution {
        id: id.to_string(),
        source: Box::new(err),
    }
}

/// Shape `AgentOutput` into the object the script receives as the agent
/// result. The wire shape carries `output` for the final LLM
/// text, `state` for the `SetState`-written object and `json` for the
/// validated `output_schema` answer. `state` and `json` are only present
/// when the agent produced them so other pipelines see no shape change.
/// `usage` is the last turn's; `total_usage` is the whole call including
/// subagents.
fn agent_output_to_json(out: &AgentOutput) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    obj.insert("output".to_string(), json!(out.content));
    if let Some(state) = &out.state {
        obj.insert("state".to_string(), state.clone());
    }
    if let Some(json) = &out.json {
        obj.insert("json".to_string(), json.clone());
    }
    obj.insert("finish_reason".to_string(), json!(out.finish_reason));
    obj.insert("usage".to_string(), json!(out.usage));
    obj.insert(
        "total_usage".to_string(),
        json!({ "input_tokens": out.input_tokens, "output_tokens": out.output_tokens }),
    );
    if let Some(cost) = out.total_cost_usd {
        obj.insert("cost_usd".to_string(), json!(cost));
    }
    serde_json::Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{Agent, AgentOutput, AgentRequest};
    use crate::error::AgentError;
    use crate::events::InMemorySink;
    use crate::llm::{DummyTransport, Usage};
    use crate::pipeline::{AgentPolicy, OnHistoryOverflow};

    /// Hand-rolled fake `Agent` for adapter tests. Returns a preset
    /// output or a preset error — enough to exercise the two adapter
    /// branches without pulling in a transport.
    struct FakeAgent {
        result: std::sync::Mutex<Option<Result<AgentOutput, AgentError>>>,
    }

    impl FakeAgent {
        fn ok(out: AgentOutput) -> Arc<Self> {
            Arc::new(Self {
                result: std::sync::Mutex::new(Some(Ok(out))),
            })
        }

        fn err(err: AgentError) -> Arc<Self> {
            Arc::new(Self {
                result: std::sync::Mutex::new(Some(Err(err))),
            })
        }
    }

    #[async_trait]
    impl Agent for FakeAgent {
        async fn run(
            &self,
            _run_id: &str,
            _node_id: &str,
            _req: AgentRequest,
        ) -> Result<AgentOutput, AgentError> {
            self.result
                .lock()
                .unwrap()
                .take()
                .expect("FakeAgent called more than once")
        }
    }

    fn policy() -> AgentPolicy {
        AgentPolicy {
            max_iterations: 1,
            max_total_tokens: 1000,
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
            max_message_history_bytes: None,
            on_history_overflow: OnHistoryOverflow::Truncate,
            unconfined_shell: false,
            sandbox: None,
        }
    }

    fn agent_node_request() -> NodeRequest {
        NodeRequest::Agent(Box::new(AgentNodeRequest {
            agent: "greeter".into(),
            initial_prompt: "say hi".into(),
            system: None,
            provider: "openai".into(),
            model: "gpt-5".into(),
            effort: None,
            policy: policy(),
            allowed_tools: Vec::new(),
            output_schema: None,
            endpoint: None,
            price: None,
            parent_budget: None,
        }))
    }

    #[tokio::test]
    async fn wraps_agent_output_into_node_response_json() {
        let fake = FakeAgent::ok(AgentOutput {
            content: "hello".into(),
            finish_reason: Some("stop".into()),
            usage: Some(Usage {
                prompt_tokens: 3,
                completion_tokens: 4,
                total_tokens: 7,
                cache_read_tokens: None,
            }),
            iterations: 0,
            total_tokens: 7,
            input_tokens: 3,
            output_tokens: 4,
            total_cost_usd: None,
            state: None,
            json: None,
        });
        let exec = AgentExecutor::from_agent(fake);

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward successful agent output");

        // The wire shape is `{output, state?, finish_reason, usage}`.
        // `state` is absent when the agent made no `SetState` calls
        // so pipelines that don't use the feature see no shape change.
        assert_eq!(resp.node_id, "n");
        assert_eq!(resp.output["output"], "hello");
        assert!(
            resp.output.get("state").is_none(),
            "state must be absent when AgentOutput.state is None: {:?}",
            resp.output,
        );
        assert_eq!(resp.output["finish_reason"], "stop");
        assert_eq!(resp.output["usage"]["total_tokens"], 7);
        assert_eq!(resp.output["total_usage"]["input_tokens"], 3);
        assert_eq!(resp.output["total_usage"]["output_tokens"], 4);
    }

    #[tokio::test]
    async fn wraps_state_when_set_state_was_called() {
        // Sibling of the baseline: when the agent wrote under `state.*`,
        // the adapter must surface that object on `NodeResponse.output`
        // so the script can read `state.key`.
        let fake = FakeAgent::ok(AgentOutput {
            content: "hello".into(),
            finish_reason: Some("stop".into()),
            usage: None,
            iterations: 0,
            total_tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            total_cost_usd: None,
            state: Some(json!({ "plan": { "status": "ready" }, "count": 3 })),
            json: None,
        });
        let exec = AgentExecutor::from_agent(fake);

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward output with state");

        assert_eq!(resp.output["output"], "hello");
        assert_eq!(resp.output["state"]["plan"]["status"], "ready");
        assert_eq!(resp.output["state"]["count"], 3);
    }

    #[tokio::test]
    async fn wraps_validated_json_next_to_output_text() {
        let answer = json!({ "verdict": "ok", "score": 3 });
        let fake = FakeAgent::ok(AgentOutput {
            content: answer.to_string(),
            finish_reason: Some("tool_calls".into()),
            usage: None,
            iterations: 0,
            total_tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            total_cost_usd: None,
            state: None,
            json: Some(answer.clone()),
        });
        let exec = AgentExecutor::from_agent(fake);

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward typed output");

        assert_eq!(resp.output["json"], answer);
        assert_eq!(resp.output["json"]["score"], 3);
        assert_eq!(resp.output["output"], answer.to_string());
    }

    #[tokio::test]
    async fn invalid_policy_error_surfaces_as_execution_with_source() {
        let fake = FakeAgent::err(AgentError::InvalidPolicy(
            "max_iterations must be >= 1".into(),
        ));
        let exec = AgentExecutor::from_agent(fake);

        let err = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect_err("InvalidPolicy must propagate as Execution");
        match err {
            NodeError::Execution { id, source } => {
                assert_eq!(id, "n");
                assert!(
                    source.to_string().contains("invalid agent policy"),
                    "expected AgentError display in source chain, got {source}",
                );
            },
            other => panic!("expected Execution, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn non_agent_request_rejected() {
        use crate::node::ShellNodeRequest;
        use std::collections::BTreeMap;
        let sink = Arc::new(InMemorySink::new());
        let exec = AgentExecutor::with_defaults(Arc::new(DummyTransport), sink);
        let req = NodeRequest::Shell(ShellNodeRequest {
            sandbox: None,
            cwd: None,
            command: "echo".into(),
            args: Vec::new(),
            stdin: None,
            env: BTreeMap::new(),
            timeout: None,
        });
        let err = exec
            .execute("run_test", "n", req)
            .await
            .expect_err("shell request must be rejected by AgentExecutor");
        match err {
            NodeError::Execution { id, .. } => assert_eq!(id, "n"),
            other => panic!("expected Execution, got {other:?}"),
        }
    }
}
