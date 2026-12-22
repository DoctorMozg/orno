//! Adapter between the `NodeExecutor` seam and the [`Agent`] seam.
//!
//! `AgentExecutor` translates `NodeRequest::Agent` into an `AgentRequest`,
//! delegates to an `Arc<dyn Agent>`, and packages the `AgentOutput` back
//! into `NodeResponse` JSON. All loop behavior — LLM dispatch, event
//! emission, policy checks — lives inside the injected `Agent` impl
//! (`LoopAgent` today).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use serde_json::json;
use tracing::instrument;

#[cfg(test)]
use crate::agent::LoopAgent;
use crate::agent::{Agent, AgentOutput, AgentRequest};
use crate::error::{AgentError, NodeError};
#[cfg(test)]
use crate::events::EventSink;
#[cfg(test)]
use crate::llm::LlmTransport;
use crate::llm::OrnoChatMessage;
use crate::middleware::ResolvedMiddleware;
use crate::pipeline::RetryPolicy;

use super::{AgentNodeRequest, NodeExecutor, NodeRequest, NodeResponse};

pub struct AgentExecutor {
    agent: Arc<dyn Agent>,
    middleware: BTreeMap<String, Arc<ResolvedMiddleware>>,
    retry: BTreeMap<String, RetryPolicy>,
    run_deadline: Option<Instant>,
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
            retry: BTreeMap::new(),
            run_deadline: None,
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

    /// Use each agent's effective retry policy for its root calls; an agent
    /// missing from `retry` gets [`RetryPolicy::default`].
    #[must_use]
    pub fn with_retry(mut self, retry: BTreeMap<String, RetryPolicy>) -> Self {
        self.retry = retry;
        self
    }

    /// Cap every root call's LLM retry waits at the run's wall-clock end, besides
    /// the call's own timeout.
    #[must_use]
    pub fn with_run_deadline(mut self, deadline: Instant) -> Self {
        self.run_deadline = Some(deadline);
        self
    }

    /// Construct a test adapter with the default body-excerpt cap.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_defaults(
        transport: Arc<dyn LlmTransport>,
        sink: Arc<dyn EventSink>,
    ) -> Self {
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
            history,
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
            deadline,
            workspace,
            controls,
        } = *agent_node;

        let middleware = self.middleware.get(&agent).cloned().unwrap_or_default();
        let retry = self.retry.get(&agent).copied().unwrap_or_default();
        let agent_req = AgentRequest {
            middleware: Arc::clone(&middleware),
            agent_name: agent,
            initial_prompt: Arc::from(initial_prompt),
            history,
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
            ancestor_roots: Vec::new(),
            output_schema: output_schema.map(|schema| *schema),
            endpoint,
            retry,
            deadline: earliest(deadline, self.run_deadline),
            price,
            // Only SDK and embedder calls carry a cancel signal; JS script calls never do and
            // stop through SIGINT and per-call timeouts instead.
            cancel: controls.cancel,
            // A caller opts in because streaming uses a different transport path.
            stream: controls.stream,
            workspace,
        };

        let run = self.agent.run(run_id, node_id, agent_req).await;
        let output = run
            .result
            .map_err(|err| agent_error_to_node(node_id, err))?;

        Ok(NodeResponse {
            node_id: node_id.to_string(),
            output: agent_output_to_json(&output, &run.transcript, middleware.pii.is_some()),
        })
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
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
/// subagents, its total the weighted budget spend. `transcript` is always present.
/// The agent already zeroes cache counts under `pii`; `total_usage` then also drops their keys.
fn agent_output_to_json(
    out: &AgentOutput,
    transcript: &[OrnoChatMessage],
    pii: bool,
) -> serde_json::Value {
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
    let mut total = json!({
        "input_tokens": out.input_tokens,
        "output_tokens": out.output_tokens,
        "total_tokens": out.budget_tokens,
    });
    if !pii {
        total["cache_read_tokens"] = json!(out.cache_read_tokens);
        total["cache_write_tokens"] = json!(out.cache_write_tokens);
    }
    obj.insert("total_usage".to_string(), total);
    if let Some(effort) = &out.effort {
        obj.insert("effort".to_string(), json!(effort));
    }
    if let Some(cost) = out.total_cost_usd {
        obj.insert("cost_usd".to_string(), json!(cost));
    }
    obj.insert("transcript".to_string(), json!(transcript));
    serde_json::Value::Object(obj)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{Agent, AgentOutput, AgentRequest, AgentRun, CancelSignal, cancel_pair};
    use crate::error::AgentError;
    use crate::events::InMemorySink;
    use crate::llm::stream::tests::RecordingObserver;
    use crate::llm::{
        DummyTransport, Effort, EffortResolution, OrnoChatMessage, OrnoChatToolCall, Usage,
    };
    use crate::node::CallControls;
    use crate::pipeline::{AgentPolicy, OnHistoryOverflow};

    /// Hand-rolled fake `Agent` for adapter tests. Returns a preset
    /// output or a preset error — enough to exercise the two adapter
    /// branches without pulling in a transport.
    struct FakeAgent {
        result: std::sync::Mutex<Option<Result<AgentOutput, AgentError>>>,
        transcript: Vec<OrnoChatMessage>,
        /// The `history` of the request it was run with.
        seen_history: std::sync::Mutex<Option<Vec<OrnoChatMessage>>>,
        /// The `workspace` of each request it was run with.
        seen_workspace: std::sync::Mutex<Vec<Option<std::path::PathBuf>>>,
        /// Per request: `None` without a cancel signal, else whether it was already cancelled.
        seen_cancel: std::sync::Mutex<Vec<Option<bool>>>,
        seen_stream: std::sync::Mutex<Vec<bool>>,
    }

    impl FakeAgent {
        fn ok(out: AgentOutput) -> Arc<Self> {
            Self::with_transcript(out, Vec::new())
        }

        fn with_transcript(out: AgentOutput, transcript: Vec<OrnoChatMessage>) -> Arc<Self> {
            Arc::new(Self {
                result: std::sync::Mutex::new(Some(Ok(out))),
                transcript,
                seen_history: std::sync::Mutex::new(None),
                seen_workspace: std::sync::Mutex::new(Vec::new()),
                seen_cancel: std::sync::Mutex::new(Vec::new()),
                seen_stream: std::sync::Mutex::new(Vec::new()),
            })
        }

        fn err(err: AgentError) -> Arc<Self> {
            Arc::new(Self {
                result: std::sync::Mutex::new(Some(Err(err))),
                transcript: Vec::new(),
                seen_history: std::sync::Mutex::new(None),
                seen_workspace: std::sync::Mutex::new(Vec::new()),
                seen_cancel: std::sync::Mutex::new(Vec::new()),
                seen_stream: std::sync::Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl Agent for FakeAgent {
        async fn run(&self, _run_id: &str, _node_id: &str, req: AgentRequest) -> AgentRun {
            let result = self
                .result
                .lock()
                .unwrap()
                .take()
                .expect("FakeAgent called more than once");
            self.seen_workspace.lock().unwrap().push(req.workspace);
            self.seen_cancel
                .lock()
                .unwrap()
                .push(req.cancel.as_ref().map(CancelSignal::is_cancelled));
            self.seen_stream.lock().unwrap().push(req.stream.is_some());
            *self.seen_history.lock().unwrap() = Some(req.history);
            AgentRun {
                transcript: self.transcript.clone(),
                result,
            }
        }
    }

    fn text_output(content: &str) -> AgentOutput {
        AgentOutput {
            content: content.into(),
            finish_reason: Some("stop".into()),
            usage: None,
            iterations: 0,
            total_tokens: 0,
            budget_tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            effort: None,
            total_cost_usd: None,
            state: None,
            json: None,
        }
    }

    fn read_call(call_id: &str) -> OrnoChatToolCall {
        OrnoChatToolCall {
            call_id: call_id.into(),
            fn_name: "Read".into(),
            fn_arguments: json!({ "path": "a.txt" }),
        }
    }

    fn policy() -> AgentPolicy {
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

    fn agent_node_request() -> NodeRequest {
        NodeRequest::Agent(Box::new(AgentNodeRequest {
            agent: "greeter".into(),
            initial_prompt: "say hi".into(),
            history: Vec::new(),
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
            deadline: None,
            workspace: None,
            controls: CallControls::default(),
        }))
    }

    #[tokio::test]
    async fn wraps_agent_output_into_node_response_json() {
        let fake = FakeAgent::ok(AgentOutput {
            content: "hello".into(),
            finish_reason: Some("stop".into()),
            usage: Some(Usage {
                input_tokens: 3,
                output_tokens: 4,
                total_tokens: 7,
                ..Default::default()
            }),
            iterations: 0,
            total_tokens: 7,
            budget_tokens: 7,
            input_tokens: 3,
            output_tokens: 4,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            effort: None,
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

    fn cached_output() -> AgentOutput {
        AgentOutput {
            usage: Some(Usage {
                input_tokens: 100,
                output_tokens: 5,
                total_tokens: 105,
                cache_read_tokens: Some(30),
                cache_write_tokens: Some(20),
                ..Default::default()
            }),
            total_tokens: 105,
            budget_tokens: 105,
            input_tokens: 100,
            output_tokens: 5,
            cache_read_tokens: 30,
            cache_write_tokens: 20,
            effort: Some(EffortResolution {
                requested: Effort::XHigh,
                resolved: Some("high".into()),
            }),
            ..text_output("hello")
        }
    }

    #[tokio::test]
    async fn node_json_uses_d9_usage_names_and_full_totals() {
        let exec = AgentExecutor::from_agent(FakeAgent::ok(cached_output()));

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward successful agent output");

        let usage = &resp.output["usage"];
        assert_eq!(usage["input_tokens"], 100, "{usage}");
        assert_eq!(usage["output_tokens"], 5, "{usage}");
        assert!(usage.get("prompt_tokens").is_none(), "{usage}");
        assert!(usage.get("completion_tokens").is_none(), "{usage}");
        assert_eq!(
            resp.output["total_usage"],
            json!({
                "input_tokens": 100,
                "output_tokens": 5,
                "total_tokens": 105,
                "cache_read_tokens": 30,
                "cache_write_tokens": 20,
            })
        );
        assert_eq!(
            resp.output["effort"],
            json!({ "requested": "XHIGH", "resolved": "high" })
        );
        assert!(resp.output["total_usage"].get("effort").is_none());
    }

    #[tokio::test]
    async fn node_json_total_usage_reports_the_weighted_spend() {
        // 15k raw tokens with 9k cache reads at a tenth of the input price charge 6.9k.
        let exec = AgentExecutor::from_agent(FakeAgent::ok(AgentOutput {
            total_tokens: 15_000,
            budget_tokens: 6_900,
            input_tokens: 12_000,
            output_tokens: 3_000,
            cache_read_tokens: 9_000,
            ..text_output("hello")
        }));

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward successful agent output");

        let total = &resp.output["total_usage"];
        assert_eq!(total["total_tokens"], 6_900, "{total}");
        assert_eq!(total["input_tokens"], 12_000, "{total}");
        assert_eq!(total["output_tokens"], 3_000, "{total}");
    }

    #[tokio::test]
    async fn node_json_hides_cache_counts_under_pii() {
        let pii: ResolvedMiddleware = serde_json::from_value::<crate::middleware::MiddlewareConfig>(
            json!({ "pii": { "recognizers": [{ "kind": "email", "id": "contact", "action": "redact" }] } }),
        )
        .expect("middleware config")
        .resolve(None);
        let exec = AgentExecutor::from_agent(FakeAgent::ok(cached_output()))
            .with_middleware(BTreeMap::from([("greeter".to_string(), Arc::new(pii))]));

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward successful agent output");

        let total = &resp.output["total_usage"];
        assert_eq!(total["input_tokens"], 100, "{total}");
        assert_eq!(total["total_tokens"], 105, "{total}");
        assert!(total.get("cache_read_tokens").is_none(), "{total}");
        assert!(total.get("cache_write_tokens").is_none(), "{total}");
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
            budget_tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            effort: None,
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
            budget_tokens: 0,
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            effort: None,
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

    #[rstest::rstest]
    #[case::empty(Vec::new(), serde_json::Value::Null)]
    #[case::tool_turn(
        vec![
            OrnoChatMessage::user("say hi"),
            OrnoChatMessage::tool_calls(vec![read_call("c1")], Vec::new()),
            OrnoChatMessage::tool_result("c1", "file text"),
            OrnoChatMessage::assistant("hello"),
        ],
        json!({ "role": "user", "content": "say hi" }),
    )]
    #[tokio::test]
    async fn wraps_the_transcript_as_role_tagged_messages(
        #[case] transcript: Vec<OrnoChatMessage>,
        #[case] head: serde_json::Value,
    ) {
        let expected = serde_json::to_value(&transcript).expect("transcript serializes");
        let exec =
            AgentExecutor::from_agent(FakeAgent::with_transcript(text_output("hello"), transcript));

        let resp = exec
            .execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must forward the transcript");

        // Present on every success, empty or not, so scripts can always chain it.
        assert_eq!(resp.output["transcript"], expected);
        assert_eq!(resp.output["transcript"][0], head);
    }

    #[tokio::test]
    async fn passes_history_through_to_the_agent_request() {
        let history = vec![
            OrnoChatMessage::user("earlier"),
            OrnoChatMessage::tool_calls(vec![read_call("c1")], Vec::new()),
            OrnoChatMessage::tool_result("c1", "file text"),
            OrnoChatMessage::assistant("noted"),
        ];
        let expected = serde_json::to_value(&history).expect("history serializes");
        let fake = FakeAgent::ok(text_output("hello"));
        let exec = AgentExecutor::from_agent(fake.clone());
        let NodeRequest::Agent(node) = agent_node_request() else {
            unreachable!("agent_node_request builds an agent request");
        };
        let node = *node;
        let req = NodeRequest::Agent(Box::new(node.with_history(history)));

        exec.execute("run_test", "n", req)
            .await
            .expect("adapter must run the agent");

        let seen = fake
            .seen_history
            .lock()
            .unwrap()
            .take()
            .expect("the agent ran");
        assert_eq!(
            serde_json::to_value(&seen).expect("history serializes"),
            expected
        );
    }

    #[rstest::rstest]
    #[case::bound(Some("/wt/a"))]
    #[case::unbound(None)]
    #[tokio::test]
    async fn forwards_the_bound_workspace_to_the_agent_request(#[case] bound: Option<&str>) {
        let fake = FakeAgent::ok(text_output("hello"));
        let exec = AgentExecutor::from_agent(fake.clone());
        let NodeRequest::Agent(mut node) = agent_node_request() else {
            unreachable!("agent_node_request builds an agent request");
        };
        if let Some(dir) = bound {
            node.bind_workspace(std::path::Path::new(dir));
        }

        exec.execute("run_test", "n", NodeRequest::Agent(node))
            .await
            .expect("adapter must run the agent");

        let seen = fake.seen_workspace.lock().unwrap().clone();
        assert_eq!(seen, [bound.map(std::path::PathBuf::from)]);
    }

    #[tokio::test]
    async fn forwards_the_call_cancel_signal_to_the_agent_request() {
        let fake = FakeAgent::ok(text_output("hello"));
        let exec = AgentExecutor::from_agent(fake.clone());
        let NodeRequest::Agent(mut node) = agent_node_request() else {
            unreachable!("agent_node_request builds an agent request");
        };
        let (handle, signal) = cancel_pair();
        node.controls = CallControls {
            cancel: Some(signal),
            ..CallControls::default()
        };
        // Cancelled up front, so only the caller's own signal can read as cancelled.
        handle.cancel();

        exec.execute("run_test", "n", NodeRequest::Agent(node))
            .await
            .expect("adapter must run the agent");

        assert_eq!(*fake.seen_cancel.lock().unwrap(), [Some(true)]);
    }

    #[tokio::test]
    async fn a_call_without_controls_reaches_the_agent_without_a_cancel_signal() {
        let fake = FakeAgent::ok(text_output("hello"));
        let exec = AgentExecutor::from_agent(fake.clone());

        exec.execute("run_test", "n", agent_node_request())
            .await
            .expect("adapter must run the agent");

        assert_eq!(*fake.seen_cancel.lock().unwrap(), [None]);
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn only_calls_with_stream_controls_reach_the_agent_with_an_observer(
        #[case] stream: bool,
    ) {
        let fake = FakeAgent::ok(text_output("hello"));
        let exec = AgentExecutor::from_agent(fake.clone());
        let NodeRequest::Agent(mut node) = agent_node_request() else {
            unreachable!("agent_node_request builds an agent request");
        };
        if stream {
            node.controls.stream = Some(Arc::new(RecordingObserver::default()));
        }

        exec.execute("run_test", "n", NodeRequest::Agent(node))
            .await
            .expect("adapter must run the agent");

        assert_eq!(*fake.seen_stream.lock().unwrap(), [stream]);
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
