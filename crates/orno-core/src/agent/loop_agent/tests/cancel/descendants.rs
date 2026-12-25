//! Cancelling an agent with running subagents.

use super::*;

#[tokio::test]
async fn cancel_during_subagent_drops_child() {
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "go"}))]),
        tool_calls_response(&[("g1", "ParkedTool", json!({}))]),
        text_response("never requested"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let parked = Arc::new(ParkedTool::default());
    let mut child = child_agent_config();
    child.allowed_tools = vec!["ParkedTool".into()];
    child.policy.max_tool_calls = 1;
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("child", child)],
        vec![parked.clone()],
    );
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.policy.max_iterations = 2;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    req.cancel = Some(signal);

    let run = cancel_once_started(agent.run("run_test", "n", req), &parked.started, handle).await;

    assert_cancelled(&run.result);
    assert!(
        parked.was_dropped(),
        "the child's parked tool must be dropped"
    );
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            interrupted("c1")
        ],
    );
    assert_eq!(
        transport.prompts_seen().len(),
        2,
        "no model call may follow the cancel"
    );
    assert!(
        !sink
            .snapshot()
            .iter()
            .any(|env| matches!(env.event, Event::SubagentCompleted { .. })),
        "the dropped child must not complete",
    );
}

#[rstest]
#[case::child(&["leaf"])]
#[case::grandchild(&["middle", "leaf"])]
#[tokio::test]
async fn u11_cancel_pairs_every_started_descendant_and_llm_request(#[case] names: &[&'static str]) {
    let mut responses = Vec::new();
    let mut children = Vec::new();
    for (i, name) in names.iter().enumerate() {
        responses.push(tool_calls_response(&[(
            &format!("delegate-{i}"),
            &format!("subagent_{name}"),
            json!({"prompt":"go"}),
        )]));
        let mut config = child_agent_config();
        if let Some(next) = names.get(i + 1) {
            config.allowed_tools = vec![format!("subagent.{next}")];
            config.policy.max_subagent_depth = 1;
            config.policy.max_tool_calls = 1;
        } else {
            config.system = Some("parked leaf".into());
            config.model = "fixture-leaf".into();
        }
        children.push((*name, config));
    }
    let transport = Arc::new(ParkedDescendantTransport {
        ancestors: RecordingScriptedTransport::new(responses),
        entered: Notify::new(),
        dropped: AtomicBool::new(false),
    });
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(transport.clone(), sink.clone(), children, vec![]);
    let (handle, signal) = cancel_pair();
    let mut req = request();
    req.allowed_tools = vec![format!("subagent.{}", names[0])];
    req.policy.max_subagent_depth = u32::try_from(names.len()).expect("short fixture");
    req.policy.max_tool_calls = 3;
    req.policy.max_iterations = 2;
    req.cancel = Some(signal);

    let run =
        cancel_once_started(agent.run("run_test", "n", req), &transport.entered, handle).await;

    assert_cancelled(&run.result);
    assert!(transport.dropped.load(Ordering::SeqCst));
    let events = sink.snapshot();
    super::super::subagent::assert_failed_descendants(&events, names);
    let llm: Vec<_> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::LlmRequestStarted {
                run_id,
                node_id,
                model,
                ..
            } => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "n"));
                Some(if model == "fixture-leaf" {
                    "leaf start"
                } else {
                    "start"
                })
            },
            Event::LlmResponseReceived { .. } => Some("response"),
            Event::LlmRequestFailed {
                run_id,
                node_id,
                model,
                failure,
                ..
            } => {
                assert_eq!(
                    (run_id.as_str(), node_id.as_str(), model.as_str()),
                    ("run_test", "n", "fixture-leaf")
                );
                assert!(
                    matches!(failure, LlmFailure::Other { message } if message.contains("cancel"))
                );
                Some("leaf failure")
            },
            _ => None,
        })
        .collect();
    let mut expected = ["start", "response"].repeat(names.len());
    expected.extend(["leaf start", "leaf failure"]);
    assert_eq!(llm, expected);
}

#[derive(Debug, Default)]
struct DelegatePolicyGate {
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl crate::tool::net_guard::HostResolver for DelegatePolicyGate {
    async fn resolve(&self, host: &str) -> std::io::Result<Vec<std::net::IpAddr>> {
        assert_eq!(host, "delegate.test");
        self.entered.notify_one();
        self.release.notified().await;
        Ok(vec![[93, 184, 216, 34].into()])
    }
}

#[derive(Default)]
struct PolicyGatedDelegate(AtomicUsize);

#[async_trait]
impl ToolHandler for PolicyGatedDelegate {
    fn name(&self) -> &str {
        "Delegate"
    }

    fn description(&self) -> &str {
        "Delegate after an argument policy check."
    }

    fn schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Network
    }

    fn delegated_agent(&self) -> Option<&str> {
        Some("fixture")
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok("delegate entered".into())
    }
}

#[tokio::test]
async fn repair2_cancelled_policy_check_does_not_enter_the_delegate() {
    let gate = Arc::new(DelegatePolicyGate::default());
    let delegate = Arc::new(PolicyGatedDelegate::default());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![tool_calls_response(
        &[("call", "Delegate", json!({"url": "https://delegate.test"}))],
    )]));
    let mut req = request();
    req.policy.max_tool_calls = 1;
    req.policy.max_subagent_depth = 1;
    req.policy.allow_network = true;
    req.policy.allowed_domains = vec!["delegate.test".into()];
    req.allowed_tools = vec!["Delegate".into()];
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let agent = agent_with_tools(
        transport.clone(),
        Arc::new(InMemorySink::new()),
        vec![delegate.clone()],
    )
    .with_resolver(gate.clone());

    let run = tokio::time::timeout(DEADLINE, async {
        let execution = agent.run("run_test", "n", req);
        tokio::pin!(execution);
        tokio::select! {
            output = &mut execution => panic!("delegate policy never parked: {output:?}"),
            () = gate.entered.notified() => {},
        }
        handle.cancel();
        gate.release.notify_one();
        execution.await
    })
    .await
    .expect("root cancellation settles");
    assert_cancelled(&run.result);
    assert_eq!(delegate.0.load(Ordering::SeqCst), 0);
    assert_eq!(transport.prompts_seen().len(), 1);
}
