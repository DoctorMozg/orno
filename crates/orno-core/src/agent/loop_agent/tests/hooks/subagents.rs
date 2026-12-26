//! Hooks of subagents.

use super::*;

#[tokio::test]
async fn subagent_hooks_carry_depth() {
    let sink = Arc::new(InMemorySink::new());
    let transport = scripted(vec![
        tool_calls_response(&[("c1", "subagent_child", json!({"prompt": "do thing"}))]),
        text_response("child done"),
        text_response("all done"),
    ]);
    let hooks = Arc::new(RecordingHooks::default());
    let agent = hooked_subagents(
        transport,
        sink,
        hooks.clone(),
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, "all done");
    let observed: Vec<(Hook, String, u32)> = hooks
        .log()
        .into_iter()
        .map(|e| (e.seen.hook(), e.agent_name, e.depth))
        .collect();
    let at = |hook: Hook, agent: &str, depth: u32| (hook, agent.to_string(), depth);
    assert_eq!(
        observed,
        [
            at(Hook::BeforeLlmCall, "greeter", 0),
            at(Hook::BeforeDispatch, "greeter", 0),
            at(Hook::BeforeLlmCall, "child", 1),
            at(Hook::AfterResult, "greeter", 0),
            at(Hook::BeforeLlmCall, "greeter", 0),
        ],
    );
}

#[rstest]
#[case::child(1)]
#[case::grandchild(2)]
#[tokio::test]
async fn subagent_hook_abort_ends_the_root_run(#[case] depth: u32) {
    // The nth count is shared across depths, so nth == depth aborts the
    // first model call made at `depth`.
    let hooks = Arc::new(RecordingHooks::aborting_at(
        Hook::BeforeLlmCall,
        depth as usize,
    ));
    let mut child = child_agent_config();
    let mut children = Vec::new();
    let mut script = vec![tool_calls_response(&[
        ("c1", "subagent_child", json!({"prompt": "go"})),
        counted("c2"),
    ])];
    if depth == 2 {
        child.allowed_tools = vec!["subagent.grandchild".into()];
        child.policy.max_subagent_depth = 1;
        children.push(("grandchild", child_agent_config()));
        script.push(tool_calls_response(&[(
            "g1",
            "subagent_grandchild",
            json!({"prompt": "deeper"}),
        )]));
    }
    children.push(("child", child));
    script.push(text_response("never requested"));
    let transport = scripted(script);
    let sink = Arc::new(InMemorySink::new());
    let counting = Arc::new(CountingTool::default());
    let agent = hooked_subagents(
        transport.clone(),
        sink.clone(),
        hooks.clone(),
        children,
        vec![counting.clone()],
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = depth;
    req.allowed_tools = vec!["subagent.child".into(), "CountingTool".into()];

    let run = agent.run("run_test", "n", req).await;

    assert_aborted_by(&run.result, Hook::BeforeLlmCall);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1, c2".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
            format!("result c2: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(counting.calls(), 0, "c2 must never run");
    assert_eq!(
        transport.prompts_seen().len(),
        depth as usize,
        "no model call may follow the abort",
    );
    let observed: Vec<(Hook, u32)> = hooks
        .log()
        .into_iter()
        .map(|e| (e.seen.hook(), e.depth))
        .collect();
    let (llm, dispatch) = (Hook::BeforeLlmCall, Hook::BeforeDispatch);
    let expected: &[(Hook, u32)] = match depth {
        1 => &[(llm, 0), (dispatch, 0), (llm, 1)],
        2 => &[(llm, 0), (dispatch, 0), (llm, 1), (dispatch, 1), (llm, 2)],
        _ => unreachable!("no case for depth {depth}"),
    };
    assert_eq!(observed, expected);
    let events = sink.snapshot();
    let children = &["child", "grandchild"][..depth as usize];
    super::super::subagent::assert_failed_descendants(&events, children);
    super::super::subagent::assert_paired_replies(&events, children.len());
    let failures: Vec<&str> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::SubagentFailed { error, .. } => Some(error.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        failures.iter().all(|e| e.contains("before_llm_call")),
        "{failures:?}",
    );
}

/// A parent whose only call is the `child` subagent, with `hooks` shared by both loops.
fn gated_parent(
    transport: Arc<RecordingScriptedTransport>,
    hooks: Arc<GatedHooks>,
    sink: Arc<dyn EventSink>,
) -> (Arc<LoopAgent>, AgentRequest) {
    let agent = hooked_subagents(
        transport,
        sink,
        hooks,
        vec![("child", child_agent_config())],
        Vec::new(),
    );
    let mut req = request();
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 3;
    req.policy.max_subagent_depth = 1;
    req.allowed_tools = vec!["subagent.child".into()];
    (agent, req)
}

#[rstest]
#[case::cancel_while_pending(Settlement::CancelPending)]
#[case::allow_then_cancel(Settlement::AllowAndCancel)]
#[case::abort_then_cancel(Settlement::AbortAndCancel)]
#[tokio::test]
async fn child_hook_against_cancel_ends_cancelled(#[case] race: Settlement) {
    let transport = child_script();
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let (agent, req) = gated_parent(
        transport.clone(),
        hooks.clone(),
        Arc::new(InMemorySink::new()),
    );

    let run = hooks.run(agent, req, answer, race).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        transport.prompts_seen().len(),
        1,
        "only the parent's first turn may be sent",
    );
}

#[tokio::test]
async fn child_abort_reaches_root_as_hook_aborted() {
    let transport = child_script();
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let sink = Arc::new(InMemorySink::new());
    let (agent, mut req) = gated_parent(transport, hooks.clone(), sink.clone());
    // Held but never fired: the run must end on the abort alone.
    let (_handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let task = spawn_run(agent, req);
    hooks.wait_entered().await;

    answer
        .send(Err(HookAbort::new(ABORT_REASON)))
        .expect("the hook is waiting");
    let run = join(task).await;

    assert_aborted_by(&run.result, Hook::BeforeLlmCall);
    let events = sink.snapshot();
    super::super::subagent::assert_failed_descendants(&events, &["child"]);
    super::super::subagent::assert_paired_replies(&events, 1);
}

#[derive(Default)]
struct PausedSubagentFailure(Notify);

#[async_trait]
impl EventSink for PausedSubagentFailure {
    async fn record(&self, event: Event) {
        if let Event::SubagentFailed { error, .. } = event {
            assert!(
                error.contains(ABORT_REASON),
                "unexpected child error: {error}"
            );
            self.0.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

#[tokio::test]
async fn root_cancel_before_child_abort_reaches_dispatch() {
    let transport = child_script();
    let sink = Arc::new(PausedSubagentFailure::default());
    let (hooks, answer) = GatedHooks::gating(Hook::BeforeLlmCall, 1, 0);
    let (agent, mut req) = gated_parent(transport.clone(), hooks.clone(), sink.clone());
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);
    let task = spawn_run(agent, req);
    hooks.wait_entered().await;
    answer
        .send(Err(HookAbort::new(ABORT_REASON)))
        .expect("the hook is waiting");
    tokio::time::timeout(DEADLINE, sink.0.notified())
        .await
        .expect("the child abort must reach failure publication");
    handle.cancel();

    let run = join(task).await;

    Outcome::Cancelled.assert(&run.result);
    assert_eq!(
        turns(&run.transcript),
        [
            "user: say hi".to_string(),
            "calls: c1".to_string(),
            format!("result c1: {INTERRUPTED_TOOL_RESULT}"),
        ],
    );
    assert_eq!(transport.prompts_seen().len(), 1);
}
