//! A cancellation that races a delegation.

use super::*;
use crate::agent::{AgentRequest, CancelSignal, LlmCallKind};
use crate::events::EventSink;
use crate::tool::SubagentHandler;
use std::task::Poll;

#[derive(Default)]
struct PendingChild {
    entered: Notify,
    dropped: AtomicBool,
    cancel: Mutex<Option<CancelSignal>>,
}

#[async_trait]
impl Agent for PendingChild {
    async fn run(&self, _run_id: &str, _node_id: &str, req: AgentRequest) -> AgentRun {
        assert_eq!((req.agent_name.as_str(), req.depth), ("leaf", 1));
        let cancel = req
            .cancel
            .expect("the child receives a cancellation signal");
        assert!(
            !cancel.is_cancelled(),
            "the child enters before cancellation"
        );
        *self.cancel.lock().unwrap() = Some(cancel);
        let _drop = DropFlag(&self.dropped);
        self.entered.notify_one();
        std::future::pending().await
    }
}

fn delegation(tool: &str) -> LlmResponse {
    tool_calls_response(&[(tool, tool, json!({"prompt": "delegate"}))])
}

fn delegates_to(child: &str, depth: u32) -> AgentRequest {
    let mut req = request();
    req.allowed_tools = vec![format!("subagent.{child}")];
    req.policy.max_subagent_depth = depth;
    req.policy.max_tool_calls = depth;
    req.policy.max_iterations = 2;
    req
}

fn leaf_handler(leaf: &Arc<dyn Agent>, sink: Arc<dyn EventSink>) -> Arc<dyn ToolHandler> {
    Arc::new(SubagentHandler::new(
        "subagent.leaf".into(),
        "leaf".into(),
        child_agent_config(),
        Arc::downgrade(leaf),
        sink,
    ))
}

#[tokio::test]
async fn repair_u11_cancels_root_even_when_embedder_child_never_completes() {
    let child = Arc::new(PendingChild::default());
    let child_agent: Arc<dyn Agent> = child.clone();
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![delegation(
        "subagent_leaf",
    )]));
    let root = agent_with_tools(
        transport,
        sink.clone(),
        vec![leaf_handler(&child_agent, sink.clone())],
    );
    let mut req = delegates_to("leaf", 1);
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);

    let run = cancel_once_started(root.run("run_test", "n", req), &child.entered, handle).await;

    assert_cancelled(&run.result);
    let cancel = child
        .cancel
        .lock()
        .unwrap()
        .take()
        .expect("the child captured its cancellation signal");
    assert!(
        cancel.is_cancelled(),
        "root cancellation reaches the child's signal"
    );
    assert!(
        child.dropped.load(Ordering::SeqCst),
        "the child future was dropped"
    );
    let events = sink.snapshot();
    super::super::subagent::assert_failed_descendants(&events, &["leaf"]);
    super::super::subagent::assert_paired_replies(&events, 1);
}

#[derive(Clone, Copy, Debug, Default)]
enum LeafTerminal {
    Llm,
    #[default]
    Subagent,
}

#[derive(Default)]
struct PausedLeafFailure {
    pause_at: LeafTerminal,
    memory: InMemorySink,
    entered: Notify,
    release: Notify,
    leaf_published: Notify,
    middle_published: Notify,
}

#[async_trait]
impl EventSink for PausedLeafFailure {
    async fn record(&self, event: Event) {
        let leaf_failure = matches!(&event, Event::SubagentFailed { child_agent, .. }
            if child_agent == "leaf");
        let gated = match self.pause_at {
            LeafTerminal::Llm => matches!(&event, Event::LlmRequestFailed { model, .. }
                if model == "fixture-leaf"),
            LeafTerminal::Subagent => leaf_failure,
        };
        if gated {
            self.entered.notify_one();
            self.release.notified().await;
        }
        let middle_failure = matches!(&event, Event::SubagentFailed { child_agent, .. }
            if child_agent == "middle");
        self.memory.record(event).await;
        if leaf_failure {
            self.leaf_published.notify_one();
        }
        if middle_failure {
            self.middle_published.notify_one();
        }
    }
}

#[rstest]
#[case::llm_failure(LeafTerminal::Llm)]
#[case::subagent_failure(LeafTerminal::Subagent)]
#[tokio::test]
async fn repair_u11_root_cancels_before_resuming_paused_child_terminal(
    #[case] pause_at: LeafTerminal,
) {
    let sink = Arc::new(PausedLeafFailure {
        pause_at,
        ..PausedLeafFailure::default()
    });
    let transport = Arc::new(ParkedDescendantTransport {
        ancestors: RecordingScriptedTransport::new(vec![delegation("subagent_leaf")]),
        entered: Notify::new(),
        dropped: AtomicBool::new(false),
    });
    let mut leaf = child_agent_config();
    leaf.system = Some("parked leaf".into());
    leaf.model = "fixture-leaf".into();
    let root = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("leaf", leaf)],
        vec![],
    );
    let mut req = delegates_to("leaf", 1);
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);

    // The root must return while the sink is still unable to publish the terminal event.
    let run = cancel_once_started(root.run("run_test", "n", req), &transport.entered, handle).await;
    assert_cancelled(&run.result);
    tokio::time::timeout(DEADLINE, sink.entered.notified())
        .await
        .expect("the child terminal event reaches the paused sink");
    assert!(transport.dropped.load(Ordering::SeqCst));
    assert!(
        sink.memory
            .snapshot()
            .iter()
            .all(|e| !matches!(e.event, Event::SubagentFailed { .. })),
        "the sink is still holding up the leaf failure",
    );

    sink.release.notify_one();
    tokio::time::timeout(DEADLINE, sink.leaf_published.notified())
        .await
        .expect("the resumed sink receives the leaf failure");

    let events = sink.memory.snapshot();
    super::super::subagent::assert_failed_descendants(&events, &["leaf"]);
    let lifecycle: Vec<_> = events
        .iter()
        .filter_map(|entry| match &entry.event {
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
                    "root start"
                })
            },
            Event::LlmResponseReceived {
                run_id, node_id, ..
            } => {
                assert_eq!((run_id.as_str(), node_id.as_str()), ("run_test", "n"));
                Some("response")
            },
            Event::LlmRequestFailed {
                run_id,
                node_id,
                model,
                failure,
                ..
            } => {
                assert_eq!(
                    (run_id.as_str(), node_id.as_str(), model.as_str()),
                    ("run_test", "n", "fixture-leaf"),
                );
                assert!(
                    matches!(failure, LlmFailure::Other { message } if message.contains("cancel"))
                );
                Some("leaf LLM failure")
            },
            Event::SubagentStarted { .. } => Some("leaf entered"),
            Event::SubagentFailed { .. } => Some("leaf agent failure"),
            _ => None,
        })
        .collect();
    assert_eq!(
        lifecycle,
        [
            "root start",
            "response",
            "leaf entered",
            "leaf start",
            "leaf LLM failure",
            "leaf agent failure"
        ]
    );
}

struct AbortLeafResponse;

#[async_trait]
impl LoopHooks for AbortLeafResponse {
    async fn after_llm_call(
        &self,
        _ctx: &HookContext<'_>,
        _kind: LlmCallKind,
        _response: &LlmResponse,
    ) -> Result<(), HookAbort> {
        Err(HookAbort::new("fixture leaf abort"))
    }
}

#[tokio::test]
async fn repair_u11_publishes_resumed_leaf_failure_before_parent_failure() {
    let sink = Arc::new(PausedLeafFailure::default());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        delegation("subagent_middle"),
        delegation("subagent_leaf"),
        text_response("leaf answered"),
    ]));
    let leaf: Arc<dyn Agent> = Arc::new(
        agent_with_tools(transport.clone(), sink.clone(), vec![])
            .with_hooks(Arc::new(AbortLeafResponse)),
    );
    let mut middle = child_agent_config();
    let child_request = delegates_to("leaf", 1);
    middle.allowed_tools = child_request.allowed_tools;
    middle.policy = child_request.policy;
    let root = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("middle", middle)],
        vec![leaf_handler(&leaf, sink.clone())],
    );
    let mut req = delegates_to("middle", 2);
    let (handle, signal) = cancel_pair();
    req.cancel = Some(signal);

    let run = tokio::time::timeout(DEADLINE, async {
        let run = root.run("run_test", "n", req);
        tokio::pin!(run);
        tokio::select! {
            output = &mut run => panic!("root ended before leaf publication parked: {output:?}"),
            () = sink.entered.notified() => {},
        }
        handle.cancel();
        // Drive the root through the cancellation before the sink can publish the leaf.
        let settled = std::future::poll_fn(|cx| {
            Poll::Ready(match run.as_mut().poll(cx) {
                Poll::Ready(output) => Some(output),
                Poll::Pending => None,
            })
        })
        .await;
        sink.release.notify_one();
        let output = match settled {
            Some(output) => output,
            None => run.await,
        };
        sink.leaf_published.notified().await;
        sink.middle_published.notified().await;
        output
    })
    .await
    .expect("the cancelled root and resumed sink both settle");

    assert_cancelled(&run.result);
    assert_eq!(transport.prompts_seen().len(), 3);
    let events = sink.memory.snapshot();
    assert!(events.iter().any(|entry| matches!(
        &entry.event,
        Event::SubagentFailed { child_agent, error, .. }
            if child_agent == "leaf" && error.contains("fixture leaf abort")
    )));
    super::super::subagent::assert_failed_descendants(&events, &["middle", "leaf"]);
    super::super::subagent::assert_paired_replies(&events, 3);
}
