//! Cancellation and event order below a subagent.

use super::*;

#[derive(Clone, Copy, Debug)]
enum LeafCallbackEnd {
    /// The embedder cancels the root call and the hub retires the leaf's pending callback.
    Retired,
    /// The host goes away independently of whether the root is cancelled.
    HostGone,
    /// A Rust handler's own I/O fails.
    UnrelatedBrokenPipe,
}

/// `callback.lookup` that ends its pending host call as `end` says, all within the poll
/// that sent it, so the root's biased select has already polled its cancel signal.
struct EndingCallback {
    end: LeafCallbackEnd,
    root_cancel: Option<crate::agent::CancelHandle>,
    hub: Arc<crate::tool::CallbackHub>,
    handler: crate::tool::CallbackToolHandler,
}

#[async_trait::async_trait]
impl ToolHandler for EndingCallback {
    fn name(&self) -> &str {
        self.handler.name()
    }
    fn description(&self) -> &str {
        self.handler.description()
    }
    fn schema(&self) -> serde_json::Value {
        self.handler.schema()
    }
    fn effect(&self) -> crate::tool::ToolEffect {
        self.handler.effect()
    }
    async fn invoke(
        &self,
        inv: crate::tool::ToolInvocation<'_>,
        args: serde_json::Value,
    ) -> Result<String, crate::error::ToolError> {
        let node_id = inv.node_id;
        let mut callback = self.handler.invoke(inv, args);
        std::future::poll_fn(|cx| {
            assert!(
                callback.as_mut().poll(cx).is_pending(),
                "the leaf's callback must be waiting on the host"
            );
            if let Some(cancel) = &self.root_cancel {
                cancel.cancel();
            }
            match self.end {
                LeafCallbackEnd::Retired => self.hub.cancel_node(node_id),
                LeafCallbackEnd::HostGone => self.hub.close(),
                LeafCallbackEnd::UnrelatedBrokenPipe => {
                    return std::task::Poll::Ready(Err(crate::error::ToolError::Invocation {
                        name: self.name().into(),
                        source: Box::new(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "a Rust handler's own connection broke",
                        )),
                    }));
                },
            }
            let result = callback.as_mut().poll(cx);
            assert!(
                result.is_ready(),
                "the callback failure must settle without yielding"
            );
            result
        })
        .await
    }
}

/// A root on its only iteration delegates `hops` levels down; the leaf's next tool is a
/// host callback that ends as `end` says while the root's cancel signal fires.
#[rstest::rstest]
#[case::retired_in_a_child(LeafCallbackEnd::Retired, 1, true)]
#[case::retired_in_a_grandchild(LeafCallbackEnd::Retired, 2, true)]
#[case::host_gone_races_cancel(LeafCallbackEnd::HostGone, 1, true)]
#[case::unrelated_broken_pipe_races_cancel(LeafCallbackEnd::UnrelatedBrokenPipe, 1, true)]
#[case::host_gone_without_cancel(LeafCallbackEnd::HostGone, 1, false)]
#[case::unrelated_broken_pipe_without_cancel(LeafCallbackEnd::UnrelatedBrokenPipe, 1, false)]
#[tokio::test]
async fn retired_callback_below_a_subagent_cancels_the_root_on_its_final_iteration(
    #[case] end: LeafCallbackEnd,
    #[case] hops: usize,
    #[case] cancel_root: bool,
) {
    let names = &["mid", "leaf"][2 - hops..];
    let mut responses = vec![tool_calls_response(&[(
        "c0",
        &format!("subagent_{}", names[0]),
        serde_json::json!({"prompt": "go"}),
    )])];
    let mut children = Vec::new();
    for (level, name) in names.iter().enumerate() {
        let mut config = child_agent_config();
        // Every tool call is charged to each ancestor, so each level covers its whole subtree.
        config.policy.max_tool_calls = u32::try_from(names.len() - level).expect("short chain");
        let next = if let Some(next) = names.get(level + 1) {
            config.allowed_tools = vec![format!("subagent.{next}")];
            config.policy.max_subagent_depth = 1;
            format!("subagent_{next}")
        } else {
            config.allowed_tools = vec!["callback.lookup".into()];
            "callback_lookup".to_string()
        };
        responses.push(tool_calls_response(&[(
            "c1",
            &next,
            serde_json::json!({"prompt": "deeper", "q": "ada"}),
        )]));
        children.push((*name, config));
    }
    responses.push(text_response("never requested"));
    let transport = Arc::new(RecordingScriptedTransport::new(responses));
    let (root_cancel, signal) = crate::agent::cancel_pair();
    let (hub, mut host_calls) = crate::tool::CallbackHub::new();
    let spec = serde_json::from_value(serde_json::json!({
        "description": "Looks up a user.",
        "input_schema": {"type": "object"},
        "effect": "read_only"
    }))
    .expect("callback spec");
    let handler = crate::tool::CallbackToolHandler::new("lookup", &spec, Arc::clone(&hub));
    let sink = Arc::new(InMemorySink::new());
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        children,
        vec![Arc::new(EndingCallback {
            end,
            root_cancel: cancel_root.then_some(root_cancel),
            hub,
            handler,
        })],
    );
    let mut req = request();
    req.policy.max_iterations = 1;
    req.policy.max_tool_calls = 5;
    req.policy.max_subagent_depth = u32::try_from(hops).expect("short chain");
    req.allowed_tools = vec![format!("subagent.{}", names[0])];
    req.cancel = Some(signal);

    let run = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        agent.run("run_test", "n", req),
    )
    .await
    .expect("the leaf's callback must settle without a host reply");
    let err = run
        .result
        .expect_err("the root cannot finish once its leaf's callback ended");

    let sent = host_calls
        .try_recv()
        .expect("the leaf's callback reached the host");
    assert_eq!(sent.agent_node_id, "n");
    assert_eq!(
        transport.max_tokens_seen().len(),
        hops + 1,
        "no model turn may follow the leaf's callback",
    );
    if cancel_root {
        assert!(matches!(err, AgentError::Cancelled), "{err:?}");
    } else {
        assert!(
            matches!(err, AgentError::IterationLimitExceeded { max: 1 }),
            "{err:?}"
        );
    }
    let Some(OrnoChatMessage::ToolResult {
        call_id, content, ..
    }) = run.transcript.last()
    else {
        panic!("expected the root's tool result, got {:?}", run.transcript);
    };
    assert_eq!(call_id, "c0");
    match end {
        LeafCallbackEnd::Retired => {
            assert_eq!(content, INTERRUPTED_TOOL_RESULT);
            let events = sink.snapshot();
            assert_failed_descendants(&events, names);
            assert_paired_replies(&events, hops + 1);
        },
        LeafCallbackEnd::HostGone | LeafCallbackEnd::UnrelatedBrokenPipe => {
            assert!(
                content.starts_with("error: subagent `leaf` failed:"),
                "{content}"
            );
        },
    }
}

#[derive(Default)]
struct FeedbackGate {
    events: InMemorySink,
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
    parent_recorded: tokio::sync::Notify,
    leaf_recorded: tokio::sync::Notify,
}

impl FeedbackGate {
    async fn run_and_wait_for_feedback(
        &self,
        agent: &LoopAgent,
        req: crate::agent::AgentRequest,
    ) -> crate::agent::AgentRun {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let run = agent.run("run_test", "n", req);
            tokio::pin!(run);
            let already_settled = tokio::select! {
                output = &mut run => Some(output),
                () = self.reached.notified() => None,
            };
            self.release.notify_one();
            let run = if let Some(output) = already_settled {
                self.reached.notified().await;
                output
            } else {
                run.await
            };
            self.parent_recorded.notified().await;
            self.leaf_recorded.notified().await;
            run
        })
        .await
        .expect("the cancelled root and its paused feedback both settle")
    }
}

#[async_trait::async_trait]
impl EventSink for FeedbackGate {
    async fn record(&self, event: Event) {
        let leaf =
            matches!(&event, Event::SubagentFailed { child_agent, .. } if child_agent == "leaf");
        if leaf {
            self.reached.notify_one();
            self.release.notified().await;
        }
        let parent =
            matches!(&event, Event::ToolCallRecorded { call_id, .. } if call_id == "parent");
        self.events.record(event).await;
        if leaf {
            self.leaf_recorded.notify_one();
        }
        if parent {
            self.parent_recorded.notify_one();
        }
    }
}

#[tokio::test]
async fn repair2_completed_callback_feedback_follows_its_child_terminal_event() {
    use crate::tool::{CallbackHub, CallbackToolHandler};
    use serde_json::json;

    let sink = Arc::new(FeedbackGate::default());
    let (handle, signal) = crate::agent::cancel_pair();
    let (hub, mut host_calls) = CallbackHub::new();
    let callback = CallbackToolHandler::new(
        "lookup",
        &serde_json::from_value(json!({
            "description": "Looks up a fixture",
            "input_schema": {"type": "object"},
            "effect": "read_only"
        }))
        .expect("callback spec"),
        hub.clone(),
    );
    let callback = Arc::new(EndingCallback {
        end: LeafCallbackEnd::HostGone,
        root_cancel: Some(handle),
        hub,
        handler: callback,
    });
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_calls_response(&[("parent", "subagent_leaf", json!({"prompt":"go"}))]),
        tool_calls_response(&[("callback", "callback_lookup", json!({}))]),
    ]));
    let mut leaf = child_agent_config();
    leaf.allowed_tools = vec!["callback.lookup".into()];
    leaf.policy.max_tool_calls = 1;
    let agent = agent_with_subagents(
        transport.clone(),
        sink.clone(),
        vec![("leaf", leaf)],
        vec![callback],
    );
    let mut req = request();
    req.allowed_tools = vec!["subagent.leaf".into()];
    req.policy.max_subagent_depth = 1;
    req.policy.max_tool_calls = 2;
    req.policy.max_iterations = 2;
    req.cancel = Some(signal);

    let run = sink.run_and_wait_for_feedback(&agent, req).await;

    assert!(matches!(run.result, Err(AgentError::Cancelled)));
    assert_eq!(
        host_calls.try_recv().expect("callback sent").agent_node_id,
        "n"
    );
    assert_eq!(transport.prompts_seen().len(), 2);
    assert_completed_callback_feedback(&run.transcript, &sink);
}

fn assert_completed_callback_feedback(transcript: &[OrnoChatMessage], sink: &FeedbackGate) {
    let Some(OrnoChatMessage::ToolResult {
        call_id, content, ..
    }) = transcript.last()
    else {
        panic!("missing the completed feedback: {transcript:?}");
    };
    assert_eq!(call_id, "parent");
    assert!(
        content.starts_with("error: subagent `leaf` failed:"),
        "{content}"
    );
    let events = sink.events.snapshot();
    assert_failed_descendants(&events, &["leaf"]);
    assert_paired_replies(&events, 2);
    let terminal_order: Vec<_> = events
        .iter()
        .filter_map(|env| match &env.event {
            Event::SubagentFailed { child_agent, .. } if child_agent == "leaf" => {
                Some("leaf failed")
            },
            Event::ToolCallRecorded {
                call_id,
                output_excerpt,
                ..
            } if call_id == "parent" => {
                assert_eq!(output_excerpt, content);
                Some("parent feedback")
            },
            _ => None,
        })
        .collect();
    assert_eq!(terminal_order, ["leaf failed", "parent feedback"]);
}
