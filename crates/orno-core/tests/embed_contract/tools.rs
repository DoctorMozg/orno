//! Tools added by an embedder.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use orno_core::agent::{AssistantTurn, HookAbort, HookContext, LoopHooks};
use orno_core::error::ToolError;
use orno_core::llm::{ImagePart, OrnoChatToolCall};
use orno_core::tool::{ToolEffect, ToolHandler, ToolInvocation, ToolOutput};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::*;

struct Ledger {
    paid_requests_left: AtomicU32,
    rows: Mutex<Vec<String>>,
    journal: Mutex<Vec<(OrnoChatToolCall, OrnoChatMessage)>>,
}

#[async_trait]
impl LoopHooks for Ledger {
    async fn before_llm_call(
        &self,
        ctx: &HookContext<'_>,
        kind: LlmCallKind,
    ) -> Result<(), HookAbort> {
        let label = if kind == LlmCallKind::Summary {
            "summary"
        } else {
            "turn"
        };
        self.paid_requests_left
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| HookAbort::new(format!("{} {label}: credit exhausted", ctx.agent_name)))
    }

    async fn before_dispatch(
        &self,
        ctx: &HookContext<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        let context = HookContext { ..*ctx };
        let turn = AssistantTurn { ..*turn };
        let mut rows = self.rows.lock().expect("ledger lock");
        for call in turn.calls {
            rows.push(format!(
                "{}#{} tool_use {} {}",
                context.node_id, context.iteration, call.call_id, call.fn_name
            ));
        }
        Ok(())
    }

    async fn after_result(
        &self,
        ctx: &HookContext<'_>,
        call: &OrnoChatToolCall,
        result: &OrnoChatMessage,
    ) -> Result<(), HookAbort> {
        if ctx.depth == 0 {
            self.journal
                .lock()
                .expect("ledger lock")
                .push((call.clone(), result.clone()));
        }
        Ok(())
    }
}

struct ApproveRender {
    approvals: mpsc::Sender<(String, oneshot::Sender<bool>)>,
}

fn queue_closed() -> ToolError {
    ToolError::Invocation {
        name: "approve_render".into(),
        source: std::io::Error::new(std::io::ErrorKind::BrokenPipe, "approval queue closed").into(),
    }
}

#[async_trait]
impl ToolHandler for ApproveRender {
    fn name(&self) -> &'static str {
        "approve_render"
    }

    fn description(&self) -> &'static str {
        "Ask a human to approve a render plan before any GPU time is spent."
    }

    fn schema(&self) -> Value {
        json!({"type":"object","properties":{"plan":{"type":"string"}},"required":["plan"]})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, args: Value) -> Result<String, ToolError> {
        let plan = args["plan"].as_str().unwrap_or_default().to_owned();
        let (answer_tx, answer_rx) = oneshot::channel();
        self.approvals
            .send((plan, answer_tx))
            .await
            .map_err(|_| queue_closed())?;
        let approved = answer_rx.await.map_err(|_| queue_closed())?;
        Ok(if approved {
            "approved"
        } else {
            "rejected: revise the plan"
        }
        .to_owned())
    }
}

struct Keyframe(ImagePart);

#[async_trait]
impl ToolHandler for Keyframe {
    fn name(&self) -> &'static str {
        "keyframe"
    }

    fn description(&self) -> &'static str {
        "Returns a storyboard image."
    }

    fn schema(&self) -> Value {
        json!({"type":"object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    async fn invoke(&self, _inv: ToolInvocation<'_>, _args: Value) -> Result<String, ToolError> {
        Ok("keyframe rendered".into())
    }

    async fn invoke_output(
        &self,
        _inv: ToolInvocation<'_>,
        _args: Value,
        model_cap: usize,
    ) -> Result<ToolOutput, ToolError> {
        assert_eq!(model_cap, 80);
        Ok(ToolOutput {
            text: "keyframe for shot 2".into(),
            images: vec![self.0.clone()],
        })
    }
}

fn assert_ledger_and_provider_history(
    ledger: &Ledger,
    transport: &FakeTransport,
    image: ImagePart,
) {
    assert_eq!(ledger.paid_requests_left.load(Ordering::SeqCst), 0);
    assert_eq!(
        *ledger.rows.lock().unwrap(),
        [
            "embedder#1#0 tool_use approval approve_render",
            "embedder#1#0 tool_use frame keyframe",
        ]
    );
    let journal = ledger.journal.lock().unwrap();
    let [(_, approved), (_, keyframe)] = journal.as_slice() else {
        panic!("both tools must reach the ledger");
    };
    assert!(
        matches!(approved, OrnoChatMessage::ToolResult { call_id, content, images }
        if call_id == "approval" && content == "approved" && images.is_empty())
    );
    assert!(
        matches!(keyframe, OrnoChatMessage::ToolResult { call_id, content, images }
        if call_id == "frame" && content == "keyframe for shot 2" && images == &[image])
    );
    let requests = transport.requests();
    let wire = serde_json::to_value(&*requests[1].messages).unwrap();
    for result in [approved, keyframe] {
        assert!(
            wire.as_array()
                .unwrap()
                .contains(&serde_json::to_value(result).unwrap())
        );
    }
}

#[tokio::test]
async fn u11_embedder_ledger_receives_text_and_image_tool_results() {
    let image = ImagePart::base64("image/png", "iVBORw0KGgo=").expect("image fixture");
    let (approvals, mut pending) = mpsc::channel(1);
    let ledger = Arc::new(Ledger {
        paid_requests_left: AtomicU32::new(2),
        rows: Mutex::default(),
        journal: Mutex::default(),
    });
    let transport = Arc::new(FakeTransport {
        requests: Mutex::default(),
        replies: Mutex::new(VecDeque::from([
            LlmResponse::tool_calls(vec![
                OrnoChatToolCall {
                    call_id: "approval".into(),
                    fn_name: "approve_render".into(),
                    fn_arguments: json!({"plan":"shot 2"}),
                },
                OrnoChatToolCall {
                    call_id: "frame".into(),
                    fn_name: "keyframe".into(),
                    fn_arguments: json!({}),
                },
            ]),
            LlmResponse::text("finished"),
        ])),
    });
    let agent = LoopAgent::new(LoopAgentConfig {
        transport: transport.clone(),
        sink: Arc::new(InMemorySink::new()),
        redactor: Arc::default(),
        body_excerpt_max_bytes: 256,
        tools: vec![
            Arc::new(ApproveRender { approvals }),
            Arc::new(Keyframe(image.clone())),
        ],
    })
    .with_hooks(ledger.clone());
    let mut req = request("Review the render", Arc::default());
    req.allowed_tools = vec!["approve_render".into(), "keyframe".into()];
    req.policy.max_tool_calls = 2;
    req.policy.max_tool_output_bytes = Some(80);

    let approve = async {
        let (plan, answer) = pending.recv().await.expect("approval reached the reviewer");
        assert_eq!(plan, "shot 2");
        answer.send(true).expect("tool still waits for approval");
    };
    let (run, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(agent.run("run_embed", "embedder#1", req), approve)
    })
    .await
    .expect("approval and run finish");

    assert_eq!(
        run.result.expect("embedded agent succeeds").content,
        "finished"
    );
    assert_ledger_and_provider_history(&ledger, &transport, image);
}
