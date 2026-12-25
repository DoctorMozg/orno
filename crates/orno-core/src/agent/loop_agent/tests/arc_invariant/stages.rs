//! What a middleware stage may change.

use super::*;

struct EditHistory(fn(&mut Vec<OrnoChatMessage>));

#[async_trait]
impl MiddlewareStage for EditHistory {
    fn name(&self) -> &'static str {
        "history_editor"
    }

    async fn on_request(&self, stage: StageRequest<'_>) -> StageOutcome {
        (self.0)(Arc::make_mut(&mut stage.request.messages));
        StageOutcome::Continue
    }
}

fn edit_assistant_text(messages: &mut [OrnoChatMessage]) {
    let OrnoChatMessage::Assistant { content, .. } = &mut messages[1] else {
        panic!("fixture must have an assistant turn");
    };
    content.push_str(" edited");
}

fn edit_seeded_reasoning(
    messages: &mut [OrnoChatMessage],
    edit: impl FnOnce(&mut Vec<ReasoningPart>),
) {
    let OrnoChatMessage::Assistant { reasoning, .. } = &mut messages[1] else {
        panic!("fixture must have reasoning");
    };
    edit(reasoning);
}

#[rstest::rstest]
#[case::prose(|messages: &mut Vec<OrnoChatMessage>| edit_assistant_text(messages))]
#[case::remove(|messages: &mut Vec<OrnoChatMessage>| { messages.remove(1); })]
#[case::reorder(|messages: &mut Vec<OrnoChatMessage>| messages.swap(0, 2))]
#[case::insert(|messages: &mut Vec<OrnoChatMessage>| messages.insert(1, OrnoChatMessage::user("workflow note")))]
#[case::prose_and_append(|messages: &mut Vec<OrnoChatMessage>| {
    edit_assistant_text(messages);
    messages.push(OrnoChatMessage::user("workflow note"));
})]
#[case::image(|messages: &mut Vec<OrnoChatMessage>| messages.push(OrnoChatMessage::User {
    content: "image".into(),
    images: vec![ImagePart { media_type: "image/png".into(), data: "cG5n".into() }],
}))]
#[case::reasoning(|messages: &mut Vec<OrnoChatMessage>| messages.push(OrnoChatMessage::Assistant {
    content: "note".into(),
    reasoning: vec![ReasoningPart::Text { text: "edited".into() }],
    raw: Vec::new(),
}))]
#[case::raw(|messages: &mut Vec<OrnoChatMessage>| messages.push(OrnoChatMessage::Assistant {
    content: "note".into(),
    reasoning: Vec::new(),
    raw: vec![RawBlock { provider: "anthropic".into(), model: "test".into(), data: serde_json::json!({"type": "search"}) }],
}))]
#[case::calls(|messages: &mut Vec<OrnoChatMessage>| messages.push(OrnoChatMessage::tool_calls(echo_turns()[0].tool_calls.clone(), Vec::new())))]
#[case::result(|messages: &mut Vec<OrnoChatMessage>| messages.push(OrnoChatMessage::tool_result("c1", "note")))]
#[case::edited_signed(|messages: &mut Vec<OrnoChatMessage>| edit_seeded_reasoning(messages, |reasoning| {
    reasoning[1] = ReasoningPart::Text { text: "new thought".into() };
}))]
#[tokio::test]
async fn request_stages_cannot_change_the_history_or_append_non_user_text(
    #[case] edit: fn(&mut Vec<OrnoChatMessage>),
) {
    let transport = Arc::new(CapturingTransport::new(vec![text_response("done")]));
    let mut req = request();
    req.history = vec![
        OrnoChatMessage::user("seed"),
        OrnoChatMessage::Assistant {
            content: "original prose".into(),
            reasoning: vec![
                ReasoningPart::Signature {
                    signature: "provider signature".into(),
                },
                ReasoningPart::Text {
                    text: "provider thought".into(),
                },
            ],
            raw: Vec::new(),
        },
    ];

    let run = echo_agent(transport.clone())
        .with_middleware_stage(Arc::new(EditHistory(edit)))
        .run("run_test", "n", req)
        .await;

    assert!(
        matches!(&run.result, Err(AgentError::HookAborted { hook, .. })
        if hook == "middleware.request"),
        "{:?}",
        run.result
    );
    assert!(transport.requests().is_empty());
}

struct EditReply(fn(&mut LlmResponse));

#[async_trait]
impl MiddlewareStage for EditReply {
    fn name(&self) -> &'static str {
        "reply_editor"
    }

    async fn on_response(&self, stage: StageResponse<'_>) -> StageOutcome {
        if !stage.response.tool_calls.is_empty() {
            (self.0)(stage.response);
        }
        StageOutcome::Continue
    }
}

#[derive(Default)]
struct DispatchProbe(Mutex<Vec<String>>);

#[async_trait]
impl LoopHooks for DispatchProbe {
    async fn before_dispatch(
        &self,
        _ctx: &HookContext<'_>,
        turn: &AssistantTurn<'_>,
    ) -> Result<(), HookAbort> {
        self.0.lock().unwrap().push(turn.content.into());
        Ok(())
    }
}

const REPLY_DRAFT: &str = "draft before running EchoTool";

#[rstest::rstest]
#[case::reasoning(|reply: &mut LlmResponse| reply.reasoning.push(ReasoningPart::Text { text: "rewritten".into() }))]
#[case::tool_argument(|reply: &mut LlmResponse| reply.tool_calls[0].fn_arguments = serde_json::json!({"changed": true}))]
#[case::reported_usage(|reply: &mut LlmResponse| reply.reported_usage = Some(ReportedUsage { output_tokens: Some(42), ..ReportedUsage::default() }))]
#[case::finish_reason(|reply: &mut LlmResponse| reply.finish_reason = Some("edited".into()))]
#[tokio::test]
async fn reply_stages_cannot_change_provider_fields(#[case] edit: fn(&mut LlmResponse)) {
    let mut first = echo_turns().remove(0);
    first.content = REPLY_DRAFT.into();
    let transport = Arc::new(CapturingTransport::new(vec![first, text_response("done")]));
    let sink = Arc::new(InMemorySink::new());
    let hooks = Arc::new(DispatchProbe::default());
    let run = crate::test_support::agent::agent_with_tools(
        transport.clone(),
        sink.clone(),
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"))],
    )
    .with_hooks(hooks.clone())
    .with_middleware_stage(Arc::new(EditReply(edit)))
    .run("run_test", "n", echo_request(None))
    .await;

    let err = run.result.expect_err("only reply text can change");
    assert!(
        matches!(&err, AgentError::HookAborted { hook, .. }
        if hook == "middleware.response"),
        "{err:?}"
    );
    assert!(!err.to_string().contains(REPLY_DRAFT));
    assert!(!format!("{:?}", run.transcript).contains(REPLY_DRAFT));
    assert_eq!(run.transcript, [OrnoChatMessage::user("say hi")]);
    assert!(hooks.0.lock().unwrap().is_empty());
    assert_eq!(transport.requests().len(), 1);
    let events: Vec<_> = sink
        .snapshot()
        .into_iter()
        .map(|envelope| envelope.event)
        .collect();
    let paired: Vec<_> = events
        .iter()
        .filter(|e| {
            matches!(
                e,
                Event::LlmRequestStarted { .. }
                    | Event::LlmResponseReceived { .. }
                    | Event::LlmRequestFailed { .. }
            )
        })
        .collect();
    assert!(
        matches!(paired.as_slice(), [
        Event::LlmRequestStarted { .. }, Event::LlmResponseReceived { content_excerpt, .. }
    ] if content_excerpt == REPLY_DRAFT),
        "{paired:?}"
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, Event::ToolCallRecorded { .. }))
    );
}

#[rstest::rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn final_egress_precedes_the_dispatch_hook(#[case] action: PrivacyAction) {
    let transport = Arc::new(CapturingTransport::new(vec![
        echo_turns().remove(0),
        text_response("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let hooks = Arc::new(DispatchProbe::default());
    let middleware = resolved_pii(&[Recognizer::Regex {
        id: "reply_match".into(),
        action,
        pattern: "synthetic-ref-4711".into(),
    }]);
    let run = crate::test_support::agent::agent_with_tools(
        transport.clone(),
        sink.clone(),
        vec![Arc::new(EchoTool::new(ToolEffect::ReadOnly, "echoed"))],
    )
    .with_hooks(hooks.clone())
    .with_middleware_stage(Arc::new(EditReply(|reply: &mut LlmResponse| {
        reply.content = "owner synthetic-ref-4711".into();
    })))
    .run("run_test", "n", echo_request(Some(middleware)))
    .await;

    let saw_tool = sink
        .snapshot()
        .iter()
        .any(|e| matches!(e.event, Event::ToolCallRecorded { .. }));
    if action == PrivacyAction::Block {
        assert!(
            matches!(run.result, Err(AgentError::PrivacyBlocked { decision })
            if decision.disposition == Disposition::Blocked(BlockReason::Rule))
        );
        assert!(hooks.0.lock().unwrap().is_empty());
        assert!(!saw_tool);
        assert_eq!(transport.requests().len(), 1);
    } else {
        run.result.expect("redacted content can reach the hook");
        assert_eq!(*hooks.0.lock().unwrap(), ["owner [REDACTED:REGEX]"]);
        assert!(saw_tool);
    }
}

#[tokio::test]
async fn unmodified_provider_reasoning_bypasses_input_content_privacy() {
    let mut replies = echo_turns();
    let reasoning = vec![ReasoningPart::Text {
        text: SYNTHETIC_EMAIL.into(),
    }];
    replies[0].reasoning.clone_from(&reasoning);
    let transport = Arc::new(CapturingTransport::new(replies));
    let run = echo_agent(transport.clone())
        .with_middleware_stage(Arc::new(WatchingStage::default()))
        .run(
            "run_test",
            "n",
            echo_request(Some(resolved_pii(&[email_rule()]))),
        )
        .await;

    run.result.expect("provider reasoning is replayed");
    assert!(matches!(&transport.requests()[1].messages[0],
        OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning));
}
