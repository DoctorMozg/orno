//! Reasoning in a transcript and the privacy rules on it.

use super::*;

/// Signed thinking where only the first text matches the email recognizer.
fn reasoning_with_email() -> Vec<ReasoningPart> {
    vec![
        signature("sig-1"),
        thought("mail bob@example.com"),
        signature("sig-2"),
        thought("read the file first"),
    ]
}

/// `reasoning_with_email` minus the changed text: signatures and the unchanged text stay.
fn reasoning_without_email() -> Vec<ReasoningPart> {
    vec![
        signature("sig-1"),
        signature("sig-2"),
        thought("read the file first"),
    ]
}

fn with_email_reasoning(mut response: LlmResponse) -> LlmResponse {
    response.reasoning = reasoning_with_email();
    response
}

fn recorded_reasoning(transcript: &[OrnoChatMessage]) -> Vec<ReasoningPart> {
    transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { reasoning, .. } => Some(reasoning.clone()),
            _ => None,
        })
        .expect("the transcript must record the tool-call turn")
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_from_the_transcript(
    #[case] action: PrivacyAction,
) {
    let transport = scripted(vec![
        with_email_reasoning(tool_calls_response(&[echo("c1")])),
        text_response("done"),
    ]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
    // The provider gets its own reasoning back unaltered.
    let second = &transport.messages_seen()[1];
    assert!(
        matches!(&second[0], OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning_with_email()),
        "{second:?}",
    );
}

#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_when_the_batch_is_interrupted() {
    let transport = scripted(vec![with_email_reasoning(tool_calls_response(&[
        echo("c1"),
        echo("c2"),
    ]))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    assert_tool_call_budget_exceeded(&run.result);
    assert_eq!(turns(&run.transcript).last(), Some(&interrupted("c2")));
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn reasoning_changed_by_privacy_is_dropped_when_respond_finishes() {
    let answer = json!({ "verdict": "ok" });
    let transport = scripted(vec![with_email_reasoning(tool_calls_response(&[(
        "c1",
        "Respond",
        answer.clone(),
    )]))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 2);
    req.output_schema = Some(verdict_schema());
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(
        run.result
            .expect("a valid Respond must finish the run")
            .json,
        Some(answer),
    );
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn reasoning_left_unchanged_by_privacy_is_recorded_verbatim() {
    let mut response = tool_calls_response(&[echo("c1")]);
    response.reasoning = reasoning_without_email();
    let transport = scripted(vec![response, text_response("done")]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("the run must finish");
    assert_eq!(
        recorded_reasoning(&run.transcript),
        reasoning_without_email()
    );
}

fn block(data: Value) -> ReasoningPart {
    ReasoningPart::Block { data }
}

/// A `reasoning.text` detail as `OpenRouter` sends it, with readable text.
fn openrouter_text(text: &str) -> ReasoningPart {
    block(json!({
        "type": "reasoning.text",
        "text": text,
        "signature": null,
        "id": "rs_1",
        "format": "openai-responses-v1",
        "index": 0,
    }))
}

/// Blocks holding only encrypted data, with no text a policy could check.
fn opaque_blocks() -> Vec<ReasoningPart> {
    vec![
        block(json!({"type": "redacted_thinking", "data": "EuYBCkQYAiJA"})),
        block(json!({"type": "reasoning.encrypted", "data": "gAAAAABo", "id": "rs_3", "index": 1})),
    ]
}

#[rstest]
#[case::openrouter_text_with_email(
    PrivacyAction::Redact,
    vec![openrouter_text("mail bob@example.com"), thought("mail bob@example.com")],
    Vec::new(),
)]
#[case::openrouter_text_blocked(
    PrivacyAction::Block,
    vec![openrouter_text("mail bob@example.com"), thought("mail bob@example.com")],
    Vec::new(),
)]
#[case::thinking_block_with_email(
    PrivacyAction::Redact,
    vec![block(json!({"type": "thinking", "thinking": "mail bob@example.com", "signature": "sig-1"}))],
    Vec::new(),
)]
#[case::summary_block_with_email(
    PrivacyAction::Redact,
    vec![block(json!({"type": "reasoning.summary", "summary": "mail bob@example.com", "id": "rs_2", "index": 0}))],
    Vec::new(),
)]
#[case::text_under_an_unknown_key(
    PrivacyAction::Redact,
    vec![block(json!({"type": "reasoning.note", "content": "mail bob@example.com", "id": "rs_9", "index": 0}))],
    Vec::new(),
)]
// The block alone is clean, but it repeats reasoning whose text twin the policy changed.
#[case::clean_text_block_goes_with_changed_text(
    PrivacyAction::Redact,
    vec![
        openrouter_text("read the file first"),
        thought("read the file first; mail bob@example.com"),
    ],
    Vec::new(),
)]
#[case::opaque_blocks_are_kept(
    PrivacyAction::Redact,
    [opaque_blocks(), vec![thought("mail bob@example.com")]].concat(),
    opaque_blocks(),
)]
#[case::unchanged_reasoning_is_kept_verbatim(
    PrivacyAction::Redact,
    vec![openrouter_text("read the file first"), thought("read the file first")],
    vec![openrouter_text("read the file first"), thought("read the file first")],
)]
#[tokio::test]
async fn reasoning_blocks_follow_the_privacy_check(
    #[case] action: PrivacyAction,
    #[case] reasoning: Vec<ReasoningPart>,
    #[case] expected: Vec<ReasoningPart>,
) {
    let mut response = tool_calls_response(&[echo("c1")]);
    response.reasoning = reasoning.clone();
    let transport = scripted(vec![response, text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(recorded_reasoning(&run.transcript), expected);
    let serialized = serde_json::to_string(&run.transcript).expect("serialize the transcript");
    assert!(!serialized.contains("bob@example.com"), "{serialized}");
    let second = &transport.messages_seen()[1];
    assert!(
        matches!(&second[0], OrnoChatMessage::ToolCalls { reasoning: sent, .. } if *sent == reasoning),
        "the provider must get its reasoning back unaltered: {second:?}",
    );
}

#[rstest]
#[tokio::test]
async fn transcript_keeps_reasoning_tool_turn_prose_and_raw_blocks(
    #[values(Provider::Scripted, Provider::House)] provider: Provider,
    #[values(false, true)] streamed: bool,
) {
    let (transport, sink) = content_transport(provider, conversation_script());
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = content_request(provider);
    let observer = streamed.then(|| observe(&mut req));

    let run = agent.run("run_test", "n", req).await;

    assert_eq!(run.result.expect("the run must finish").content, ANSWER);
    assert_eq!(
        serde_json::to_value(&run.transcript).unwrap(),
        expected_transcript()
    );
    let seen = seen_requests(&sink);
    assert_eq!(
        serde_json::to_value(&seen[1].messages[0]).unwrap(),
        expected_transcript()[1],
        "the next request carries the tool turn's prose, reasoning and raw blocks"
    );
    if let (Some(observer), Provider::Scripted) = (observer, provider) {
        assert_eq!(observer.texts().concat(), format!("{PROSE}{ANSWER}"));
        assert_eq!(
            observer.reasoning().concat(),
            "I should open the notesthe notes say Friday"
        );
    }
}

fn final_reasoning_in(transcript: &[OrnoChatMessage]) -> Vec<ReasoningPart> {
    transcript
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::Assistant { reasoning, .. } => Some(reasoning.clone()),
            _ => None,
        })
        .expect("the transcript must record the answer")
}

fn tool_turn_prose_in(messages: &[OrnoChatMessage]) -> String {
    messages
        .iter()
        .find_map(|m| match m {
            OrnoChatMessage::ToolCalls { content, .. } => Some(content.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no tool-call turn in {messages:?}"))
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn final_reasoning_changed_by_privacy_is_dropped_from_the_transcript(
    #[case] action: PrivacyAction,
) {
    let transport = scripted(vec![with_email_reasoning(text_response("done"))]);
    let agent = echo_agent(transport, Arc::new(InMemorySink::new()));
    let mut req = request();
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    run.result
        .expect("reasoning the policy would change must not fail the run");
    assert_eq!(
        final_reasoning_in(&run.transcript),
        reasoning_without_email()
    );
}

#[tokio::test]
async fn tool_turn_prose_is_redacted_in_the_transcript_and_the_next_request() {
    let mut tool = tool_calls_response(&[echo("c1")]);
    tool.content = "mail bob@example.com first".into();
    let transport = scripted(vec![tool, text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = echo_request(2, 1);
    req.middleware = email_privacy(PrivacyAction::Redact);

    let run = agent.run("run_test", "n", req).await;

    run.result.expect("redacted prose must not fail the run");
    assert_eq!(
        tool_turn_prose_in(&run.transcript),
        "mail [REDACTED:EMAIL] first"
    );
    assert_eq!(
        tool_turn_prose_in(&transport.messages_seen()[1]),
        "mail [REDACTED:EMAIL] first"
    );
}

#[rstest]
#[case::redact(PrivacyAction::Redact)]
#[case::block(PrivacyAction::Block)]
#[tokio::test]
async fn seeded_tool_turn_prose_is_protected_on_the_provider_copy(#[case] action: PrivacyAction) {
    let transport = scripted(vec![text_response("done")]);
    let agent = echo_agent(transport.clone(), Arc::new(InMemorySink::new()));
    let mut req = seeded_request(vec![
        OrnoChatMessage::user("task"),
        OrnoChatMessage::ToolCalls {
            calls: vec![echo_call("c1")],
            content: "mail bob@example.com".into(),
            reasoning: Vec::new(),
            raw: Vec::new(),
        },
        OrnoChatMessage::tool_result("c1", "echoed"),
    ]);
    req.middleware = email_privacy(action);

    let run = agent.run("run_test", "n", req).await;

    match action {
        PrivacyAction::Redact => {
            run.result.expect("redacted prose must not fail the run");
            assert_eq!(
                tool_turn_prose_in(&transport.messages_seen()[0]),
                "mail [REDACTED:EMAIL]"
            );
        },
        PrivacyAction::Block => {
            assert!(
                matches!(run.result, Err(AgentError::PrivacyBlocked { .. })),
                "{:?}",
                run.result
            );
            assert!(transport.messages_seen().is_empty());
        },
    }
}
