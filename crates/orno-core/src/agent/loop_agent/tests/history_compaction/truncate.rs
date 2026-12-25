//! Dropping old turns, and what counts towards the cap.

use super::*;

#[tokio::test]
async fn truncate_drops_the_oldest_turn_and_reports_it() {
    let sink = Arc::new(InMemorySink::new());
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        tool_turn("c1"),
        tool_turn("c2"),
        summary("done"),
    ]));

    agent(transport.clone(), sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Truncate, 2),
        )
        .await
        .result
        .expect("loop must complete");

    let seen = transport.messages_seen();
    assert_eq!(seen.len(), 3, "truncate must not add an LLM call");
    assert!(
        matches!(&seen[2][..], [OrnoChatMessage::ToolCalls { .. }, OrnoChatMessage::ToolResult { call_id, .. }] if call_id == "c2")
    );
    assert_eq!(
        compactions(&sink),
        vec![("truncate".to_string(), 2, 2 * TURN_BYTES, TURN_BYTES)],
    );
}

/// The provider's own input count teaches `context_budget` that the byte
/// estimate undercounts, so the next turn is measured at the provider's rate.
#[rstest::rstest]
#[case::byte_estimate(None, true)]
#[case::calibrated(Some(5_000), false)]
#[tokio::test]
async fn provider_usage_calibrates_the_next_context_fit(
    #[case] reported_prompt_tokens: Option<u32>,
    #[case] fits: bool,
) {
    use crate::middleware::ResolvedMiddleware;
    use crate::middleware::budget::{ContextBudgetError, ContextBudgetSettings};

    let mut first = tool_turn("c1");
    if let Some(prompt_tokens) = reported_prompt_tokens {
        first.usage = Some(Usage {
            input_tokens: prompt_tokens,
            output_tokens: 5,
            total_tokens: prompt_tokens + 5,
            ..Default::default()
        });
    }
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        first,
        summary("done"),
    ]));
    let sink = Arc::new(InMemorySink::new());
    let mut req = request();
    req.allowed_tools = vec!["LongOutputTool".into()];
    req.policy.max_iterations = 3;
    req.policy.max_tool_calls = 2;
    req.policy.max_total_tokens = 100_000;
    req.middleware = Arc::new(ResolvedMiddleware {
        context_budget: Some(ContextBudgetSettings {
            window_tokens: 1400,
            completion_reserve: 1000,
            tools: None,
        }),
        ..ResolvedMiddleware::default()
    });

    let result = agent(transport.clone(), sink)
        .run("run", "n", req)
        .await
        .result;

    if fits {
        assert_eq!(result.expect("the turn fits by bytes").content, "done");
    } else {
        let err = result.expect_err("at four tokens per estimated token it cannot fit");
        assert!(
            matches!(
                err,
                AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow { .. })
            ),
            "got {err:?}",
        );
        assert_eq!(transport.prompts_seen().len(), 1, "no second paid request");
    }
}

const PROSE_LEN: usize = 300;
const CORRECTION_REASONING_LEN: usize = 400;

#[tokio::test]
async fn tool_turn_prose_counts_toward_the_history_cap() {
    let sink = Arc::new(InMemorySink::new());
    let mut explained = tool_turn("c1");
    explained.content = "p".repeat(PROSE_LEN);
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        explained,
        tool_turn("c2"),
        summary("done"),
    ]));

    agent(transport, sink.clone())
        .run(
            "run_test",
            "n",
            capped_request(OnHistoryOverflow::Truncate, 2),
        )
        .await
        .result
        .expect("loop must complete");

    let prose = PROSE_LEN as u64;
    assert_eq!(
        compactions(&sink),
        vec![(
            "truncate".to_string(),
            2,
            2 * TURN_BYTES + prose,
            TURN_BYTES
        )],
    );
}

// Under the cap without the reasoning (1 + 77 + 618 bytes), over it with the 400 reasoning bytes.
#[tokio::test]
async fn correction_turn_reasoning_counts_toward_the_history_cap() {
    let sink = Arc::new(InMemorySink::new());
    let mut correction = summary("x");
    correction.reasoning = vec![crate::llm::ReasoningPart::Text {
        text: "r".repeat(CORRECTION_REASONING_LEN),
    }];
    let respond = ScriptedTransport::tool_call_response(
        "c2",
        "Respond",
        serde_json::json!({"verdict": "ok"}),
    );
    let transport = Arc::new(RecordingScriptedTransport::new(vec![
        correction,
        tool_turn("c1"),
        respond,
    ]));
    let mut req = capped_request(OnHistoryOverflow::Truncate, 2);
    req.policy.max_iterations = 6;
    req.policy.max_tool_calls = 6;
    req.output_schema = Some(serde_json::json!({
        "type": "object",
        "properties": {"verdict": {"type": "string"}},
        "required": ["verdict"],
    }));

    agent(transport, sink.clone())
        .run("run_test", "n", req)
        .await
        .result
        .expect("the Respond call must finish the run");

    let feedback = crate::agent::output_schema::missing_respond_feedback().len() as u64;
    let correction_bytes = 1 + CORRECTION_REASONING_LEN as u64;
    assert_eq!(
        compactions(&sink),
        vec![(
            "truncate".to_string(),
            1,
            correction_bytes + feedback + TURN_BYTES,
            feedback + TURN_BYTES
        )],
    );
}
