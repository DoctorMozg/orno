use std::sync::Arc;

use rstest::rstest;
use serde_json::json;

use super::*;
use crate::llm::{
    ImagePart, LlmRequest, OrnoChatMessage, OrnoChatTool, OrnoChatToolCall, RawBlock,
};

fn generic_tokens(request: &LlmRequest) -> u32 {
    estimate_input_tokens(request, &wire_input_bytes)
}

fn generic_fit(
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    allowed: &[String],
    require_respond: bool,
) -> Result<LlmRequest, ContextBudgetError> {
    fit(
        request,
        settings,
        allowed,
        require_respond,
        &wire_input_bytes,
    )
}

fn generic_fit_turn(
    fit: &ContextFit,
    request: &LlmRequest,
    settings: &ContextBudgetSettings,
    pinned: Option<usize>,
) -> Result<LlmRequest, AgentError> {
    fit.fit_turn(
        request,
        settings,
        &[],
        false,
        (request.messages.len(), pinned),
        &wire_input_bytes,
    )
}

fn settings(window_tokens: u32) -> ContextBudgetSettings {
    ContextBudgetSettings {
        window_tokens,
        completion_reserve: 16,
        tools: None,
    }
}

fn tool(name: &str, schema: serde_json::Value) -> OrnoChatTool {
    OrnoChatTool {
        name: name.into(),
        description: format!("Definition for {name}"),
        schema,
    }
}

fn turn(ids: &[&str], content: &str) -> Vec<OrnoChatMessage> {
    let mut messages = vec![OrnoChatMessage::tool_calls(
        ids.iter()
            .map(|id| OrnoChatToolCall {
                call_id: (*id).into(),
                fn_name: "Read".into(),
                fn_arguments: json!({"path": "a\\b"}),
            })
            .collect(),
        Vec::new(),
    )];
    messages.extend(
        ids.iter()
            .rev()
            .map(|id| OrnoChatMessage::tool_result(*id, content)),
    );
    messages
}

#[test]
fn estimator_counts_serialized_input_once() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task\nλ")
        .with_tools(vec![tool(
            "Read",
            json!({"type": "object", "title": "a\"b"}),
        )]);
    request.system = Some(Arc::from("System instruction"));
    let argument = json!({"path": "\\\"".repeat(32)});
    let mut history = turn(&["first", "second"], "result \"quoted\"");
    if let OrnoChatMessage::ToolCalls { calls, .. } = &mut history[0] {
        for call in calls {
            call.fn_arguments = argument.clone();
        }
    }
    request.messages = Arc::new(history);
    let argument_text = argument.to_string();
    let serialized = json!({
        "messages": [
            {"role": "system", "content": "System instruction"},
            {"role": "user", "content": "Original task\nλ"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"type":"function","id":"first","function":{"name":"Read","arguments":argument_text}},
                {"type":"function","id":"second","function":{"name":"Read","arguments":argument_text}}
            ]},
            {"role": "tool", "tool_call_id": "second", "content": "result \"quoted\""},
            {"role": "tool", "tool_call_id": "first", "content": "result \"quoted\""}
        ],
        "tools": [{"type":"function","function":{
            "name":"Read","description":"Definition for Read",
            "parameters":{"type":"object","title":"a\"b"},"strict":false
        }}],
    });
    let expected = u32::try_from(serialized.to_string().len().div_ceil(4)).unwrap();
    assert_eq!(generic_tokens(&request), expected);
    assert!(matches!(
        generic_fit(&request, &settings(expected + 15), &["Read".into()], false),
        Err(ContextBudgetError::ProtectedInputOverflow { .. })
    ));
    assert_eq!(
        generic_fit(&request, &settings(expected + 16), &["Read".into()], false)
            .unwrap()
            .max_tokens,
        Some(16)
    );

    request.max_tokens = Some(200);
    assert_eq!(generic_tokens(&request), expected);
    request.messages = Arc::new(turn(&["first", "second"], "[redacted]"));
    assert!(generic_tokens(&request) < expected);
}

#[rstest]
#[case::absent(None, 16)]
#[case::higher(Some(32), 16)]
#[case::lower(Some(5), 5)]
fn exact_fit_keeps_history_and_caps_completion(
    #[case] previous_cap: Option<u32>,
    #[case] expected_cap: u32,
) {
    let mut request = LlmRequest::from_prompt("anthropic", "fake-model", "Original task")
        .with_tools(vec![tool("Read", json!({"type": "object"}))]);
    request.system = Some(Arc::from("System instruction"));
    request.messages = Arc::new(turn(&["first", "second"], "small result"));
    request.max_tokens = previous_cap;
    let budget = settings(generic_tokens(&request) + 16);

    let fitted = generic_fit(&request, &budget, &["Read".into()], false).unwrap();

    assert_eq!(fitted.max_tokens, Some(expected_cap));
    assert_eq!(request.max_tokens, previous_cap);
    assert!(Arc::ptr_eq(&request.messages, &fitted.messages));
    assert!(Arc::ptr_eq(&request.tools, &fitted.tools));
    assert_eq!(generic_tokens(&fitted) + 16, budget.window_tokens);
    assert!(generic_tokens(&fitted) + expected_cap <= budget.window_tokens);
}

#[test]
fn evicts_only_the_oldest_complete_units() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
    request.system = Some(Arc::from("System instruction"));
    let kept = [
        turn(&["middle"], "middle"),
        turn(&["new1", "new2"], "newest"),
    ]
    .concat();
    let oldest = [
        vec![OrnoChatMessage::user("older summary")],
        turn(&["old1", "old2"], &"old".repeat(100)),
    ]
    .concat();
    request.messages = Arc::new(kept);
    let budget = settings(generic_tokens(&request) + 16);
    let expected_messages = serde_json::to_value(&request.messages).unwrap();
    request.messages = Arc::new([oldest, request.messages.to_vec()].concat());

    let fitted = generic_fit(&request, &budget, &[], false).unwrap();

    assert_eq!(
        serde_json::to_value(&fitted.messages).unwrap(),
        expected_messages
    );
    assert_eq!(request.messages.len(), 9);
    assert_eq!(fitted.prompt, request.prompt);
    assert_eq!(fitted.system, request.system);
    assert_eq!(
        generic_tokens(&fitted) + fitted.max_tokens.unwrap(),
        budget.window_tokens
    );
}

#[test]
fn protected_multi_call_turn_overflow_keeps_the_request_intact() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
    request.messages = Arc::new(turn(&["new1", "new2"], &"large result".repeat(100)));
    let protected_tokens = generic_tokens(&request);
    let budget = settings(protected_tokens + 15);
    Arc::make_mut(&mut request.messages)
        .insert(0, OrnoChatMessage::assistant("evictable previous reply"));

    assert_eq!(
        generic_fit(&request, &budget, &[], false).unwrap_err(),
        ContextBudgetError::ProtectedInputOverflow {
            estimated_input_tokens: protected_tokens,
            available_input_tokens: protected_tokens - 1,
        },
    );
    assert_eq!(request.messages.len(), 4);
}

#[test]
fn schema_projection_uses_expanded_names_and_preserves_wire_order() {
    let request = LlmRequest::from_prompt("openai", "fake-model", "Original task").with_tools(
        [
            "mcp_repo_z",
            "Omit",
            "mcp_repo_a",
            "mcp_other_a",
            "Respond",
            "Unlisted",
        ]
        .into_iter()
        .map(|name| tool(name, json!({"type": "object"})))
        .collect(),
    );
    let allowed = ["mcp.repo.a", "Omit", "mcp.repo.z", "mcp.other.a"].map(String::from);
    let budget = ContextBudgetSettings {
        tools: Some(vec![
            "mcp.repo.a".into(),
            "mcp.repo.*".into(),
            "Unlisted".into(),
        ]),
        ..settings(4096)
    };

    let selected = select_tools(&request, &budget, &allowed, true).unwrap();
    let fitted = generic_fit(&request, &budget, &allowed, true).unwrap();

    assert_eq!(
        selected
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["mcp_repo_z", "mcp_repo_a", "Respond"]
    );
    assert_eq!(
        serde_json::to_value(&fitted.tools).unwrap(),
        serde_json::to_value(&selected).unwrap()
    );
    assert_eq!(request.tools.len(), 6);
    assert!(allowed.iter().any(|name| name == "Omit"));
}

#[test]
fn large_selected_schema_is_protected_even_without_history() {
    let bare = LlmRequest::from_prompt("openai", "fake-model", "");
    let budget = settings(generic_tokens(&bare) + 16);
    let request = bare.with_tools(vec![tool("Read", json!({"title": "x".repeat(8192)}))]);
    let allowed = ["Read".into()];

    assert_eq!(
        generic_fit(&request, &budget, &allowed, false).unwrap_err(),
        ContextBudgetError::ProtectedInputOverflow {
            estimated_input_tokens: generic_tokens(&request),
            available_input_tokens: budget.window_tokens - budget.completion_reserve,
        },
    );
    let budget = ContextBudgetSettings {
        tools: Some(Vec::new()),
        ..budget
    };
    let fitted = generic_fit(&request, &budget, &allowed, false).unwrap();
    assert!(fitted.tools.is_empty());
    assert_eq!(fitted.max_tokens, Some(16));
}

fn history_of(units: usize, content: &str) -> Vec<OrnoChatMessage> {
    (0..units)
        .flat_map(|i| turn(&[&format!("call{i}")], content))
        .collect()
}

fn first_call_id(request: &LlmRequest) -> String {
    match &request.messages[0] {
        OrnoChatMessage::ToolCalls { calls, .. } => calls[0].call_id.clone(),
        other => panic!("history must start at a turn boundary: {other:?}"),
    }
}

#[test]
fn calibration_scales_the_estimate_but_never_below_bytes() {
    let request = LlmRequest::from_prompt("openai", "fake-model", "x".repeat(4000));
    let raw = generic_tokens(&request);
    let fit = ContextFit::default();
    assert_eq!(fit.estimate(&request, &wire_input_bytes), raw);

    fit.observe(raw, raw * 3 / 2);
    assert_eq!(fit.estimate(&request, &wire_input_bytes), raw * 3 / 2);

    fit.observe(raw, raw / 2);
    assert_eq!(
        fit.estimate(&request, &wire_input_bytes),
        raw,
        "an overcount keeps the byte estimate"
    );
    fit.observe(raw, raw * 100);
    assert_eq!(
        fit.estimate(&request, &wire_input_bytes),
        raw * 4,
        "a wild count is capped"
    );
}

#[test]
fn calibrated_turn_evicts_what_the_byte_estimate_would_keep() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    request.messages = Arc::new(history_of(6, &"code ".repeat(40)));
    let budget = settings(generic_tokens(&request) + 16);
    let fit = ContextFit::default();
    assert_eq!(
        generic_fit_turn(&fit, &request, &budget, None)
            .unwrap()
            .messages
            .len(),
        12
    );

    let raw = generic_tokens(&request);
    fit.observe(raw, raw * 3 / 2);
    let fitted = generic_fit_turn(&fit, &request, &budget, None).unwrap();

    assert!(fitted.messages.len() < 12);
    assert!(fit.estimate(&fitted, &wire_input_bytes) + 16 <= budget.window_tokens);
}

#[test]
fn turn_eviction_keeps_its_cut_until_the_budget_overflows_again() {
    let unit = "result ".repeat(30);
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    request.messages = Arc::new(history_of(8, &unit));
    let budget = settings(generic_tokens(&request) + 16);
    let available = budget.window_tokens - budget.completion_reserve;
    let fit = ContextFit::default();

    // Two more turns push the request over its budget.
    let mut grown = request.clone();
    grown.messages = Arc::new(history_of(10, &unit));
    let first = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
    assert!(
        generic_tokens(&first) <= available / 4 * 3,
        "a batch eviction lands at the low watermark"
    );
    let head = first_call_id(&first);

    // The next turn fits under the cut, so the prefix stays the same.
    grown.messages = Arc::new(history_of(11, &unit));
    let next = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
    assert_eq!(first_call_id(&next), head);
    assert_eq!(next.messages.len(), first.messages.len() + 2);

    // Once it overflows again, the cut moves forward.
    grown.messages = Arc::new(history_of(16, &unit));
    let later = generic_fit_turn(&fit, &grown, &budget, None).unwrap();
    assert_ne!(first_call_id(&later), head);

    fit.reset_cut();
    grown.messages = Arc::new(history_of(4, &unit));
    assert_eq!(
        generic_fit_turn(&fit, &grown, &budget, None)
            .unwrap()
            .messages
            .len(),
        8,
        "after a reset the cut no longer applies to a shorter history"
    );
}

/// A seeded request: evictable seed, then the pinned task at index 1, then `history`.
fn seeded_with_task(history: Vec<OrnoChatMessage>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
    request.messages = Arc::new(
        [
            vec![
                OrnoChatMessage::user("seed ".repeat(200)),
                OrnoChatMessage::user("task ".repeat(100)),
            ],
            history,
        ]
        .concat(),
    );
    request
}

fn starts_with_task(request: &LlmRequest) -> bool {
    matches!(
        request.messages.first(),
        Some(OrnoChatMessage::User { content, .. }) if content.starts_with("task ")
    )
}

/// `request` without its seed: the pinned task and everything after it.
fn without_seed(request: &LlmRequest) -> LlmRequest {
    let mut kept = request.clone();
    kept.messages = Arc::new(request.messages[1..].to_vec());
    kept
}

#[test]
fn pinned_message_survives_turn_fitting() {
    let request = seeded_with_task(turn(&["c1"], "result"));
    let kept = without_seed(&request);
    // Room for exactly the task and the newest turn, so only the seed can go.
    let budget = settings(generic_tokens(&kept) + 16);

    let fitted = generic_fit_turn(&ContextFit::default(), &request, &budget, Some(1)).unwrap();

    assert_eq!(fitted.messages.len(), 3, "{:?}", fitted.messages);
    assert!(starts_with_task(&fitted), "{:?}", fitted.messages);
    assert_eq!(generic_tokens(&fitted), generic_tokens(&kept));

    let unpinned = generic_fit_turn(&ContextFit::default(), &request, &budget, None).unwrap();
    assert!(
        matches!(
            unpinned.messages.as_slice(),
            [
                OrnoChatMessage::ToolCalls { .. },
                OrnoChatMessage::ToolResult { .. }
            ]
        ),
        "without the pin the task is evicted: {:?}",
        unpinned.messages,
    );
}

#[test]
fn appended_input_over_the_window_is_never_evicted() {
    let mut request = seeded_with_task(turn(&["c1"], "result"));
    let history_len = request.messages.len();
    let appended = "fixed marker ".repeat(200);
    Arc::make_mut(&mut request.messages).extend([
        OrnoChatMessage::user(appended),
        OrnoChatMessage::user("another marker"),
    ]);
    let fit = ContextFit::default();

    assert!(matches!(
        fit.fit_turn(
            &request,
            &settings(300),
            &[],
            false,
            (history_len, Some(1)),
            &wire_input_bytes,
        ),
        Err(AgentError::ContextOverflow(
            ContextBudgetError::ProtectedInputOverflow { .. }
        ))
    ));
}

#[test]
fn pinned_message_and_newest_turn_over_the_window_overflow() {
    let request = seeded_with_task(turn(&["c1"], "result"));
    let protected_tokens = generic_tokens(&without_seed(&request));
    // One token short of the task plus the newest turn.
    let budget = settings(protected_tokens + 15);

    assert!(matches!(
        generic_fit_turn(&ContextFit::default(), &request, &budget, Some(1)),
        Err(AgentError::ContextOverflow(ContextBudgetError::ProtectedInputOverflow {
            estimated_input_tokens,
            available_input_tokens,
        })) if estimated_input_tokens == protected_tokens
            && available_input_tokens == protected_tokens - 1
    ));
    let unpinned = generic_fit_turn(&ContextFit::default(), &request, &budget, None)
        .expect("without the pin the task can be evicted");
    assert!(
        matches!(
            unpinned.messages.as_slice(),
            [
                OrnoChatMessage::ToolCalls { .. },
                OrnoChatMessage::ToolResult { .. }
            ]
        ),
        "{:?}",
        unpinned.messages,
    );
}

#[test]
fn pinned_message_stays_first_under_a_kept_cut() {
    let unit = "result ".repeat(30);
    let with_turns = |n| seeded_with_task(history_of(n, &unit));
    let budget = settings(generic_tokens(&with_turns(8)) + 16);
    let available = budget.window_tokens - budget.completion_reserve;
    let fit = ContextFit::default();
    let call_id_after_task = |request: &LlmRequest| match &request.messages[1] {
        OrnoChatMessage::ToolCalls { calls, .. } => calls[0].call_id.clone(),
        other => panic!("the pinned task must be followed by a turn: {other:?}"),
    };

    let first = generic_fit_turn(&fit, &with_turns(10), &budget, Some(1)).unwrap();
    assert!(starts_with_task(&first), "{:?}", first.messages);
    assert!(
        generic_tokens(&first) <= available / 4 * 3,
        "a batch eviction lands at the low watermark"
    );
    let head = call_id_after_task(&first);

    // The cut lies past the pin, so the pin is put back in front of the kept prefix.
    let next = generic_fit_turn(&fit, &with_turns(11), &budget, Some(1)).unwrap();
    assert!(starts_with_task(&next), "{:?}", next.messages);
    assert_eq!(call_id_after_task(&next), head);
    assert_eq!(next.messages.len(), first.messages.len() + 2);
}

/// A seeded conversation (results out of call order), the task at index 7, then a new turn.
fn seeded_paired_messages(seed: &str, result: &str) -> Vec<OrnoChatMessage> {
    [
        vec![OrnoChatMessage::user(seed)],
        turn(&["s1", "s2"], result),
        vec![OrnoChatMessage::assistant("noted")],
        turn(&["s3"], result),
        vec![OrnoChatMessage::user("task")],
        turn(&["c1"], result),
    ]
    .concat()
}

/// Whether every `ToolCalls` is followed directly by exactly its own results, and no
/// result stands anywhere else.
fn tool_pairs_intact(messages: &[OrnoChatMessage]) -> bool {
    let mut open: Vec<&str> = Vec::new();
    for message in messages {
        match message {
            OrnoChatMessage::ToolCalls { calls, .. } => {
                if !open.is_empty() {
                    return false;
                }
                open = calls.iter().map(|call| call.call_id.as_str()).collect();
            },
            OrnoChatMessage::ToolResult { call_id, .. } => {
                let Some(at) = open.iter().position(|id| id == call_id) else {
                    return false;
                };
                open.remove(at);
            },
            _ if !open.is_empty() => return false,
            _ => {},
        }
    }
    open.is_empty()
}

#[test]
fn units_keep_seeded_results_with_their_batch() {
    let messages = seeded_paired_messages("seed", "x");

    let units: Vec<(usize, usize)> = evictable_history_units(&messages, Some(7))
        .map(|(start, unit)| (start, unit.len()))
        .collect();

    assert_eq!(units, [(0, 1), (1, 3), (4, 1), (5, 2)]);
}

#[test]
fn fit_turn_never_orphans_a_seeded_result() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
    request.messages = Arc::new(seeded_paired_messages(
        &"seed ".repeat(50),
        &"r".repeat(200),
    ));
    assert!(tool_pairs_intact(&request.messages));
    assert!(
        !tool_pairs_intact(&request.messages[3..]),
        "a cut inside the s1/s2 batch must count as broken"
    );
    let mut protected = request.clone();
    protected.messages = Arc::new(request.messages[7..].to_vec());
    let lowest = generic_tokens(&protected) + 16;
    let highest = generic_tokens(&request) + 16;
    let mut evicted_any = false;

    for window in lowest..=highest {
        let fitted = generic_fit_turn(&ContextFit::default(), &request, &settings(window), Some(7))
            .unwrap_or_else(|err| panic!("window {window}: {err:?}"));

        assert!(
            tool_pairs_intact(&fitted.messages),
            "window {window}: {:?}",
            fitted.messages
        );
        evicted_any |= fitted.messages.len() < request.messages.len();
    }
    assert!(evicted_any, "some window must evict seeded units");
}

#[test]
fn rejects_zero_completion_capacity() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Original task");
    request.max_tokens = Some(0);
    let budget = settings(4096);

    assert_eq!(
        generic_fit(&request, &budget, &[], false).unwrap_err(),
        ContextBudgetError::NoCompletionCapacity
    );
    let invalid = ContextBudgetSettings {
        completion_reserve: 0,
        ..budget
    };
    assert_eq!(
        generic_fit(&request, &invalid, &[], false).unwrap_err(),
        ContextBudgetError::InvalidCompletionReserve {
            window_tokens: 4096,
            completion_reserve: 0
        },
    );
}

fn search_block() -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "fake-model".into(),
        data: json!({"type": "web_search_tool_result", "tool_use_id": "srvtoolu_1",
            "content": [{"type": "web_search_result", "url": "https://example.com/q"}]}),
    }
}

fn read_calls() -> OrnoChatMessage {
    let call = OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "Read".into(),
        fn_arguments: json!({"path": "a"}),
    };
    OrnoChatMessage::tool_calls(vec![call], Vec::new())
}

#[rstest]
#[case::assistant(OrnoChatMessage::assistant("Found it."))]
#[case::tool_calls(read_calls())]
fn estimator_counts_raw_blocks(#[case] plain: OrnoChatMessage) {
    let mut with_raw = plain.clone();
    match &mut with_raw {
        OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => {
            raw.push(search_block());
        },
        other => panic!("no raw blocks on {other:?}"),
    }

    assert_eq!(
        wire_input_bytes(&with_history(vec![with_raw])),
        wire_input_bytes(&with_history(vec![plain])) + search_block().data.to_string().len(),
    );
}

fn png() -> ImagePart {
    ImagePart {
        media_type: "image/png".into(),
        data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ".into(),
    }
}

#[rstest]
#[case::user(OrnoChatMessage::user("what is this?"))]
#[case::tool_result(OrnoChatMessage::tool_result("c1", "screenshot"))]
fn estimator_counts_image_base64_length(#[case] plain: OrnoChatMessage) {
    let mut with_image = plain.clone();
    match &mut with_image {
        OrnoChatMessage::User { images, .. } | OrnoChatMessage::ToolResult { images, .. } => {
            images.push(png());
        },
        other => panic!("no images on {other:?}"),
    }

    assert_eq!(
        wire_input_bytes(&with_history(vec![with_image])),
        wire_input_bytes(&with_history(vec![plain])) + png().data.len(),
    );
}

fn with_history(messages: Vec<OrnoChatMessage>) -> LlmRequest {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    request.messages = Arc::new(messages);
    request
}

#[test]
fn estimate_input_tokens_uses_the_given_estimator() {
    let request = LlmRequest::from_prompt("openai", "fake-model", "Task");

    assert_eq!(estimate_input_tokens(&request, &|_| 4000), 1000);
    assert_eq!(ContextFit::default().estimate(&request, &|_| 4000), 1000);
}

#[rstest]
#[case::openai("openai")]
#[case::anthropic("anthropic")]
#[case::ollama("ollama")]
#[case::custom("mycorp")]
fn generic_estimate_ignores_the_provider_name(#[case] provider: &str) {
    let mut request = LlmRequest::from_prompt(provider, "fake-model", "Original task")
        .with_tools(vec![tool("Read", json!({"type": "object"}))]);
    request.system = Some(Arc::from("System instruction"));
    request.messages = Arc::new(turn(&["first"], "result"));
    let mut openai = request.clone();
    openai.provider = Arc::from("openai");

    assert_eq!(wire_input_bytes(&request), wire_input_bytes(&openai));
}

/// Generic bytes plus a surcharge for each user message mentioning `heavy`.
fn heavy_weighted(request: &LlmRequest) -> usize {
    let heavy = request
        .messages
        .iter()
        .filter(|m| matches!(m, OrnoChatMessage::User { content, .. } if content.contains("heavy")))
        .count();
    wire_input_bytes(request) + heavy * 40_000
}

// Eviction must measure each unit with the same estimator as the total, or the heavy
// unit's surcharge is never subtracted and every evictable unit goes with it.
#[test]
fn eviction_measures_units_with_the_given_estimator() {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    let kept = [turn(&["c1"], "one"), turn(&["c2"], "two")].concat();
    request.messages = Arc::new(kept.clone());
    let budget = settings(estimate_input_tokens(&request, &heavy_weighted) + 16);
    request.messages = Arc::new([vec![OrnoChatMessage::user("heavy seed")], kept.clone()].concat());

    let fitted = fit(&request, &budget, &[], false, &heavy_weighted)
        .expect("evicting the heavy seed is enough");

    assert_eq!(
        serde_json::to_value(&fitted.messages).unwrap(),
        serde_json::to_value(&kept).unwrap()
    );
    assert!(
        estimate_input_tokens(&fitted, &heavy_weighted) + 16 <= budget.window_tokens,
        "the fitted request fits under the same estimator"
    );
}

#[test]
fn an_estimator_reporting_more_bytes_evicts_more_turns() {
    let doubled = |request: &LlmRequest| wire_input_bytes(request) * 2;
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "Task");
    request.messages = Arc::new(history_of(6, &"code ".repeat(40)));
    let budget = settings(generic_tokens(&request) + 16);

    let generic = generic_fit_turn(&ContextFit::default(), &request, &budget, None).unwrap();
    let heavier = ContextFit::default()
        .fit_turn(
            &request,
            &budget,
            &[],
            false,
            (request.messages.len(), None),
            &doubled,
        )
        .unwrap();

    assert_eq!(generic.messages.len(), 12);
    assert!(heavier.messages.len() < generic.messages.len());
    assert!(estimate_input_tokens(&heavier, &doubled) + 16 <= budget.window_tokens);
}

// Conversation content sizing tests begin.
const PROSE: &str = "Let me read the notes before answering.";

fn thinking() -> Vec<ReasoningPart> {
    vec![
        ReasoningPart::Text {
            text: "the notes say Friday, so answer Friday".into(),
        },
        ReasoningPart::Signature {
            signature: "sig-final".into(),
        },
    ]
}

fn history_bytes(message: OrnoChatMessage) -> usize {
    let mut request = LlmRequest::from_prompt("openai", "fake-model", "");
    request.messages = Arc::new(vec![message]);
    wire_input_bytes(&request)
}

fn prose_calls() -> Vec<OrnoChatToolCall> {
    vec![OrnoChatToolCall {
        call_id: "c1".into(),
        fn_name: "Read".into(),
        fn_arguments: json!({"path": "notes.txt"}),
    }]
}

#[test]
fn assistant_reasoning_counts_toward_the_wire_estimate() {
    let plain = history_bytes(OrnoChatMessage::Assistant {
        content: "Friday.".into(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });
    let reasoned = history_bytes(OrnoChatMessage::Assistant {
        content: "Friday.".into(),
        reasoning: thinking(),
        raw: Vec::new(),
    });

    let reasoning: usize = thinking().iter().map(ReasoningPart::byte_len).sum();
    assert_eq!(
        reasoned,
        plain + reasoning,
        "{reasoned} must count exactly the {reasoning} reasoning bytes over {plain}"
    );
}

#[test]
fn tool_turn_prose_counts_toward_the_wire_estimate() {
    let silent = history_bytes(OrnoChatMessage::ToolCalls {
        calls: prose_calls(),
        content: String::new(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });
    let explained = history_bytes(OrnoChatMessage::ToolCalls {
        calls: prose_calls(),
        content: PROSE.into(),
        reasoning: Vec::new(),
        raw: Vec::new(),
    });

    assert_eq!(
        explained,
        silent + PROSE.len(),
        "{explained} must count exactly the {} prose bytes over {silent}",
        PROSE.len()
    );
}
// Conversation content sizing tests end.
