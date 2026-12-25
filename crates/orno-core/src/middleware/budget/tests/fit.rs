//! Which turns are evicted to fit the context window.

use super::*;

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
