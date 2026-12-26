//! The kept cut, pinned messages and seeded turns.

use super::*;

fn first_call_id(request: &LlmRequest) -> String {
    match &request.messages[0] {
        OrnoChatMessage::ToolCalls { calls, .. } => calls[0].call_id.clone(),
        other => panic!("history must start at a turn boundary: {other:?}"),
    }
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
