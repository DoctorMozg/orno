use super::super::turns::check_seeded_history;
use super::*;
use crate::llm::{OrnoChatToolCall, RawBlock};
use rstest::rstest;

fn calls(ids: &[&str]) -> OrnoChatMessage {
    OrnoChatMessage::tool_calls(
        ids.iter()
            .map(|id| OrnoChatToolCall {
                call_id: (*id).into(),
                fn_name: "T".into(),
                fn_arguments: serde_json::json!({}),
            })
            .collect(),
        Vec::new(),
    )
}

fn result(id: &str, len: usize) -> OrnoChatMessage {
    OrnoChatMessage::tool_result(id, "x".repeat(len))
}

fn turn(history: &mut History, ids: &[&str], result_len: usize) {
    history.push(calls(ids));
    for id in ids {
        history.push(result(id, result_len));
    }
}

#[rstest]
#[case::tight_cap_keeps_only_newest_unit(1, 4)]
#[case::cap_fits_last_two_turns(700, 8)]
#[case::cap_fits_everything(10_000, 12)]
fn eviction_removes_whole_turns(#[case] cap: usize, #[case] expected_len: usize) {
    let mut history = History::new();
    turn(&mut history, &["a1", "a2", "a3"], 100);
    turn(&mut history, &["b1", "b2", "b3"], 100);
    turn(&mut history, &["c1", "c2", "c3"], 100);
    history.evict_to(cap);

    let msgs = history.snapshot();
    assert_eq!(msgs.len(), expected_len);
    assert!(
        matches!(msgs.first(), Some(OrnoChatMessage::ToolCalls { .. })),
        "history must not start with a ToolResult: {msgs:?}",
    );
    let results = msgs
        .iter()
        .filter(|m| matches!(m, OrnoChatMessage::ToolResult { .. }))
        .count();
    assert_eq!(
        results,
        expected_len / 4 * 3,
        "every kept call keeps its results"
    );
}

#[test]
fn running_total_matches_a_fresh_sum_after_eviction() {
    let mut history = History::new();
    turn(&mut history, &["a1", "a2"], 100);
    turn(&mut history, &["b1", "b2"], 100);
    history.evict_to(250);

    let fresh: usize = history.snapshot().iter().map(estimated_message_bytes).sum();
    assert_eq!(history.bytes, fresh);
}

/// One line per message, so whole histories compare with `assert_eq!`.
fn lines(messages: &[OrnoChatMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| match m {
            OrnoChatMessage::User { content, .. } => format!("user: {content}"),
            OrnoChatMessage::Assistant { content, .. } => format!("assistant: {content}"),
            OrnoChatMessage::ToolCalls { calls, .. } => {
                let ids: Vec<&str> = calls.iter().map(|c| c.call_id.as_str()).collect();
                format!("calls: {}", ids.join(", "))
            },
            OrnoChatMessage::ToolResult { call_id, .. } => format!("result: {call_id}"),
        })
        .collect()
}

/// Seed, pinned task, two tool turns: 100 + 4 + 105 + 105 = 314 bytes.
fn history_with_pinned_task() -> History {
    let mut history = History::new();
    history.push(OrnoChatMessage::user("s".repeat(100)));
    history.push(OrnoChatMessage::user("task"));
    history.pin_newest();
    turn(&mut history, &["a1"], 100);
    turn(&mut history, &["b1"], 100);
    assert_eq!(history.bytes(), 314);
    history
}

#[test]
fn pinned_message_survives_eviction() {
    let mut history = history_with_pinned_task();

    let evicted = history.evict_to(1);

    assert_eq!(
        lines(&history.snapshot()),
        ["user: task", "calls: b1", "result: b1"],
    );
    assert_eq!(history.pinned(), Some(0));
    assert_eq!(
        lines(&evicted),
        [
            format!("user: {}", "s".repeat(100)),
            "calls: a1".into(),
            "result: a1".into()
        ],
        "the pinned message is never handed out for summarizing",
    );
    let fresh: usize = history.snapshot().iter().map(estimated_message_bytes).sum();
    assert_eq!(history.bytes(), fresh);
}

#[test]
fn summary_goes_before_the_pinned_message() {
    let mut history = history_with_pinned_task();
    history.evict_to(1);

    history.push_front(OrnoChatMessage::user("summary"));

    let messages = history.snapshot();
    assert_eq!(lines(&messages[..2]), ["user: summary", "user: task"]);
    assert_eq!(history.pinned(), Some(1));
}

#[test]
fn pin_shifts_back_when_earlier_units_go() {
    let mut history = History::new();
    history.push(OrnoChatMessage::user("x".repeat(100)));
    history.push(OrnoChatMessage::user("y".repeat(100)));
    history.push(OrnoChatMessage::user("t".repeat(10)));
    history.pin_newest();
    turn(&mut history, &["a1"], 50);
    // 100 + 100 + 10, the calls turn 3 (name "T" + args "{}"), the result 52 (id "a1" + 50).
    assert_eq!(history.bytes(), 265);

    // Evicting "x" alone reaches 165 <= 170, so "y" stays and the pin moves from 2 to 1.
    history.evict_to(170);

    assert_eq!(
        lines(&history.snapshot()),
        [
            format!("user: {}", "y".repeat(100)),
            format!("user: {}", "t".repeat(10)),
            "calls: a1".into(),
            "result: a1".into(),
        ],
    );
    assert_eq!(history.pinned(), Some(1));
}

/// A seeded conversation with results out of call order, then the pinned task and a new turn.
fn seeded_paired_history() -> History {
    let mut history = History::new();
    history.push(OrnoChatMessage::user("s".repeat(50)));
    history.push(calls(&["s1", "s2"]));
    history.push(result("s2", 100));
    history.push(result("s1", 100));
    history.push(OrnoChatMessage::assistant("noted"));
    history.push(calls(&["s3"]));
    history.push(result("s3", 100));
    history.push(OrnoChatMessage::user("task"));
    history.pin_newest();
    history.push(calls(&["c1"]));
    history.push(result("c1", 100));
    history
}

#[test]
fn eviction_never_splits_a_seeded_tool_pair() {
    let total = seeded_paired_history().bytes();
    let mut reached_newest_turn = false;
    for target in 0..=total {
        let mut history = seeded_paired_history();

        let evicted = history.evict_to(target);

        let kept = history.snapshot();
        assert!(
            check_seeded_history(&kept).is_ok(),
            "target {target} keeps {:?}",
            lines(&kept)
        );
        assert!(
            check_seeded_history(&evicted).is_ok(),
            "target {target} evicts {:?}",
            lines(&evicted)
        );
        reached_newest_turn |= lines(&kept) == ["user: task", "calls: c1", "result: c1"];
    }
    assert!(
        reached_newest_turn,
        "some target must evict every seeded unit"
    );
}

fn search_block() -> RawBlock {
    RawBlock {
        provider: "anthropic".into(),
        model: "claude-sonnet-4-6".into(),
        data: serde_json::json!({"type": "server_tool_use", "id": "srvtoolu_1",
            "name": "web_search", "input": {"query": "q"}}),
    }
}

fn with_raw(mut message: OrnoChatMessage) -> OrnoChatMessage {
    match &mut message {
        OrnoChatMessage::Assistant { raw, .. } | OrnoChatMessage::ToolCalls { raw, .. } => {
            raw.push(search_block());
        },
        other => panic!("no raw blocks on {other:?}"),
    }
    message
}

#[rstest]
#[case::assistant(OrnoChatMessage::assistant("Found it."))]
#[case::tool_calls(calls(&["c1"]))]
fn raw_blocks_count_toward_the_history_estimate(#[case] plain: OrnoChatMessage) {
    let block_bytes = search_block().data.to_string().len();
    let mut without = History::new();
    without.push(plain.clone());
    let mut with = History::new();
    with.push(with_raw(plain));

    assert_eq!(with.bytes(), without.bytes() + block_bytes);
}
