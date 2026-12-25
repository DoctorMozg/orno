//! Fitting requests into the context window and the spend cap.

use super::*;

#[test]
fn runtime_applies_reserved_completion_and_keeps_any_tighter_spend_cap() {
    // A budget above the spend-derived ceiling leaves no cap before fitting; the reserve sets it.
    for (spend, expected) in [(23, 23), (8192, 41), (100_000, 41)] {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(spend);
        plan["middleware"]["context_budget"] = context(150, 41);
        let run = run(upstream, &plan, vec![text("ok", 4, 2)], dir.path());
        run.require_success();
        assert_eq!(run.requests.len(), 1);
        assert_provider_cap(&run.requests[0], expected, 150);
    }
}

#[test]
fn protected_input_overflow_is_typed_and_skips_provider() {
    const WINDOW: u64 = 120;
    const RESERVE: u64 = 10;
    const CANARY: &str = "Q7U8";
    let run_case = |window, system: &str, privacy_enabled| {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["middleware"]["context_budget"] = context(window, RESERVE);
        plan["agents"]["a"]["system"] = json!(system);
        if privacy_enabled {
            plan["middleware"]["pii"] = json!({"recognizers":[{
                "id":"short_canary","kind":"regex","pattern":CANARY,"action":"redact"
            }]});
        }
        run(upstream, &plan, vec![text("done", 4, 2)], dir.path())
    };

    let sensitive_system = format!("{CANARY} ").repeat(40);
    let raw = run_case(WINDOW, &sensitive_system, false);
    raw.require_success();
    let [raw_request] = raw.requests.as_slice() else {
        panic!("the original input must reach the provider once");
    };
    assert!(model_input_tokens(raw_request) + RESERVE <= WINDOW);

    let oversized_system = "protected input ".repeat(100);
    for (case, window, system, privacy_enabled) in [
        ("expanded by privacy", WINDOW, &sensitive_system, true),
        ("already oversized", 80, &oversized_system, false),
    ] {
        let result = run_case(window, system, privacy_enabled);
        assert_initial_context_overflow(&result, case, CANARY);
    }

    let wide = run_case(2 * WINDOW, &sensitive_system, true);
    wide.require_success();
    let [expanded_request] = wide.requests.as_slice() else {
        panic!("the wider window must send the expanded input once");
    };
    let mut expected_messages = raw_request["messages"].clone();
    let system_message = expected_messages
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|message| message["role"] == "system")
        .expect("system prompt reaches the provider");
    assert_eq!(system_message["content"], sensitive_system);
    system_message["content"] = json!(sensitive_system.replace(CANARY, "[REDACTED:REGEX]"));
    assert_eq!(expanded_request["messages"], expected_messages);
    assert!(model_input_tokens(expanded_request) > WINDOW);
    wide.excludes(&[CANARY]);
}

fn assert_initial_context_overflow(result: &Run, case: &str, canary: &str) {
    assert!(result.requests.is_empty(), "{case}: reached the provider");
    assert!(
        result.llm_lifecycle().is_empty(),
        "{case}: local refusal started an LLM lifecycle"
    );
    assert!(!result.status.success(), "{case}");
    assert_eq!(
        result.events("node_finished")[0]["failure"]["kind"],
        "context_overflow",
        "{case}"
    );
    assert!(result.envelopes.iter().any(|envelope| {
        envelope["event"]["type"] == "node_finished" && envelope["schema_version"] == 8
    }));
    result.excludes(&[canary]);
}

#[test]
fn privacy_shrinkage_makes_previously_oversized_input_sendable() {
    const RESERVE: u64 = 23;
    const EMAIL: &str = "provider-budget-canary@long-synthetic-domain-for-testing.example.test";
    let system = format!("{EMAIL} ").repeat(16);
    let run_case = |window, protect| {
        let dir = tempfile::tempdir().unwrap();
        let upstream = Upstream::start();
        let mut plan = spec(&upstream.url, &[]);
        plan["agents"]["a"]["system"] = json!(system);
        plan["middleware"]["context_budget"] = context(window, RESERVE);
        if protect {
            plan["middleware"]["pii"] = email_pii();
        }
        run(upstream, &plan, vec![text("done", 4, 2)], dir.path())
    };
    let raw = run_case(2000, false);
    raw.require_success();
    assert_eq!(raw.requests.len(), 1);
    let mut redacted = raw.requests[0].clone();
    redacted["messages"][0]["content"] = json!(system.replace(EMAIL, "[REDACTED:EMAIL]"));
    redacted["messages"][1]["content"] =
        json!(DEFAULT_TASK.replace("safe@example.test", "[REDACTED:EMAIL]"));
    let window = model_input_tokens(&redacted) + RESERVE + 1;
    assert!(model_input_tokens(&raw.requests[0]) + RESERVE > window);

    let protected = run_case(window, true);
    protected.require_success();
    assert_eq!(protected.requests.len(), 1);
    assert_eq!(protected.requests[0]["messages"], redacted["messages"]);
    assert_provider_cap(&protected.requests[0], RESERVE, window);
    protected.excludes(&[EMAIL]);

    let disabled = run_case(window, false);
    assert!(!disabled.status.success());
    assert!(disabled.requests.is_empty());
    assert_eq!(
        disabled.events("node_finished")[0]["failure"]["kind"],
        "context_overflow"
    );
}

#[test]
fn protected_correction_overflow_refuses_before_the_second_send() {
    const RESERVE: u64 = 47;
    const RAW: &str = "Your answer was not delivered.";
    let run_case = |window, protect| run_correction_budget_fixture(window, RESERVE, protect);
    let raw = run_case(1500, false);
    raw.require_success();
    assert_eq!(raw.requests.len(), 2);
    assert!(raw.request_bodies[1].contains(RAW));

    let raw_minimum = minimum_correction_request(&raw.requests[1]);
    let mut expanded_minimum = raw_minimum.clone();
    let correction = expanded_minimum["messages"]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    assert_eq!(correction["role"], "user");
    correction["content"] = json!(
        correction["content"]
            .as_str()
            .unwrap()
            .replace(RAW, "Your answer [REDACTED:REGEX] not [REDACTED:REGEX].",)
    );
    let window = model_input_tokens(&raw_minimum) + RESERVE + 1;
    assert!(model_input_tokens(&raw.requests[0]) + RESERVE <= window);
    assert!(model_input_tokens(&raw.requests[1]) + RESERVE > window);
    assert!(model_input_tokens(&expanded_minimum) + RESERVE > window);

    let fitting = run_case(window, false);
    let refused = run_case(window, true);
    assert!(!refused.status.success());
    assert_eq!(refused.requests, raw.requests[..1]);
    assert_provider_cap(&refused.requests[0], RESERVE, window);
    let lifecycle = refused.llm_lifecycle();
    assert_eq!(lifecycle.len(), 2);
    assert_eq!(lifecycle[0]["type"], "llm_request_started");
    assert_eq!(lifecycle[1]["type"], "llm_response_received");
    assert!(refused.envelopes.iter().any(|envelope| {
        envelope["event"]["type"] == "node_finished"
            && envelope["event"]["failure"]["kind"] == "context_overflow"
            && envelope["schema_version"] == 8
    }));
    refused.excludes(&[RAW]);

    fitting.require_success();
    assert_eq!(fitting.requests.len(), 2);
    assert_eq!(fitting.requests[1], raw_minimum);
    assert_provider_cap(&fitting.requests[1], RESERVE, window);

    let expanded = run_case(1500, true);
    expanded.require_success();
    assert_eq!(expanded.requests.len(), 2);
    assert_eq!(expanded.requests[0], raw.requests[0]);
    assert_eq!(
        minimum_correction_request(&expanded.requests[1]),
        expanded_minimum
    );
    expanded.excludes(&[RAW]);
}

fn run_correction_budget_fixture(window: u64, reserve: u64, protect: bool) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, replies) = missing_respond_fixture(&upstream.url);
    plan["middleware"]["context_budget"] = context(window, reserve);
    if protect {
        plan["middleware"]["pii"] = json!({"recognizers":[{
            "id":"correction_words","kind":"regex","action":"redact",
            "pattern":r"\b(?:was|delivered)\b"
        }]});
    }
    run(upstream, &plan, replies, dir.path())
}

fn minimum_correction_request(request: &Value) -> Value {
    // The older assistant turn can be evicted. The initial instructions,
    // Respond schema and newest User correction must still fit together.
    let mut projected = request.clone();
    projected["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| message["role"] != "assistant");
    projected
}

#[test]
#[cfg(unix)]
fn context_fit_evicts_whole_oldest_turn_and_preserves_newest_pair() {
    let dir = tempfile::tempdir().unwrap();
    let wide = context_history_fixture(dir.path(), 4000, None, None);
    wide.require_success();
    assert_eq!(wide.requests.len(), 3);
    assert_eq!(
        tool_history_wire_order(&wide.requests[2]),
        [
            ("call", "old"),
            ("result", "old"),
            ("call", "new"),
            ("result", "new")
        ],
    );

    let mut expected = wide.requests[2].clone();
    expected["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| {
            message["tool_call_id"] != "old" && message["tool_calls"][0]["id"] != "old"
        });
    let input_without_oldest = model_input_tokens(&expected);
    let input_before_newest = model_input_tokens(&wide.requests[1]);
    let window = input_without_oldest.max(input_before_newest) + 45 + 8;
    assert!(model_input_tokens(&wide.requests[2]) + 45 > window);

    let dir = tempfile::tempdir().unwrap();
    let narrow = context_history_fixture(dir.path(), window, None, None);
    narrow.require_success();
    assert_eq!(narrow.requests.len(), 3);
    assert_eq!(
        tool_history_wire_order(&narrow.requests[1]),
        [("call", "old"), ("result", "old")]
    );
    assert_eq!(
        tool_history_wire_order(&narrow.requests[2]),
        [("call", "new"), ("result", "new")]
    );
    assert_eq!(narrow.requests[2]["messages"], expected["messages"]);
    assert_eq!(narrow.requests[2]["tools"], expected["tools"]);
    assert!(narrow.events("history_compacted").is_empty());
    assert_provider_cap(&narrow.requests[2], 45, window);
}

#[test]
fn context_fit_retains_or_evicts_complete_multi_call_turns() {
    const RESERVE: u64 = 45;
    let dir = tempfile::tempdir().unwrap();
    let turns = write_multi_call_read_files(dir.path());
    let calls = turns.each_ref().map(|turn| {
        let batch = turn
            .each_ref()
            .map(|(id, path, _)| tool_call(id, "Read", &json!({"path": path})));
        json!(batch)
    });
    let run_case = |window| run_multi_call_read_fixture(dir.path(), window, RESERVE, &calls);

    let wide = run_case(4000);
    wide.require_success();
    assert_eq!(wide.requests.len(), 3);
    let prefix_len = wide.requests[0]["messages"].as_array().unwrap().len();
    let full = &wide.requests[2];
    let history = &full["messages"].as_array().unwrap()[prefix_len..];
    assert_eq!(history.len(), 6);
    for (index, group) in history.as_chunks::<3>().0.iter().enumerate() {
        assert_eq!(
            group[0],
            json!({"role":"assistant","content":"","tool_calls":calls[index]})
        );
        for (result, (id, _, content)) in group[1..].iter().zip(&turns[index]) {
            assert_eq!(
                result,
                &json!({"role":"tool","tool_call_id":id,"content":content})
            );
        }
    }

    let window = model_input_tokens(full) + RESERVE - 1;
    for request in &wide.requests[..2] {
        assert!(model_input_tokens(request) + RESERVE <= window);
    }
    assert_incomplete_older_turns_fit(full, prefix_len, RESERVE, window);
    let mut expected = full.clone();
    expected["messages"]
        .as_array_mut()
        .unwrap()
        .drain(prefix_len..prefix_len + 3);

    let narrow = run_case(window);
    narrow.require_success();
    assert_eq!(narrow.requests.len(), 3);
    assert_eq!(narrow.requests[2]["messages"], expected["messages"]);
    assert_eq!(narrow.requests[2], expected);
    assert_eq!(narrow.requests[..2], wide.requests[..2]);
    assert!(narrow.events("history_compacted").is_empty());
    for request in &narrow.requests {
        assert_provider_cap(request, RESERVE, window);
    }
}

type ReadCall = (&'static str, &'static str, String);

fn write_multi_call_read_files(dir: &Path) -> [[ReadCall; 2]; 2] {
    let turns = [
        [
            ("old-left", "old-left.txt", "old left evidence\n".repeat(10)),
            (
                "old-right",
                "old-right.txt",
                "old right evidence\n".repeat(10),
            ),
        ],
        [
            ("new-left", "new-left.txt", "new left evidence\n".repeat(20)),
            (
                "new-right",
                "new-right.txt",
                "new right evidence\n".repeat(20),
            ),
        ],
    ];
    for (_, path, content) in turns.iter().flatten() {
        std::fs::write(dir.join(path), content).unwrap();
    }
    turns
}

fn run_multi_call_read_fixture(dir: &Path, window: u64, reserve: u64, calls: &[Value; 2]) -> Run {
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Read"]);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir]);
    plan["middleware"]["context_budget"] = context(window, reserve);
    let mut replies = calls
        .iter()
        .map(|batch| {
            response(
                &json!({"role":"assistant","content":null,"tool_calls":batch}),
                "tool_calls",
                4,
                2,
            )
        })
        .collect::<Vec<_>>();
    replies.push(text("done", 4, 2));
    run(upstream, &plan, replies, dir)
}

fn assert_incomplete_older_turns_fit(full: &Value, prefix_len: usize, reserve: u64, window: u64) {
    // Either incomplete older batch would fit. The runtime must drop both pairs together.
    for removed in [0, 1] {
        let mut partial = full.clone();
        let messages = partial["messages"].as_array_mut().unwrap();
        messages.remove(prefix_len + 1 + removed);
        messages[prefix_len]["tool_calls"]
            .as_array_mut()
            .unwrap()
            .remove(removed);
        assert!(model_input_tokens(&partial) + reserve <= window);
    }
}
