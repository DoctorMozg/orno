//! Paid summaries of evicted history.

use super::*;

const SUMMARY_REPLY_BYTES: usize = 128;
const SUMMARY_HISTORY_BYTES: u64 = 1024;
const SUMMARY_REPLY_LEFT: &str = "summary-reply-left-edge-before-truncation";
const SUMMARY_REPLY_RIGHT: &str = "@summary-response-canary.example.test";
const SUMMARY_MATCH: &str = "TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN";
const SUMMARY_MATCH_PATTERN: &str = r"TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN";

fn summary_reply(value: &str) -> String {
    let prefix = "summary body keeps prior decision";
    let pad = SUMMARY_REPLY_BYTES - '…'.len_utf8() - SUMMARY_REPLY_LEFT.len() - prefix.len() - 2;
    format!("{prefix} {} {value} keeps the next step", "x".repeat(pad))
}

fn raw_summary_reply() -> String {
    summary_reply(&format!("{SUMMARY_REPLY_LEFT}{SUMMARY_REPLY_RIGHT}"))
}

#[test]
fn paid_summary_uses_its_own_cap_and_is_charged_once() {
    assert_paid_summary(
        &paid_summary_run(false, true, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET),
        false,
        1500,
        [67, 67, 32, 67],
    );

    let budget = PaidSummaryBudget {
        reserve: 29,
        spend: 50,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let remaining_after_tool_turns = budget.spend - 2 * (4 + 2);
    let summary_ceiling = SUMMARY_HISTORY_BYTES / 8 / 4;
    assert!(budget.reserve < remaining_after_tool_turns);
    assert!(budget.reserve < summary_ceiling);

    let fitted = paid_summary_run(false, true, DEFAULT_TASK, budget);
    assert_paid_summary(&fitted, false, budget.window, [29, 29, 29, 28]);

    let spend_limited = PaidSummaryBudget {
        spend: 40,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let remaining_after_tool_turns = spend_limited.spend - 2 * (4 + 2);
    assert!(remaining_after_tool_turns < spend_limited.reserve);
    assert!(remaining_after_tool_turns < summary_ceiling);
    let fitted = paid_summary_run(false, true, DEFAULT_TASK, spend_limited);
    assert_paid_summary(&fitted, false, spend_limited.window, [40, 34, 28, 18]);
}

#[test]
fn structured_output_retains_respond_around_a_single_toolless_paid_summary() {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Bash"]);
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(57);
    plan["agents"]["a"]["output_schema"] =
        json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]});
    plan["middleware"]["context_budget"] =
        json!({"window_tokens":1500,"completion_reserve":67,"tools":[]});
    plan["middleware"]["pii"] = email_pii();
    plan["middleware"]["cache_telemetry"] = json!({});
    let args = json!({"command":"printf '%0650d' 0"});
    let marker = dir.path().join("unsolicited-summary-effect");
    let mut summary_reply = response(
        &json!({
            "role":"assistant","content":"summary body keeps prior decision",
            "tool_calls":[tool_call("unsolicited-summary-tool", "Bash", &marker_command(&marker))]
        }),
        "tool_calls",
        7,
        3,
    );
    summary_reply["usage"]["prompt_tokens_details"]["cached_tokens"] = json!(5);
    let result = run(
        upstream,
        &plan,
        vec![
            tool("older-turn", "Bash", &args),
            tool("newer-turn", "Bash", &args),
            summary_reply,
            tool(
                "final-respond",
                "Respond",
                &json!({"answer":"keep this answer"}),
            ),
        ],
        dir.path(),
    );
    result.require_success();
    assert_structured_summary_requests(&result);
    assert_structured_summary_usage(&result);
    assert!(!marker.exists());
    assert!(
        result
            .events("tool_call_recorded")
            .iter()
            .all(|event| event["call_id"] != "unsolicited-summary-tool")
    );
    assert_eq!(
        result.output()["json"],
        json!({"answer":"keep this answer"})
    );
    assert_eq!(
        result.output()["usage"],
        json!({"input_tokens":19,"output_tokens":9,"total_tokens":28,"cost_usd":37})
    );
    result.excludes(&["safe@example.test"]);
}

fn assert_structured_summary_requests(result: &Run) {
    assert_eq!(result.requests.len(), 4);
    assert_only_respond_advertised(&result.requests[..2]);
    assert_only_respond_advertised(&result.requests[3..]);
    let summary = summary_prompt_on_wire(result);
    assert!(summary.contains("TOOL CALL older-turn"));
    assert!(summary.contains("TOOL RESULT older-turn:"));
    assert!(summary.contains("Synthetic task [REDACTED:EMAIL]"));
    assert!(summary_reply_on_wire(result).ends_with("summary body keeps prior decision"));
    assert_eq!(
        tool_history_wire_order(&result.requests[3]),
        [("call", "newer-turn"), ("result", "newer-turn")]
    );
    for (request, cap) in result.requests.iter().zip([57, 51, 32, 35]) {
        assert_provider_cap(request, cap, 1500);
    }
}

fn assert_structured_summary_usage(result: &Run) {
    assert_eq!(result.events("history_compacted").len(), 1);
    let responses = result.events("llm_response_received");
    assert_eq!(responses.len(), 4);
    assert_eq!(
        responses[2]["content_excerpt"],
        "summary body keeps prior decision"
    );
    assert_eq!(
        responses[2]["usage"],
        json!({"input_tokens":7,"output_tokens":3,"total_tokens":10})
    );
    assert_eq!(responses[2]["cost_usd"], 13.0);
    assert_eq!(
        responses[2]["reported_usage"],
        json!({"input_tokens":7,"output_tokens":3,"cache_read_tokens":5,"cache_write_tokens":null})
    );
}

#[test]
fn paid_summary_compresses_evicted_mcp_history() {
    let legacy = paid_summary_run(true, false, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET);
    legacy.require_success();
    assert_eq!(legacy.requests.len(), 4);
    assert!(summary_prompt_on_wire(&legacy).contains(
        "TOOL RESULT older-turn:\nINFO summary canary U8SUMMARYTOKEN safely retained neighbor"
    ));
    assert_legacy_summary_reply(&legacy);

    let protected = paid_summary_run(true, true, DEFAULT_TASK, DEFAULT_PAID_SUMMARY_BUDGET);
    assert_paid_summary(&protected, true, 1500, [67, 67, 32, 67]);
    assert_summary_redacts_flattened_mcp_history(&protected);

    let uncompressed = paid_summary_run(
        true,
        true,
        DEFAULT_TASK,
        PaidSummaryBudget {
            mcp_compression: false,
            ..DEFAULT_PAID_SUMMARY_BUDGET
        },
    );
    uncompressed.require_success();
    assert_eq!(uncompressed.requests.len(), 4);
    assert_eq!(
        summary_prompt_on_wire(&uncompressed)
            .matches(MCP_HEARTBEAT)
            .count(),
        18
    );
    let window = protected
        .requests
        .iter()
        .map(|request| model_input_tokens(request) + provider_cap(request))
        .max()
        .unwrap()
        + 8;
    assert!(
        model_input_tokens(&uncompressed.requests[2]) + provider_cap(&uncompressed.requests[2])
            > window
    );
    let tight = paid_summary_run(
        true,
        true,
        DEFAULT_TASK,
        PaidSummaryBudget {
            window,
            ..DEFAULT_PAID_SUMMARY_BUDGET
        },
    );
    assert_paid_summary(&tight, true, window, [67, 67, 32, 67]);
    assert_eq!(tight.requests[..2], protected.requests[..2]);
    assert_eq!(
        summary_prompt_on_wire(&tight),
        summary_prompt_on_wire(&protected)
    );
}

fn assert_summary_redacts_flattened_mcp_history(protected: &Run) {
    let summary_prompt = summary_prompt_on_wire(protected);
    assert!(summary_prompt.contains("[REDACTED:REGEX] safely retained neighbor"));
    assert!(!summary_prompt.contains("U8SUMMARYTOKEN"));
    assert!(tool_result(&protected.requests[1], "older-turn").contains("U8SUMMARYTOKEN"));
    let summary_start = protected.events("llm_request_started")[2];
    let excerpt = summary_start["prompt_excerpt"].as_str().unwrap();
    assert!(excerpt.contains("[REDACTED:REGEX] safely retained neighbor"));
    assert!(!excerpt.contains("U8SUMMARYTOKEN"));
    for envelope in &protected.envelopes {
        assert!(!contains_flattened_summary_match(envelope), "{envelope}");
    }
    for line in protected.stderr.lines() {
        let record = serde_json::from_str(line).unwrap_or_else(|_| Value::String(line.to_owned()));
        assert!(!contains_flattened_summary_match(&record), "{line}");
    }
}

fn assert_legacy_summary_reply(run: &Run) {
    let raw = raw_summary_reply();
    assert_eq!(
        run.events("llm_response_received")[2]["content_excerpt"],
        raw
    );
    let retained = format!("{}…", &raw[..SUMMARY_REPLY_BYTES - '…'.len_utf8()]);
    assert!(retained.ends_with(&format!("{SUMMARY_REPLY_LEFT}…")));
    let history = summary_reply_on_wire(run);
    assert!(history.ends_with(&retained), "{history}");
    assert!(!history.contains(SUMMARY_REPLY_RIGHT));
}

fn contains_flattened_summary_match(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains(SUMMARY_MATCH) || text.contains(SUMMARY_MATCH_PATTERN),
        Value::Array(items) => items.iter().any(contains_flattened_summary_match),
        Value::Object(fields) => fields.values().any(contains_flattened_summary_match),
        _ => false,
    }
}

#[test]
fn paid_summary_redacts_the_task_before_bounding_its_excerpt() {
    const TASK_EXCERPT_BYTES: usize = 8192;
    const WINDOW: u64 = 4000;
    const LEFT: &str = "summary-cutoff-left";
    const RIGHT: &str = "@summary-end.example.test";
    const NEIGHBOR: &str = "summary task safe boundary";
    let pad =
        TASK_EXCERPT_BYTES - '…'.len_utf8() - DEFAULT_TASK.len() - NEIGHBOR.len() - LEFT.len() - 3;
    let task = format!(
        "{DEFAULT_TASK}\n{}\n{NEIGHBOR} {LEFT}{RIGHT}",
        "x".repeat(pad)
    );

    let budget = PaidSummaryBudget {
        window: WINDOW,
        ..DEFAULT_PAID_SUMMARY_BUDGET
    };
    let legacy = paid_summary_run(false, false, &task, budget);
    legacy.require_success();
    assert_eq!(legacy.requests.len(), 4);
    assert!(
        legacy.requests[0]["messages"]
            .to_string()
            .contains(&format!("{LEFT}{RIGHT}"))
    );
    let raw_excerpt = format!("{NEIGHBOR} {LEFT}…\n</task>");
    assert!(summary_prompt_on_wire(&legacy).contains(&raw_excerpt));
    assert!(
        legacy.events("llm_request_started")[2]["prompt_excerpt"]
            .as_str()
            .unwrap()
            .contains(&raw_excerpt)
    );

    let protected = paid_summary_run(false, true, &task, budget);
    assert_paid_summary(&protected, false, WINDOW, [67, 67, 32, 67]);
    let safe_excerpt = format!("{NEIGHBOR} [REDACTED:EMAIL]");
    assert!(summary_prompt_on_wire(&protected).contains(&safe_excerpt));
    assert!(
        protected.events("llm_request_started")[2]["prompt_excerpt"]
            .as_str()
            .unwrap()
            .contains(&safe_excerpt)
    );
    protected.excludes(&[LEFT, RIGHT]);
}

#[derive(Clone, Copy)]
struct PaidSummaryBudget {
    window: u64,
    reserve: u64,
    spend: u64,
    mcp_compression: bool,
}

const DEFAULT_PAID_SUMMARY_BUDGET: PaidSummaryBudget = PaidSummaryBudget {
    window: 1500,
    reserve: 67,
    spend: 8192,
    mcp_compression: true,
};

fn paid_summary_run(
    mcp_history: bool,
    pii_enabled: bool,
    task: &str,
    budget: PaidSummaryBudget,
) -> Run {
    let dir = tempfile::tempdir().unwrap();
    let upstream = Upstream::start();
    let (mut plan, tool_name, args) = if mcp_history {
        (
            mcp_plan(&upstream.url, dir.path(), "summary_repeat"),
            "mcp_fake_echo",
            json!({"message":"inspect synthetic output"}),
        )
    } else {
        (
            spec(&upstream.url, &["Bash"]),
            "Bash",
            json!({"command":"printf '%0650d' 0"}),
        )
    };
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["max_total_tokens"] = json!(budget.spend);
    plan["middleware"]["context_budget"] = context(budget.window, budget.reserve);
    if mcp_history && budget.mcp_compression {
        plan["middleware"]["compression"] = json!({});
    }
    if pii_enabled {
        let mut pii = email_pii();
        if mcp_history {
            pii["recognizers"].as_array_mut().unwrap().push(json!({
                "id":"summary_only","kind":"regex","action":"redact",
                "pattern":SUMMARY_MATCH_PATTERN
            }));
        }
        plan["middleware"]["pii"] = pii;
    }
    run_with_options(
        upstream,
        &plan,
        vec![
            tool("older-turn", tool_name, &args),
            tool("newer-turn", tool_name, &args),
            text(&raw_summary_reply(), 7, 3),
            text("final", 5, 1),
        ],
        dir.path(),
        RunOptions {
            task,
            ..RunOptions::default()
        },
    )
}

fn configure_paid_summary(plan: &mut Value) {
    plan["agents"]["a"]["policy"]["max_message_history_bytes"] = json!(SUMMARY_HISTORY_BYTES);
    plan["agents"]["a"]["policy"]["on_history_overflow"] = json!("summarize");
    plan["agents"]["a"]["price"] =
        json!({"input_usd_per_mtok":1_000_000,"output_usd_per_mtok":2_000_000});
}

fn assert_paid_summary(run: &Run, compress: bool, window: u64, caps: [u64; 4]) {
    run.require_success();
    assert_eq!(run.requests.len(), 4);
    let summary_prompt = summary_prompt_on_wire(run);
    assert!(summary_prompt.contains("TOOL CALL older-turn"));
    assert!(!summary_prompt.contains("newer-turn"));
    if compress {
        assert_eq!(summary_prompt.matches(MCP_HEARTBEAT).count(), 1);
        assert!(summary_prompt.contains("17 identical lines"));
        assert!(summary_prompt.contains(MCP_NOVEL_LINE));
        assert_eq!(
            run.events("mcp_tool_call_completed")[0]["output_excerpt"]
                .as_str()
                .unwrap()
                .matches(MCP_HEARTBEAT)
                .count(),
            18
        );
    }
    for (request, cap) in run.requests.iter().zip(caps) {
        assert_provider_cap(request, cap, window);
    }
    let safe_reply = summary_reply("[REDACTED:EMAIL]");
    assert!(summary_reply_on_wire(run).ends_with(&safe_reply));
    assert_eq!(
        run.output()["usage"],
        json!({"input_tokens":20,"output_tokens":8,"total_tokens":28,"cost_usd":36})
    );
    assert_summary_lifecycle(run, &safe_reply);
    assert_eq!(run.events("history_compacted").len(), 1);
    run.excludes(&["safe@example.test", SUMMARY_REPLY_LEFT, SUMMARY_REPLY_RIGHT]);
}

fn summary_reply_on_wire(run: &Run) -> &str {
    run.requests[3]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .filter_map(|message| message["content"].as_str())
        .find(|content| content.contains("summary body keeps prior decision"))
        .expect("the request after compaction includes the summary reply")
}

fn summary_prompt_on_wire(run: &Run) -> &str {
    let summary = &run.requests[2];
    assert!(
        summary
            .get("tools")
            .is_none_or(|v| v.as_array().unwrap().is_empty())
    );
    let [system, task] = summary["messages"].as_array().unwrap().as_slice() else {
        panic!("paid summary uses only its own system and user messages");
    };
    assert_eq!(system["role"], "system");
    assert!(
        system["content"]
            .as_str()
            .unwrap()
            .contains("compress the earlier part")
    );
    assert_eq!(task["role"], "user");
    task["content"].as_str().unwrap()
}

fn assert_summary_lifecycle(run: &Run, safe_reply: &str) {
    let lifecycle = run.llm_lifecycle();
    assert_eq!(lifecycle.len(), 8);
    let node = run.events("node_started")[0];
    for (index, (pair, (prompt, completion, excerpt))) in lifecycle
        .as_chunks::<2>()
        .0
        .iter()
        .zip([(4, 2, ""), (4, 2, ""), (7, 3, safe_reply), (5, 1, "final")])
        .enumerate()
    {
        let start = pair[0];
        let response = pair[1];
        assert_eq!(start["type"], "llm_request_started");
        assert_eq!(response["type"], "llm_response_received");
        for field in ["run_id", "node_id"] {
            assert_eq!(start[field], node[field]);
            assert_eq!(response[field], node[field]);
        }
        assert_eq!(start["provider"], "openai");
        assert_eq!(start["model"], MODEL);
        assert_eq!(response["usage"]["input_tokens"], prompt);
        assert_eq!(response["usage"]["output_tokens"], completion);
        assert_eq!(response["content_excerpt"], excerpt);
        let prompt_excerpt = start["prompt_excerpt"].as_str().unwrap();
        if index == 2 {
            assert!(prompt_excerpt.contains("The agent's task:"));
        }
        assert!(prompt_excerpt.contains("Synthetic task [REDACTED:EMAIL]"));
    }
}

#[test]
fn protected_summary_overflow_does_not_send_or_recurse() {
    let dir = tempfile::tempdir().unwrap();
    let fitted = context_history_fixture(dir.path(), 4000, Some(5000), None);
    fitted.require_success();
    assert_eq!(fitted.requests.len(), 4);
    assert_eq!(fitted.events("history_compacted").len(), 1);
    assert_provider_cap(&fitted.requests[3], 37, 4000);
    let summary = &fitted.requests[2];
    assert!(
        summary["messages"]
            .to_string()
            .contains("compress the earlier part")
    );
    let pre_summary_total = fitted.requests[..2]
        .iter()
        .map(|request| model_input_tokens(request) + provider_cap(request))
        .max()
        .unwrap();
    // Leave some slack for benign adapter framing differences while forcing
    // the protected summary (which has its own longer system prompt) to fail.
    let window = pre_summary_total + 8;
    assert!(model_input_tokens(summary) + provider_cap(summary) > window);

    let strict_dir = tempfile::tempdir().unwrap();
    let protected = context_history_fixture(strict_dir.path(), window, Some(5000), None);
    assert!(!protected.status.success());
    assert_eq!(
        protected.requests.len(),
        2,
        "summary never reaches transport"
    );
    assert_eq!(protected.events("llm_response_received").len(), 2);
    for request in &protected.requests {
        assert!(model_input_tokens(request) + provider_cap(request) <= window);
    }
    assert!(protected.events("history_compacted").is_empty());
    assert_eq!(
        protected.events("node_finished")[0]["failure"]["kind"],
        "context_overflow"
    );
}

#[test]
fn privacy_expansion_refuses_a_previously_fitting_summary() {
    const DELIMITERS: [&str; 2] = ["<task>", "</task>"];
    let pii = json!({"recognizers":[{
        "id":"summary_delimiters","kind":"regex","pattern":"<[/]?task>","action":"redact"
    }]});
    let run_case = |window, pii| {
        let dir = tempfile::tempdir().unwrap();
        context_history_fixture(dir.path(), window, Some(5000), pii)
    };
    let wide = run_case(4000, None);
    wide.require_success();
    assert_eq!(wide.requests.len(), 4);
    let window = model_input_tokens(&wide.requests[2]) + CONTEXT_HISTORY_RESERVE;

    let clean = run_case(window, None);
    clean.require_success();
    assert_eq!(clean.requests.len(), 4);
    assert_eq!(clean.events("history_compacted").len(), 1);
    assert_provider_cap(&clean.requests[2], CONTEXT_HISTORY_RESERVE, window);
    assert_eq!(
        model_input_tokens(&clean.requests[2]) + CONTEXT_HISTORY_RESERVE,
        window
    );
    let raw_prompt = summary_prompt_on_wire(&clean);
    for delimiter in DELIMITERS {
        assert_eq!(raw_prompt.matches(delimiter).count(), 1);
    }

    let expected_prompt = DELIMITERS
        .into_iter()
        .fold(raw_prompt.to_owned(), |prompt, delimiter| {
            prompt.replace(delimiter, "[REDACTED:REGEX]")
        });
    let mut expected_request = clean.requests[2].clone();
    assert_eq!(expected_request["messages"][1]["role"], "user");
    expected_request["messages"][1]["content"] = json!(expected_prompt);
    assert!(model_input_tokens(&expected_request) + CONTEXT_HISTORY_RESERVE > window);

    let refused = run_case(window, Some(pii.clone()));
    assert_refused_summary(&refused, &clean.requests[..2], window, &DELIMITERS);

    let expanded = run_case(4000, Some(pii));
    expanded.require_success();
    assert_eq!(expanded.requests.len(), 4);
    assert_provider_cap(&expanded.requests[2], CONTEXT_HISTORY_RESERVE, 4000);
    assert_eq!(summary_prompt_on_wire(&expanded), expected_prompt);
    expanded.excludes(&DELIMITERS);
}

fn assert_refused_summary(refused: &Run, previous: &[Value], window: u64, delimiters: &[&str]) {
    assert!(!refused.status.success());
    assert_eq!(refused.requests, previous);
    for request in &refused.requests {
        assert_provider_cap(request, CONTEXT_HISTORY_RESERVE, window);
    }
    assert_eq!(refused.events("llm_request_started").len(), 2);
    assert_eq!(refused.events("llm_response_received").len(), 2);
    assert!(refused.events("llm_request_failed").is_empty());
    assert!(refused.events("history_compacted").is_empty());
    let finished = refused
        .envelopes
        .iter()
        .find(|envelope| envelope["event"]["type"] == "node_finished")
        .expect("context refusal finishes the node");
    assert_eq!(finished["schema_version"], 8);
    assert_eq!(finished["event"]["failure"]["kind"], "context_overflow");
    refused.excludes(delimiters);
}

#[test]
fn paid_summary_keeps_compressible_read_result_verbatim() {
    const WINDOW: u64 = 1500;
    const RESERVE: u64 = 29;
    let dir = tempfile::tempdir().unwrap();
    let raw = "INFO production scheduler checked worker availability\n".repeat(14);
    let newest = "newer local evidence\n".repeat(18);
    std::fs::write(dir.path().join("read-history.log"), &raw).unwrap();
    std::fs::write(dir.path().join("read-current.txt"), &newest).unwrap();

    let upstream = Upstream::start();
    let mut plan = spec(&upstream.url, &["Read"]);
    configure_paid_summary(&mut plan);
    plan["agents"]["a"]["policy"]["roots"] = json!([dir.path()]);
    plan["middleware"]["context_budget"] = context(WINDOW, RESERVE);
    plan["middleware"]["compression"] = json!({});
    let result = run(
        upstream,
        &plan,
        vec![
            tool("older-read", "Read", &json!({"path":"read-history.log"})),
            tool("newer-read", "Read", &json!({"path":"read-current.txt"})),
            text("summary body keeps prior decision", 7, 3),
            text("done", 5, 1),
        ],
        dir.path(),
    );
    result.require_success();
    assert_eq!(result.requests.len(), 4);
    assert_eq!(tool_result(&result.requests[1], "older-read"), raw);
    let summary = summary_prompt_on_wire(&result);
    assert!(summary.contains(r#"TOOL CALL older-read Read({"path":"read-history.log"})"#));
    let (_, flattened_result) = summary.split_once("TOOL RESULT older-read:\n").unwrap();
    let (contents, _) = flattened_result.split_once("\n\n</turns>").unwrap();
    assert_eq!(contents, raw);
    assert_eq!(tool_result(&result.requests[3], "newer-read"), newest);
    assert_eq!(result.events("history_compacted").len(), 1);
    assert_provider_cap(&result.requests[2], RESERVE, WINDOW);
}
